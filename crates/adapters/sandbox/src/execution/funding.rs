// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Per-contract cash funding on a calculated virtual margin account.

use std::{cell::OnceCell, collections::BTreeMap, rc::Weak};

use anyhow::Context;
use nautilus_model::{
    enums::PositionAdjustmentType,
    events::{AccountState, PositionAdjusted},
    financial::{FuturesClearingSession, PerpetualSettlement, QuantityUnit, QuoteConvention},
};

use super::*;

const RECEIPT: &str = "nautilus.sandbox.perpetual_funding.v1";

/// A factory clone must never redirect an existing handle to a different wallet.
#[derive(Clone, Debug, Default)]
pub(crate) struct FundingSession(Rc<OnceCell<Weak<BondSession>>>);

impl FundingSession {
    pub(crate) fn bind(&self, client: &SandboxExecutionClient) -> anyhow::Result<()> {
        let config = &client.config;
        anyhow::ensure!(
            !config.frozen_account
                && config.oms_type == OmsType::Netting
                && config.account_type == AccountType::Margin
                && config.base_currency == Some(Currency::RUB())
                && config.venue.as_str() == "MOEX",
            "expected calculated RUB MOEX netting account"
        );
        self.0
            .set(Rc::downgrade(&client.bonds))
            .map_err(|_| anyhow::anyhow!("funding factory already bound"))
    }

    pub(crate) fn check_margin(&self, max_age_ns: u64) -> anyhow::Result<FuturesMarginCheck> {
        let runtime = self
            .0
            .get()
            .and_then(Weak::upgrade)
            .context("unbound clearing session")?;
        runtime.check_margin(max_age_ns)
    }

    pub(crate) fn apply(&self, row: &PerpetualSettlement) -> anyhow::Result<Option<Money>> {
        let runtime = self
            .0
            .get()
            .and_then(Weak::upgrade)
            .context("unbound funding session")?;
        let (account_id, trader_id) = {
            let core = runtime.core.try_borrow()?;
            anyhow::ensure!(
                core.session_established() && core.is_started(),
                "inactive funding session"
            );
            (core.account_id, core.trader_id)
        };
        let now = runtime.clock.try_borrow()?.timestamp_ns();
        let currency = Currency::RUB();
        let instrument = row.instrument;
        anyhow::ensure!(
            !row.variation_only && row.dividend_kopecks == 0 && row.at <= now,
            "expected a due funding-only daily fixing"
        );

        let (event, adjustment, amount) = {
            let mut cache = runtime.cache.try_borrow_mut()?;
            let account = cache
                .account_owned(&account_id)
                .context("missing funding account")?;

            if already_posted(&account, row)? {
                return Ok(None);
            }
            let Some(InstrumentAny::FuturesContract(contract)) = cache.instrument(&instrument)
            else {
                anyhow::bail!("missing perpetual futures contract");
            };
            anyhow::ensure!(
                instrument.symbol.as_str().ends_with("-SPBFUT")
                    && contract.currency == currency
                    && contract.activation_ns <= row.at
                    && row.at < contract.expiration_ns,
                "invalid funding contract or date"
            );
            let (amount, adjustment) = {
                let positions =
                    cache.positions_refs(None, Some(&instrument), None, Some(&account_id), None);
                anyhow::ensure!(
                    positions.iter().all(|p| p.ts_last <= row.at),
                    "position changed after funding boundary"
                );
                let mut open = positions.iter().filter(|p| p.is_open());
                let position = open.next();
                anyhow::ensure!(open.next().is_none(), "ambiguous funding position");
                let quantity = position.map_or(Decimal::ZERO, |p| p.signed_decimal_qty());
                let debit = row.funding_debit_nanos(quantity)?;
                let cash = Money::from_decimal_exact(
                    -Decimal::try_from_i128_with_scale(debit, 9)?,
                    currency,
                )?;
                let adjustment = position.map(|p| {
                    PositionAdjusted::new(
                        trader_id,
                        p.strategy_id,
                        instrument,
                        p.id,
                        account_id,
                        PositionAdjustmentType::Funding,
                        None,
                        Some(cash),
                        Some(Ustr::from(&format!(
                            "funding_settlement:{}",
                            row.source_sha256
                        ))),
                        UUID4::new(),
                        row.at,
                        now,
                    )
                });
                (cash, adjustment)
            };
            let info = Params::new([(RECEIPT.to_string(), serde_json::to_value(row)?)].into());
            let event = settlement_event(&runtime, &account, amount, row.at, now, info)?;
            cache.apply_sandbox_funding(&event, adjustment)?;
            (event, adjustment, amount)
        };
        publish(&event, adjustment);
        Ok(Some(amount))
    }

    pub(crate) fn clear(
        &self,
        session: &FuturesClearingSession,
        terms: &TermsBook,
    ) -> anyhow::Result<Option<BTreeMap<InstrumentId, Money>>> {
        session.validate()?;
        let runtime = self
            .0
            .get()
            .and_then(Weak::upgrade)
            .context("unbound clearing session")?;
        let account_id = {
            let core = runtime.core.try_borrow()?;
            anyhow::ensure!(
                core.session_established() && core.is_started(),
                "inactive clearing session"
            );
            core.account_id
        };
        let now = runtime.clock.try_borrow()?.timestamp_ns();
        anyhow::ensure!(session.at <= now, "premature clearing");
        let mut cache = runtime.cache.try_borrow_mut()?;
        let account = cache
            .account_owned(&account_id)
            .context("missing clearing account")?;
        let Some(info) = clearing_receipt(&account, session, terms)? else {
            return Ok(None);
        };
        let mut amounts = BTreeMap::new();
        let mut changes = Vec::new();
        let mut total = Money::zero(Currency::RUB());
        {
            let positions = cache.positions_refs(None, None, None, Some(&account_id), None);

            for mark in &session.marks {
                let key = mark.instrument;
                let Some(InstrumentAny::FuturesContract(contract)) = cache.instrument(&key) else {
                    anyhow::bail!("missing clearing contract")
                };
                let money = terms.resolve(key, session.at, session.at)?.money;
                let QuoteConvention::Points { tick_value } = money.quotation else {
                    anyhow::bail!("expected point quotes")
                };
                anyhow::ensure!(
                    key.venue.as_str() == "MOEX"
                        && key.symbol.as_str().ends_with("-SPBFUT")
                        && contract.currency == Currency::RUB()
                        && money.currency == contract.currency
                        && contract.activation_ns <= session.at
                        && session.at < contract.expiration_ns
                        && money.price_increment == contract.price_increment.as_decimal()
                        && money.quantity_increment == contract.size_increment.as_decimal()
                        && money
                            .price_increment
                            .checked_mul(contract.multiplier.as_decimal())
                            == Some(tick_value)
                        && mark.price > Decimal::ZERO,
                    "incompatible linear futures terms"
                );
                money.consideration(mark.price, Decimal::ONE, QuantityUnit::Native)?;
                let price = Price::from_decimal_dp(mark.price, contract.price_precision)?;
                anyhow::ensure!(price.as_decimal() == mark.price, "inexact settlement price");
                amounts.insert(key, Money::zero(contract.currency));

                for position in positions
                    .iter()
                    .filter(|p| p.instrument_id == key && p.is_open())
                {
                    anyhow::ensure!(
                        position.multiplier == contract.multiplier,
                        "changed contract multiplier"
                    );
                    let change = position.variation_margin_adjustment(
                        price,
                        UUID4::new(),
                        session.at,
                        now,
                    )?;
                    let amount = change.pnl_change.context("missing variation")?;
                    total = total.checked_add(amount).context("variation overflow")?;
                    amounts.insert(key, amount);
                    changes.push(change);
                }
            }
            let mut seen = AHashSet::new();

            for position in positions {
                anyhow::ensure!(
                    position.ts_last <= session.at
                        && (!position.is_open()
                            || (amounts.contains_key(&position.instrument_id)
                                && seen.insert(position.instrument_id))),
                    "late, incomplete or ambiguous clearing panel"
                );
            }
        }
        let event = settlement_event(&runtime, &account, total, session.at, now, info)?;
        cache.apply_sandbox_funding(&event, changes.iter().copied())?;
        drop(cache);
        publish(&event, changes);
        Ok(Some(amounts))
    }
}

fn clearing_receipt(
    account: &AccountAny,
    session: &FuturesClearingSession,
    terms: &TermsBook,
) -> anyhow::Result<Option<Params>> {
    const KEY: &str = "nautilus.sandbox.futures_variation.v1";
    let mut resolved = Vec::new();

    for mark in &session.marks {
        let version = terms.resolve(mark.instrument, session.at, session.at)?;
        anyhow::ensure!(
            version.id == mark.terms_id && mark.perpetual.is_none(),
            "expected variation-only marks and matching terms"
        );
        resolved.push(version);
    }
    let value = serde_json::to_value((session, resolved))?;
    let mut latest = UnixNanos::default();

    for event in account.events_ref().iter().rev() {
        let Some(prior) = event.info.as_ref().and_then(|i| i.get(KEY)) else {
            continue;
        };

        if *prior == value {
            return Ok(None);
        }
        anyhow::ensure!(
            prior[0]["id"].as_str() != Some(session.id.as_str()),
            "conflicting clearing identity"
        );
        latest = latest.max(event.ts_event);
    }
    anyhow::ensure!(latest < session.at, "conflicting or out-of-order clearing");
    Ok(Some(Params::new([(KEY.to_string(), value)].into())))
}

fn settlement_event(
    runtime: &BondSession,
    account: &AccountAny,
    amount: Money,
    at: UnixNanos,
    now: UnixNanos,
    info: Params,
) -> anyhow::Result<AccountState> {
    let AccountAny::Margin(margin) = &account else {
        anyhow::bail!("funding requires virtual margin");
    };
    let total = account
        .balance(Some(Currency::RUB()))
        .context("missing RUB balance")?
        .total
        .checked_add(amount)
        .context("funding balance overflow")?;
    let balance = margin.balance_locking_margins(total);
    let margins = margin
        .margins
        .values()
        .chain(margin.account_margins.values())
        .copied()
        .collect();

    Ok(runtime
        .factory
        .generate_account_state(vec![balance], margins, false, at, now, Some(info)))
}

fn publish(event: &AccountState, changes: impl IntoIterator<Item = PositionAdjusted>) {
    // Release all cache borrows before account or strategy callbacks.
    msgbus::send_account_state(MessagingSwitchboard::portfolio_update_account(), event);
    for change in changes {
        let topic = msgbus::switchboard::get_event_position_topic(change.strategy_id);
        msgbus::publish_position_event(topic, &PositionEvent::PositionAdjusted(change));
    }
}

fn already_posted(account: &AccountAny, row: &PerpetualSettlement) -> anyhow::Result<bool> {
    // SPBFUT perpetual contracts use one final fixing per Moscow day (UTC+3).
    let day = |at: UnixNanos| (at.as_u64() / 1_000_000_000 + 3 * 3600) / 86_400;

    for event in account.events_ref().iter().rev() {
        let Some(value) = event.info.as_ref().and_then(|info| info.get(RECEIPT)) else {
            continue;
        };
        let prior: PerpetualSettlement = serde_json::from_value(value.clone())?;
        if prior.instrument == row.instrument {
            if prior == *row {
                return Ok(true);
            }
            anyhow::ensure!(
                day(prior.at) < day(row.at) && prior.source_sha256 != row.source_sha256,
                "conflicting or out-of-order funding fixing"
            );
        }
    }
    Ok(false)
}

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

use std::{cell::OnceCell, rc::Weak};

use anyhow::Context;
use nautilus_model::{
    enums::PositionAdjustmentType, events::PositionAdjusted, financial::PerpetualSettlement,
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
            let AccountAny::Margin(margin) = &account else {
                anyhow::bail!("funding requires virtual margin");
            };
            let total = account
                .balance(Some(currency))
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
            let info = Params::new([(RECEIPT.to_string(), serde_json::to_value(row)?)].into());
            let event = runtime.factory.generate_account_state(
                vec![balance],
                margins,
                false,
                row.at,
                now,
                Some(info),
            );
            cache.apply_sandbox_funding(&event, adjustment)?;
            (event, adjustment, amount)
        };
        // Release all cache borrows before account or strategy callbacks.
        msgbus::send_account_state(MessagingSwitchboard::portfolio_update_account(), &event);
        if let Some(change) = adjustment {
            let topic = msgbus::switchboard::get_event_position_topic(change.strategy_id);
            msgbus::publish_position_event(topic, &PositionEvent::PositionAdjusted(change));
        }
        Ok(Some(amount))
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

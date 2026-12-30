// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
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

//! Native snapshots of the dated mixed account, including restored sample history.

use std::collections::{HashMap, HashSet};

use anyhow::Context;
use indexmap::IndexMap;
use nautilus_analysis::analyzer::PortfolioAnalyzer;
use nautilus_common::msgbus;
use nautilus_core::UUID4;
use nautilus_model::{
    accounts::{Account, AccountAny},
    enums::AccountType,
    events::PortfolioSnapshot,
    financial::{
        ExactMoney, FinancialProjection, FuturesCollateral, FuturesOrderReservations, TermsBook,
    },
    identifiers::{AccountId, InstrumentId, Venue},
    types::{AccountBalance, Currency, MarginBalance, Money},
};
use rust_decimal::Decimal;

use super::{Portfolio, SNAPSHOT_BUFFER_CAP};
use crate::mixed::{MixedAccountSnapshot, MixedMark};

#[derive(Clone, Copy, Debug)]
pub(super) enum DatedMetric {
    Realized,
    Unrealized,
    Exposure,
    Mark,
    Equity,
}

fn native(value: ExactMoney) -> anyhow::Result<Money> {
    let decimal = Decimal::try_from_i128_with_scale(value.amount_nanos, 9)?;
    let money = Money::from_decimal_exact(decimal, value.currency)?;
    anyhow::ensure!(
        decimal.scale() == 9
            && decimal.mantissa() == value.amount_nanos
            && money.as_decimal() == decimal,
        "inexact mixed snapshot conversion"
    );
    Ok(money)
}

fn balance(total: Money, locked: Money) -> anyhow::Result<AccountBalance> {
    anyhow::ensure!(
        total.currency == locked.currency && !locked.is_negative() && locked <= total,
        "invalid mixed cash lock"
    );
    let free = total
        .checked_sub(locked)
        .context("mixed free balance overflow")?;
    Ok(AccountBalance::new_checked(total, locked, free)?)
}

fn mark_freshness(event: &mut PortfolioSnapshot, marks: &[MixedMark]) -> anyhow::Result<()> {
    for mark in marks {
        let (observed, available) = match mark {
            MixedMark::Bond(m) => (m.quote.trade_at, m.quote.available_at),
            MixedMark::Other(m) => (m.observed_at, m.available_at),
            MixedMark::Fx(m) => (m.observed_at, m.available_at),
        };
        anyhow::ensure!(
            observed <= event.ts_event && available <= event.ts_event,
            "mixed snapshot contains a future mark"
        );

        if observed < event.ts_event {
            match mark {
                MixedMark::Bond(m) => event.stale_instruments.push(m.quote.instrument),
                MixedMark::Other(m) => event.stale_instruments.push(m.instrument),
                MixedMark::Fx(m) => event.stale_currencies.push(m.currency),
            }
        }
    }
    event.stale_instruments.sort_unstable();
    event
        .stale_currencies
        .sort_unstable_by_key(|currency| currency.code);
    event.is_stale = !event.stale_instruments.is_empty() || !event.stale_currencies.is_empty();
    Ok(())
}

fn wallet(
    collateral: &FuturesCollateral,
    foreign_cash: &[ExactMoney],
    foreign_reserves: &[ExactMoney],
) -> anyhow::Result<(Vec<AccountBalance>, Vec<MarginBalance>)> {
    let cash = native(collateral.cash)?;
    let (initial, maintenance) = collateral.native_cash_locks()?;
    let initial = native(initial)?;
    let maintenance = native(maintenance)?;
    anyhow::ensure!(
        cash.currency == Currency::RUB()
            && initial.currency == cash.currency
            && maintenance.currency == cash.currency,
        "invalid mixed wallet currency"
    );
    let locked = initial.max(maintenance).min(cash);
    let mut balances = vec![balance(cash, locked)?];
    let mut reserves = HashMap::new();

    for reserve in foreign_reserves {
        anyhow::ensure!(
            reserves
                .insert(reserve.currency, native(*reserve)?)
                .is_none(),
            "duplicate mixed foreign reserve"
        );
    }

    for foreign in foreign_cash {
        let total = native(*foreign)?;
        anyhow::ensure!(
            balances.iter().all(|b| b.total.currency != total.currency),
            "duplicate mixed balance"
        );
        let reserved = reserves
            .remove(&total.currency)
            .unwrap_or_else(|| Money::zero(total.currency));
        balances.push(balance(total, reserved)?);
    }
    anyhow::ensure!(reserves.is_empty(), "unmatched mixed foreign reserve");
    let margins = if initial.is_zero() && maintenance.is_zero() {
        vec![]
    } else {
        vec![MarginBalance::new_checked(initial, maintenance, None)?]
    };

    Ok((balances, margins))
}

fn snapshot(
    sample: &MixedAccountSnapshot,
    marks: &[MixedMark],
    base: Option<Currency>,
    convert: bool,
    registration: bool,
) -> anyhow::Result<PortfolioSnapshot> {
    anyhow::ensure!(!sample.at.is_zero(), "missing mixed snapshot time");
    let currency = sample.currency;
    let money = |amount_nanos| {
        native(ExactMoney {
            currency,
            amount_nanos,
        })
    };
    let equity = money(sample.equity_nanos)?;
    anyhow::ensure!(
        currency == Currency::RUB()
            && sample.bond_values_reconcile()
            && sample.pnls_reconcile()
            && sample.instrument_values.as_ref().is_none_or(|rows| {
                rows.iter().all(|(id, row)| {
                    id.venue == sample.account.get_issuer()
                        && (row.bond_values.is_none() || marks.iter().any(|mark| {
                            matches!(mark, MixedMark::Bond(m) if m.quote.instrument == *id)
                        }))
                })
            }),
        "invalid mixed snapshot currency, bond values or PnL"
    );
    let (balances, margins) = wallet(
        &sample.collateral,
        &sample.foreign_cash,
        &sample.foreign_cash_reserves,
    )?;

    if registration {
        anyhow::ensure!(
            sample.revision == 0
                && sample.net_transfers_nanos.is_none()
                && balances[0].total == equity
                && margins.is_empty()
                && balances.iter().skip(1).all(|b| b.total.is_zero()),
            "mixed snapshot requires unencumbered opening capital"
        );
    }
    let mut event = PortfolioSnapshot::new(
        sample.account,
        AccountType::Margin,
        base,
        balances,
        margins,
        vec![money(sample.unrealized_nanos)?],
        vec![money(sample.realized_nanos)?],
        vec![equity],
        (convert && base == Some(currency)).then_some(equity),
        false,
        vec![],
        vec![],
        vec![],
        UUID4::new(),
        sample.at,
        sample.at,
    );
    event.is_registration = registration;
    mark_freshness(&mut event, marks)?;
    Ok(event)
}

fn reconcile(
    account: &AccountAny,
    id: AccountId,
    balances: &[AccountBalance],
    margins: &[MarginBalance],
) -> anyhow::Result<()> {
    let AccountAny::Margin(margin) = account else {
        anyhow::bail!("mixed snapshots require a margin account");
    };
    anyhow::ensure!(
        margin.id() == id
            && margin.margins.is_empty()
            && margin.account_margins.len() == margins.len()
            && margin
                .account_margin(&Currency::RUB())
                .map(|m| (m.initial, m.maintenance))
                == margins.first().map(|m| (m.initial, m.maintenance))
            && margin.balances().len() == balances.len()
            && balances
                .iter()
                .all(|b| margin
                    .balance(Some(b.total.currency))
                    .is_some_and(|v| v.total == b.total
                        && v.free == b.free
                        && v.locked == b.locked)),
        "native wallet or collateral differs from mixed valuation"
    );
    Ok(())
}

impl Portfolio {
    /// Reserve a mixed account for scheduled equity samples before account creation.
    ///
    /// # Errors
    /// Returns an error if another snapshot owner has already started sampling.
    pub fn register_mixed_snapshot_account(&self, id: AccountId) -> anyhow::Result<()> {
        let mut state = self.inner.borrow_mut();
        if state.mixed_snapshot_accounts.contains(&id) {
            return Ok(());
        }
        anyhow::ensure!(
            !state.owns_bond_positions(id)
                && !state.futures_snapshot_accounts.contains(&id)
                && !state.portfolio_snapshots.contains_key(&id)
                && !state.equity_curve_accounts.contains(&id)
                && !state.equity_curve_finalized,
            "register mixed account before generic equity sampling"
        );
        state.mixed_snapshot_accounts.insert(id);
        Ok(())
    }

    /// Record the current committed valuation after checking the native wallet.
    ///
    /// # Errors
    /// Returns an error if the clock, history, account or amounts disagree.
    pub fn record_mixed_snapshot(
        &self,
        sample: &MixedAccountSnapshot,
        marks: &[MixedMark],
    ) -> anyhow::Result<()> {
        self.install_mixed_samples(&[(sample, marks)], false, None)
    }

    /// Restore authenticated checkpoint samples without replaying past notifications.
    /// The restored wallet may have advanced since the last scheduled sample.
    ///
    /// # Errors
    /// Returns an error if history is invalid, already populated or ahead of the clock.
    pub fn restore_mixed_snapshots(
        &self,
        samples: &[(&MixedAccountSnapshot, &[MixedMark])],
    ) -> anyhow::Result<()> {
        self.install_mixed_samples(samples, true, None)
    }

    /// Restore published observations when a strategy changed the wallet at
    /// the last sample timestamp. The authenticated history retains its original
    /// balances. Reconcile the current account against the resulting ledger.
    ///
    /// # Errors
    ///
    /// Returns an error if the financial owner, clock, revision or wallet differs.
    pub fn restore_mixed_snapshots_after_orders(
        &self,
        samples: &[(&MixedAccountSnapshot, &[MixedMark])],
        projection: &FinancialProjection,
        orders: &FuturesOrderReservations,
        book: &TermsBook,
    ) -> anyhow::Result<()> {
        let last = samples.last().context("missing mixed samples")?.0;
        let now = self.clock.borrow().timestamp_ns();
        anyhow::ensure!(
            last.at == now
                && last.revision <= projection.revision()
                && projection.scope().account == last.account.to_string()
                && self
                    .inner
                    .borrow()
                    .mixed_position_revisions
                    .get(&last.account)
                    .is_some_and(|(dataset, revision)| dataset == &projection.scope().dataset
                        && *revision == projection.revision()),
            "mixed post-sample ledger differs from restored positions"
        );
        let collateral = orders.collateral(projection, book, now)?;
        let mut foreign = projection
            .cash_balances()
            .filter(|cash| cash.currency != last.currency)
            .collect::<Vec<_>>();
        let reserves = orders
            .foreign_cash_reserves(projection, book, now)?
            .into_values()
            .filter(|reserve| reserve.amount_nanos != 0)
            .collect::<Vec<_>>();

        if last.revision == projection.revision() {
            // A reservation can change the locks but cannot transfer any cash.
            foreign.sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));
            anyhow::ensure!(
                last.collateral.cash == collateral.cash && last.foreign_cash == foreign,
                "cash changed without a financial revision"
            );
        } else {
            anyhow::ensure!(
                projection.last_effective() == Some(now),
                "missing same-clock financial change after mixed sample"
            );
        }
        let current = wallet(&collateral, &foreign, &reserves)?;
        self.install_mixed_samples(samples, true, Some(&current))
    }

    fn install_mixed_samples(
        &self,
        samples: &[(&MixedAccountSnapshot, &[MixedMark])],
        restore: bool,
        current: Option<&(Vec<AccountBalance>, Vec<MarginBalance>)>,
    ) -> anyhow::Result<()> {
        let id = samples.first().context("missing mixed samples")?.0.account;
        let now = self.clock.borrow().timestamp_ns();
        let cache = self.cache.borrow();
        let account = cache.try_account(&id)?;
        let mut state = self.inner.borrow_mut();
        let isolated = if let Some(instruments) = state.dated_mixed_observation_accounts.get(&id) {
            let ids: Vec<_> = instruments.iter().copied().collect();
            cache.is_isolated_mixed_account(&id, &ids)
        } else {
            cache
                .positions(None, None, None, Some(&id), None)
                .is_empty()
                && cache.orders(None, None, None, Some(&id), None).is_empty()
        };
        anyhow::ensure!(isolated, "mixed snapshot requires an isolated account");
        let history = state.portfolio_snapshots.get(&id);
        let mut prior = history.and_then(|rows| rows.back()).map(|row| row.ts_event);
        let mut revision = state.dated_snapshot_revisions.get(&id).copied();
        anyhow::ensure!(
            state.mixed_snapshot_accounts.contains(&id)
                && (!restore || prior.is_none())
                && prior.is_some() == revision.is_some()
                && samples.len()
                    <= SNAPSHOT_BUFFER_CAP.saturating_sub(history.map_or(0, |rows| rows.len())),
            "invalid mixed snapshot ownership or history"
        );
        let mut events = Vec::with_capacity(samples.len());
        let mut previous = state.mixed_net_transfers.get(&id).copied();
        let mut flows = Vec::new();

        for &(sample, marks) in samples {
            anyhow::ensure!(
                sample.account == id
                    && sample.at <= now
                    && (restore || sample.at == now)
                    && prior.is_none_or(|at| at < sample.at)
                    && revision.is_none_or(|r| r <= sample.revision),
                "mixed sample clock or revision mismatch"
            );
            let event = snapshot(
                sample,
                marks,
                account.base_currency(),
                self.config.convert_to_account_base_currency,
                prior.is_none(),
            )?;

            if event.is_registration {
                let starting = account.starting_balances();
                anyhow::ensure!(
                    starting.len() == event.balances.len()
                        && event
                            .balances
                            .iter()
                            .all(|b| starting.get(&b.total.currency) == Some(&b.total)),
                    "mixed opening differs from starting balances"
                );
            }

            if sample.at == now {
                if let Some((balances, margins)) = current {
                    reconcile(&account, id, balances, margins)?;
                } else {
                    reconcile(&account, id, &event.balances, &event.margins)?;
                }
            }
            anyhow::ensure!(
                (previous.is_none() || sample.net_transfers_nanos.is_some())
                    && (revision != Some(sample.revision)
                        || previous == sample.net_transfers_nanos),
                "inconsistent mixed transfer history"
            );

            if let Some(total) = sample.net_transfers_nanos {
                let delta = total
                    .checked_sub(previous.unwrap_or_default())
                    .context("mixed transfer difference overflow")?;

                if delta != 0 {
                    let amount = native(ExactMoney {
                        currency: sample.currency,
                        amount_nanos: delta,
                    })?;
                    let key = (id, format!("mixed:{:020}", sample.at.as_u64()));
                    anyhow::ensure!(
                        !state.calculated_transfers.contains_key(&key),
                        "duplicate mixed flow"
                    );
                    flows.push((key, (sample.at, amount)));
                }
            }
            previous = sample.net_transfers_nanos;
            events.push(event);
            prior = Some(sample.at);
            revision = Some(sample.revision);
        }
        let last = samples.last().context("missing mixed samples")?.0;

        state.calculated_transfers.extend(flows);
        if let Some(total) = previous {
            state.mixed_net_transfers.insert(id, total);
        }

        if let Some(values) = last.bond_values {
            state.dated_bond_values.insert(id, (last.currency, values));
        } else {
            state.dated_bond_values.remove(&id);
        }

        if let Some(rows) = &last.instrument_values {
            state.dated_instrument_values.insert(id, rows.clone());
        } else {
            state.dated_instrument_values.remove(&id);
        }
        let publish = (!restore).then(|| events[0].clone());
        state
            .dated_snapshot_revisions
            .insert(id, revision.context("missing mixed revision")?);
        state
            .portfolio_snapshots
            .entry(id)
            .or_default()
            .extend(events);
        drop(state);
        drop(account);
        drop(cache);

        if let Some(event) = publish {
            msgbus::publish_portfolio_snapshot(format!("events.portfolio.{id}").into(), &event);
        }
        Ok(())
    }

    pub(super) fn dated_accounts(
        &self,
        venue: Venue,
        account: Option<&AccountId>,
    ) -> Option<Vec<AccountId>> {
        let state = self.inner.borrow();
        let cache = self.cache.borrow();
        let mut ids: Vec<_> = state
            .mixed_snapshot_accounts
            .iter()
            .chain(&state.bond_snapshot_accounts)
            .chain(&state.unvalued_bond_accounts)
            .filter(|id| {
                (id.get_issuer() == venue || cache.sandbox_bond_venue(**id) == Some(venue))
                    && account.is_none_or(|filter| filter == *id)
            })
            .copied()
            .collect();
        ids.sort_unstable();
        (!ids.is_empty()).then_some(ids)
    }

    #[cfg(feature = "python")]
    pub(crate) fn dated_valuation_venues(&self, account: Option<&AccountId>) -> Vec<Venue> {
        let state = self.inner.borrow();
        let cache = self.cache.borrow();
        let mut venues: Vec<_> = state
            .mixed_snapshot_accounts
            .iter()
            .chain(&state.bond_snapshot_accounts)
            .chain(&state.unvalued_bond_accounts)
            .filter(|id| account.is_none_or(|filter| filter == *id))
            .map(|id| {
                cache
                    .sandbox_bond_venue(*id)
                    .unwrap_or_else(|| id.get_issuer())
            })
            .collect();
        venues.sort_unstable();
        venues
    }

    pub(super) fn dated_totals(
        &self,
        accounts: &[AccountId],
        target: Option<Currency>,
        metric: DatedMetric,
    ) -> Option<IndexMap<Currency, Money>> {
        let value = self.dated_value(accounts, None, target, metric)?;

        if matches!(metric, DatedMetric::Exposure) && value.is_zero() {
            return Some(IndexMap::new());
        }
        Some(IndexMap::from([(value.currency, value)]))
    }

    pub(super) fn dated_value(
        &self,
        accounts: &[AccountId],
        instrument: Option<InstrumentId>,
        target: Option<Currency>,
        metric: DatedMetric,
    ) -> Option<Money> {
        let state = self.inner.borrow();
        let currency = Currency::RUB();
        let now = self.clock.borrow().timestamp_ns();
        let mut total = Money::zero(currency);
        let mut found = false;

        if target.is_some_and(|c| c != currency) {
            return None;
        }

        for account in accounts {
            let event = state.current_dated_snapshot(*account, now)?;
            let value = if let Some(id) = instrument {
                let Some(row) = state.dated_instrument_values.get(account)?.get(&id) else {
                    continue;
                };
                let amount_nanos = match metric {
                    DatedMetric::Realized => row.realized_nanos,
                    DatedMetric::Unrealized => row.unrealized_nanos,
                    DatedMetric::Exposure => row.signed_notional_nanos.checked_abs()?,
                    DatedMetric::Equity | DatedMetric::Mark => return None,
                };
                native(ExactMoney {
                    currency,
                    amount_nanos,
                })
                .ok()?
            } else {
                match metric {
                    DatedMetric::Equity => *event.total_equity.first()?,
                    DatedMetric::Realized => *event.realized_pnls.first()?,
                    DatedMetric::Unrealized => *event.unrealized_pnls.first()?,
                    DatedMetric::Exposure | DatedMetric::Mark => {
                        let rows = state.dated_instrument_values.get(account)?;
                        let amount_nanos = rows.values().try_fold(0_i128, |sum, row| {
                            let signed = row.signed_notional_nanos;
                            sum.checked_add(if matches!(metric, DatedMetric::Exposure) {
                                signed.checked_abs()?
                            } else {
                                signed
                            })
                        })?;
                        native(ExactMoney {
                            currency,
                            amount_nanos,
                        })
                        .ok()?
                    }
                }
            };
            total = total.checked_add(value)?;
            found = true;
        }
        found.then_some(total)
    }

    pub(super) fn apply_mixed_equity(
        &self,
        analyzer: &mut PortfolioAnalyzer,
    ) -> anyhow::Result<()> {
        let state = self.inner.borrow();
        if state.mixed_snapshot_accounts.is_empty() {
            return Ok(());
        }
        let cache = self.cache.borrow();
        let now = self.clock.borrow().timestamp_ns();
        let mut translated = HashSet::new();

        for id in &state.mixed_snapshot_accounts {
            let history = state
                .portfolio_snapshots
                .get(id)
                .context("missing mixed snapshots")?;
            let last = history.back().context("missing final mixed valuation")?;
            anyhow::ensure!(
                history.front().is_some_and(|row| row.is_registration)
                    && last.ts_event == now
                    && last.total_equity.len() == 1,
                "mixed analysis requires opening and current final valuations"
            );
            let account = cache.try_account(id)?;
            reconcile(&account, last.account_id, &last.balances, &last.margins)?;
            let equity = last.total_equity[0];

            // Replace only this wallet's contribution. Foreign cash is already
            // translated in economic equity. Other venues retain their balances.
            for balance in &last.balances {
                let currency = balance.total.currency;
                let total = analyzer
                    .account_balances
                    .get(&currency)
                    .context("missing mixed analysis balance")?;
                let remaining = total
                    .checked_sub(balance.total)
                    .context("mixed balance overflow")?;

                if currency == equity.currency {
                    analyzer.account_balances.insert(
                        currency,
                        remaining
                            .checked_add(equity)
                            .context("mixed equity overflow")?,
                    );
                } else {
                    translated.insert(currency);
                    analyzer.account_balances.insert(currency, remaining);
                }
            }
        }
        let keep = |currency: &Currency| {
            !translated.contains(currency)
                || cache.accounts_all_refs().any(|a| {
                    !state.mixed_snapshot_accounts.contains(&a.id())
                        && (a.balances().contains_key(currency)
                            || a.starting_balances().contains_key(currency))
                })
        };
        analyzer.account_balances.retain(|c, _| keep(c));
        analyzer.account_balances_starting.retain(|c, _| keep(c));
        Ok(())
    }
}

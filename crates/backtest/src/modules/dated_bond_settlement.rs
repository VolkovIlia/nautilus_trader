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

//! Scheduled replay of externally confirmed bond executions in a dedicated
//! simulated cash account. No synthetic orders or native positions are emitted.

use std::{cell::RefCell, collections::HashSet};

use anyhow::{Context, ensure};
use nautilus_core::UnixNanos;
use nautilus_model::{
    accounts::Account,
    data::Data,
    financial::{
        CashAuthority, DatedTerms, ExactMoney, FinancialAction, FinancialEvent,
        FinancialPosition, FinancialProjection, FinancialScope, PublishedBondQuote, TermsBook,
    },
    identifiers::{AccountId, Venue},
    types::{Currency, Money},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{AccountAdjustmentOutcome, ExchangeContext, SimulationModule, SimulationModuleResult};

/// Confirmed historical execution with explicit trade and settlement clocks.
/// The owner authenticates all supplied source evidence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduledBondExecution {
    pub execution_id: String,
    pub position_id: String,
    pub trade_id: String,
    pub source_sha256: String,
    pub quote: PublishedBondQuote,
    pub delta: Decimal,
    pub commission: ExactMoney,
}

#[derive(Clone, Copy, Debug)]
enum Boundary {
    Reserve(usize),
    Settle(usize),
}

#[derive(Debug)]
struct State {
    next: usize,
    projection: FinancialProjection,
    pending: Option<(FinancialProjection, usize)>,
    failed: bool,
}

/// Native simulation-clock adapter for the existing bond projection. Only an
/// isolated RUB account without native orders or positions is supported: the
/// projection owns bond title, and the exchange owns the mirrored cash wallet.
#[derive(Debug)]
pub struct DatedBondSettlementModule {
    venue: Venue,
    account: AccountId,
    currency: Currency,
    scope: FinancialScope,
    opening: ExactMoney,
    book: TermsBook,
    executions: Vec<ScheduledBondExecution>,
    schedule: Vec<(UnixNanos, Boundary)>,
    state: RefCell<State>,
}

fn native_money(value: ExactMoney) -> anyhow::Result<Money> {
    let decimal = Decimal::try_from_i128_with_scale(value.amount_nanos, 9)?;
    let money = Money::from_decimal_exact(decimal, value.currency)?;
    ensure!(money.as_decimal() == decimal, "inexact native bond cash amount");
    Ok(money)
}

impl DatedBondSettlementModule {
    /// Build immutable execution boundaries. Settlement precedes new reserves
    /// at a shared timestamp; execution ID provides deterministic ordering.
    ///
    /// # Errors
    /// Rejects malformed, duplicated or out-of-scope executions and opening cash.
    pub fn new(
        venue: Venue,
        account: AccountId,
        dataset: String,
        opening: ExactMoney,
        terms: Vec<DatedTerms>,
        executions: Vec<ScheduledBondExecution>,
    ) -> anyhow::Result<Self> {
        ensure!(!executions.is_empty() && executions.len() <= 2048, "invalid bond execution schedule");
        ensure!(opening.currency.code.as_str() == "RUB" && opening.amount_nanos >= 0,
            "nonnegative RUB opening cash required");
        native_money(opening)?;
        let book = TermsBook::new(terms)?;
        let scope = FinancialScope {
            dataset, environment: "backtest".into(), account: account.to_string(),
        };
        let projection = FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![opening])?;
        let mut ids = HashSet::new();
        let mut trades = HashSet::new();
        let mut schedule = Vec::with_capacity(executions.len() * 2);
        for (i, execution) in executions.iter().enumerate() {
            let quote = &execution.quote;
            ensure!(quote.instrument.venue == venue && !quote.trade_at.is_zero()
                && quote.trade_at < quote.settlement_at && quote.available_at <= quote.trade_at
                && execution.commission.currency == opening.currency && !execution.delta.is_zero(),
                "invalid bond execution scope or chronology");
            ensure!(!execution.execution_id.is_empty() && execution.execution_id.len() <= 480
                && execution.execution_id.trim() == execution.execution_id
                && !execution.execution_id.chars().any(char::is_control)
                && ids.insert(&execution.execution_id)
                && trades.insert((quote.instrument, &execution.trade_id)),
                "duplicate or invalid bond execution identity");
            schedule.push((quote.trade_at, Boundary::Reserve(i)));
            schedule.push((quote.settlement_at, Boundary::Settle(i)));
        }
        schedule.sort_unstable_by(|(a, left), (b, right)| {
            let key = |boundary: &Boundary| match boundary {
                Boundary::Settle(i) => (0, executions[*i].execution_id.as_str()),
                Boundary::Reserve(i) => (1, executions[*i].execution_id.as_str()),
            };
            a.cmp(b).then_with(|| key(left).cmp(&key(right)))
        });
        Ok(Self {
            venue, account, currency: opening.currency, scope, opening, book,
            executions, schedule, state: RefCell::new(State {
                next: 0, projection, pending: None, failed: false,
            }),
        })
    }

    /// Committed position snapshot, not a native execution-engine position.
    #[must_use]
    pub fn position(&self, id: &str) -> Option<FinancialPosition> {
        self.state.borrow().projection.position(id).cloned()
    }

    /// Number of committed trade/settlement boundaries.
    #[must_use]
    pub fn applied_count(&self) -> usize { self.state.borrow().next }

    /// Current exact reserved bond cash in nanounits.
    ///
    /// # Errors
    /// Rejects aggregate overflow.
    pub fn reserved_cash(&self) -> anyhow::Result<i128> {
        self.state.borrow().projection.reserved_bond_cash(self.currency)
    }

    fn stage(&self, state: &State, at: UnixNanos)
        -> anyhow::Result<(FinancialProjection, Money, usize)> {
        let mut next = state.projection.clone();
        let mut cursor = state.next;
        let before = next.balance(self.currency).context("missing opening RUB cash")?;
        while let Some(&(deadline, boundary)) = self.schedule.get(cursor) {
            if deadline != at { break; }
            let (index, settle) = match boundary {
                Boundary::Reserve(i) => (i, false),
                Boundary::Settle(i) => (i, true),
            };
            let execution = &self.executions[index];
            let quote = execution.quote.clone();
            let action = if settle {
                ensure!(next.pending_bond(quote.instrument, &execution.trade_id).is_some(),
                    "scheduled settlement lacks retained execution");
                FinancialAction::SettledBondFill {
                    position_id: execution.position_id.clone(),
                    trade_id: execution.trade_id.clone(), quote,
                    delta: execution.delta, commission: execution.commission,
                }
            } else {
                FinancialAction::ReserveBondFill {
                    position_id: execution.position_id.clone(),
                    trade_id: execution.trade_id.clone(), quote,
                    delta: execution.delta, commission: execution.commission,
                }
            };
            let revision = next.revision();
            let suffix = if settle { "settle" } else { "reserve" };
            let event = FinancialEvent {
                scope: self.scope.clone(),
                event_id: format!("{}:{suffix}", execution.execution_id),
                source_sha256: execution.source_sha256.clone(),
                effective_at: at, available_at: at,
                sequence: revision.checked_add(1).context("bond sequence overflow")?,
                expected_revision: revision, action,
            };
            let receipt = next.apply(&self.book, event)?;
            for effect in receipt.calculated_effects {
                ensure!(effect.currency == self.currency, "non-RUB bond settlement effect");
                native_money(effect)?;
            }
            cursor += 1;
        }
        ensure!(cursor > state.next, "no scheduled bond boundary");
        let after = next.balance(self.currency).context("missing settled RUB cash")?;
        let change = after.checked_sub(before).context("bond batch cash overflow")?;
        native_money(ExactMoney { currency: self.currency, amount_nanos: after })?;
        let money = native_money(ExactMoney { currency: self.currency, amount_nanos: change })?;
        Ok((next, money, cursor))
    }
}

impl SimulationModule for DatedBondSettlementModule {
    fn scheduled_deadlines(&self) -> Vec<UnixNanos> {
        let mut deadlines: Vec<_> = self.schedule.iter().map(|(at, _)| *at).collect();
        deadlines.dedup();
        deadlines
    }

    fn pre_process(&self, _: &Data) -> anyhow::Result<()> { Ok(()) }

    fn process(&self, ts_now: UnixNanos, ctx: &ExchangeContext)
        -> anyhow::Result<SimulationModuleResult> {
        ensure!(ctx.venue == self.venue, "bond schedule venue mismatch");
        let mut state = self.state.borrow_mut();
        ensure!(!state.failed && state.pending.is_none(), "bond acknowledgement unresolved");
        // No native fills are permitted on this dedicated account, including
        // closed orders/positions: otherwise ownership and cash could be doubled.
        ensure!(ctx.cache.orders(None, None, None, Some(&self.account), None).is_empty()
            && ctx.cache.positions(None, None, None, Some(&self.account), None).is_empty(),
            "bond schedule requires isolated account without native execution");
        let account = ctx.cache.account_for_venue(&ctx.venue).context("bond schedule account missing")?;
        ensure!(Account::id(&*account) == self.account && Account::is_cash_account(&*account),
            "bond schedule account identity/type mismatch");
        let balance = account.balance(Some(self.currency)).context("missing native RUB wallet")?;
        let expected = native_money(ExactMoney {
            currency: self.currency,
            amount_nanos: state.projection.balance(self.currency).context("missing projected wallet")?,
        })?;
        ensure!(balance.total == expected && balance.free == expected,
            "native bond wallet drift or external lock");
        let Some(&(at, _)) = self.schedule.get(state.next) else {
            return Ok(SimulationModuleResult::NotReady);
        };
        ensure!(ts_now <= at, "missed scheduled bond deadline");
        if ts_now < at { return Ok(SimulationModuleResult::NotReady); }
        let (next, money, cursor) = self.stage(&state, at)?;
        let total = balance.total.checked_add(money).context("bond native total overflow")?;
        let free = balance.free.checked_add(money).context("bond native free overflow")?;
        ensure!(!total.is_negative() && !free.is_negative(), "bond native cash insufficient");
        state.pending = Some((next, cursor));
        Ok(SimulationModuleResult::Completed(
            if money.as_decimal().is_zero() { vec![] } else { vec![money] }
        ))
    }

    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        let Some((next, cursor)) = state.pending.take() else {
            state.failed = true;
            anyhow::bail!("unexpected bond settlement acknowledgement");
        };
        let no_change = next.balance(self.currency) == state.projection.balance(self.currency);
        if state.failed || (no_change && !outcomes.is_empty())
            || (!no_change && outcomes != [AccountAdjustmentOutcome::Applied]) {
            state.failed = true;
            anyhow::bail!("bond cash application failed; reset required");
        }
        state.projection = next;
        state.next = cursor;
        Ok(())
    }

    fn log_diagnostics(&self) -> anyhow::Result<()> {
        let state = self.state.borrow();
        ensure!(!state.failed && state.pending.is_none(), "unresolved bond settlement acknowledgement");
        log::info!("Bond replay: {} of {} boundaries processed", state.next, self.schedule.len());
        Ok(())
    }

    fn reset(&self) -> anyhow::Result<()> {
        let projection = FinancialProjection::new(
            self.scope.clone(), CashAuthority::Calculated, vec![self.opening],
        )?;
        *self.state.borrow_mut() = State { next: 0, projection, pending: None, failed: false };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::financial::{MarginRates, MoneyTerms, QuoteConvention};

    fn fixture() -> (ExactMoney, DatedTerms, ScheduledBondExecution) {
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = "OFZ.MOEX".parse().unwrap();
        let opening = ExactMoney { currency, amount_nanos: 2_000_000_000_000 };
        let terms = DatedTerms {
            id: "bond".into(), instrument, effective_from: 1_u64.into(), effective_to: None,
            available_at: 1_u64.into(), source_sha256: "a".repeat(64), supersedes: None,
            money: MoneyTerms {
                currency, lot_size: Decimal::ONE, quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2), margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800), nominal_currency: currency, nominal_fx: None,
                },
            },
        };
        let execution = ScheduledBondExecution {
            execution_id: "buy".into(), position_id: "position".into(), trade_id: "trade".into(),
            source_sha256: "b".repeat(64), delta: Decimal::from(2),
            commission: ExactMoney { currency, amount_nanos: 1_000_000_000 },
            quote: PublishedBondQuote {
                instrument, terms_id: terms.id.clone(), trade_at: 2_u64.into(),
                settlement_at: 4_u64.into(), available_at: 2_u64.into(),
                accrual_source_sha256: "c".repeat(64), clean_percent: Decimal::from(99),
                accrued_per_bond: Decimal::new(1234, 2),
            },
        };
        (opening, terms, execution)
    }

    #[test]
    fn moex_cash_schedule_bond_reserves_then_settles_on_acknowledgement() {
        let (opening, terms, execution) = fixture();
        let module = DatedBondSettlementModule::new(
            Venue::from("MOEX"), AccountId::from("MOEX-001"), "fixture".into(),
            opening, vec![terms], vec![execution],
        ).unwrap();
        assert_eq!(module.scheduled_deadlines(), vec![2_u64.into(), 4_u64.into()]);
        {
            let mut state = module.state.borrow_mut();
            let (next, money, cursor) = module.stage(&state, 2_u64.into()).unwrap();
            assert!(money.as_decimal().is_zero());
            state.pending = Some((next, cursor));
        }
        module.acknowledge(&[]).unwrap();
        assert_eq!(module.reserved_cash().unwrap(), 1_609_680_000_000);
        assert!(module.position("position").is_none());
        {
            let mut state = module.state.borrow_mut();
            let (next, money, cursor) = module.stage(&state, 4_u64.into()).unwrap();
            assert_eq!(money.as_decimal(), Decimal::new(-160968, 2));
            state.pending = Some((next, cursor));
        }
        assert!(module.position("position").is_none());
        module.acknowledge(&[AccountAdjustmentOutcome::Applied]).unwrap();
        assert_eq!(module.applied_count(), 2);
        assert_eq!(module.reserved_cash().unwrap(), 0);
        assert_eq!(module.position("position").unwrap().quantity(), Decimal::from(2));
        module.reset().unwrap();
        assert_eq!(module.applied_count(), 0);
        assert!(module.position("position").is_none());
    }

    #[test]
    fn moex_cash_schedule_bond_failed_batch_does_not_commit() {
        let (opening, terms, first) = fixture();
        let second = ScheduledBondExecution {
            execution_id: "second".into(), position_id: "second".into(),
            trade_id: "second".into(), ..first.clone()
        };
        let module = DatedBondSettlementModule::new(
            Venue::from("MOEX"), AccountId::from("MOEX-001"), "fixture".into(),
            opening, vec![terms], vec![second, first],
        ).unwrap();
        assert!(module.stage(&module.state.borrow(), 2_u64.into()).is_err());
        assert_eq!(module.applied_count(), 0);
        assert_eq!(module.reserved_cash().unwrap(), 0);
    }
}

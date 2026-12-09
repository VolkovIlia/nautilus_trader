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

//! Scheduled confirmed futures fills and clearing on a dedicated simulated
//! margin wallet. The financial projection owns all position basis and VM;
//! no generic execution event or native Position is generated.

use std::{cell::RefCell, collections::{BTreeSet, HashSet}};

use anyhow::{Context, ensure};
use nautilus_core::UnixNanos;
use nautilus_model::{
    accounts::AccountAny,
    data::Data,
    financial::{CashAuthority, DatedTerms, ExactMoney, FinancialAction, FinancialEvent,
        FinancialProjection, FinancialScope, FuturesClearingResult, FuturesClearingSchedule,
        FuturesClearingSession, MarginKind, PositionTreatment, QuantityUnit, QuoteConvention, Side, TermsBook, VariationFormula},
    identifiers::{AccountId, InstrumentId, Venue},
    types::Money,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{AccountAdjustmentOutcome, ExchangeContext, IsolatedFuturesWalletUpdate, SimulationModule, SimulationModuleResult};
use nautilus_model::accounts::Account;

/// Explicit historical execution, not a synthetic strategy fill.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduledFuturesFill {
    pub id: String,
    pub source_sha256: String,
    pub at: UnixNanos,
    pub available_at: UnixNanos,
    pub position_id: String,
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub formula: VariationFormula,
    pub delta: Decimal,
    pub price: Decimal,
    pub commission: ExactMoney,
}

#[derive(Clone, Debug)]
struct ReplayState {
    projection: FinancialProjection,
    clearing: FuturesClearingSchedule,
    next_fill: usize,
    last_clearing: Option<FuturesClearingResult>,
    native_margin: Option<(Money, Money)>,
}

#[derive(Debug)]
struct State {
    committed: ReplayState,
    pending: Option<ReplayState>,
    failed: bool,
}

/// Replays explicit futures executions and clearing sessions at native engine
/// deadlines. A single net cash adjustment is acknowledged before the
/// financial projection advances. Gross collateral is mirrored in MarginAccount;
/// generic native trading must not share this account.
#[derive(Debug)]
pub struct DatedFuturesClearingModule {
    venue: Venue,
    account: AccountId,
    opening: ExactMoney,
    book: TermsBook,
    fills: Vec<ScheduledFuturesFill>,
    deadlines: Vec<UnixNanos>,
    initial: ReplayState,
    state: RefCell<State>,
}

fn native_money(value: ExactMoney) -> anyhow::Result<Money> {
    let decimal = Decimal::try_from_i128_with_scale(value.amount_nanos, 9)?;
    let money = Money::from_decimal_exact(decimal, value.currency)?;
    ensure!(money.as_decimal() == decimal, "inexact native futures wallet amount");
    Ok(money)
}

impl DatedFuturesClearingModule {
    /// Build a deterministic replay from explicit historical fills and marks.
    /// At a shared timestamp, fills precede clearing in supplied fill order.
    /// # Errors
    /// Rejects invalid scope, clocks, duplicate trade IDs or foreign instruments.
    pub fn new(venue: Venue, account: AccountId, dataset: String, opening: ExactMoney,
        terms: Vec<DatedTerms>, mut fills: Vec<ScheduledFuturesFill>,
        sessions: Vec<FuturesClearingSession>) -> anyhow::Result<Self> {
        ensure!(opening.currency.code.as_str() == "RUB" && opening.amount_nanos >= 0,
            "nonnegative RUB opening cash required");
        native_money(opening)?;
        ensure!(fills.len() <= 10_000, "futures fill inventory limit exceeded");
        let scope = FinancialScope { dataset, account: account.to_string(), environment: "backtest".into() };
        let book = TermsBook::new(terms)?;
        let mut deadlines = BTreeSet::new();
        let mut ids = HashSet::new();
        // Stable sort preserves explicit source ordering for simultaneous fills.
        fills.sort_by_key(|fill| fill.at);
        for fill in &fills {
            ensure!(!fill.id.is_empty() && fill.id.len() <= 480 && ids.insert(fill.id.as_str())
                && !fill.at.is_zero() && fill.available_at == fill.at
                && fill.instrument.venue == venue && !fill.delta.is_zero()
                && fill.commission.currency == opening.currency, "invalid scheduled futures fill");
            let terms = book.resolve(fill.instrument, fill.at, fill.available_at)?;
            ensure!(terms.id == fill.terms_id && terms.money.currency == opening.currency
                && matches!(terms.money.quotation, QuoteConvention::Points { .. }),
                "invalid scheduled futures fill terms");
            deadlines.insert(fill.at);
        }
        for session in &sessions {
            ensure!(session.marks.iter().all(|mark| mark.instrument.venue == venue),
                "clearing mark outside venue");
            deadlines.insert(session.at);
        }
        let clearing = FuturesClearingSchedule::new(scope.clone(), opening.currency, sessions)?;
        let projection = FinancialProjection::new(scope, CashAuthority::Calculated, vec![opening])?;
        let initial = ReplayState { projection, clearing, next_fill: 0, last_clearing: None, native_margin: None };
        Ok(Self { venue, account, opening, book, fills, deadlines: deadlines.into_iter().collect(),
            state: RefCell::new(State { committed: initial.clone(), pending: None, failed: false }),
            initial })
    }

    /// Last acknowledged projection, including settled clearing basis.
    #[must_use]
    pub fn projection(&self) -> FinancialProjection { self.state.borrow().committed.projection.clone() }

    /// Last acknowledged session report, including both gross requirements.
    #[must_use]
    pub fn last_clearing(&self) -> Option<FuturesClearingResult> {
        self.state.borrow().committed.last_clearing.clone()
    }

    #[must_use]
    pub fn applied_count(&self) -> usize { self.state.borrow().committed.clearing.applied_count() }

    // Recompute gross requirements after every fill and clearing, so closing
    // positions releases locks even between clearing sessions.
    fn requirements(&self, projection: &FinancialProjection, at: UnixNanos)
        -> anyhow::Result<(Money, Money)> {
        let zero = ExactMoney { currency: self.opening.currency, amount_nanos: 0 };
        let mut initial = zero;
        let mut maintenance = zero;
        for (_, position) in projection.positions().filter(|(_, position)| !position.quantity().is_zero()) {
            let terms = self.book.resolve(position.instrument(), at, at)?;
            ensure!(terms.money.currency == self.opening.currency
                && matches!(terms.money.quotation, QuoteConvention::Points { .. }),
                "invalid dated futures margin terms");
            let side = if position.quantity() > Decimal::ZERO { Side::Buy } else { Side::Sell };
            let qty = position.quantity().abs();
            initial = initial.checked_add(terms.money.margin(side, MarginKind::Initial, qty, QuantityUnit::Native)?)?;
            maintenance = maintenance.checked_add(terms.money.margin(side, MarginKind::Maintenance, qty, QuantityUnit::Native)?)?;
        }
        Ok((native_money(initial)?, native_money(maintenance)?))
    }

    fn next_boundary(&self, state: &ReplayState) -> Option<UnixNanos> {
        self.fills.get(state.next_fill).map(|fill| fill.at).into_iter()
            .chain(state.clearing.next_deadline()).min()
    }

    fn stage(&self, state: &ReplayState, at: UnixNanos) -> anyhow::Result<ReplayState> {
        let mut next = state.clone();
        while let Some(fill) = self.fills.get(next.next_fill).filter(|fill| fill.at == at) {
            let sequence = next.projection.last_sequence().unwrap_or(0).checked_add(1)
                .context("futures replay sequence overflow")?;
            let event = FinancialEvent {
                scope: next.projection.scope().clone(), event_id: format!("futures-fill:{}", fill.id),
                source_sha256: fill.source_sha256.clone(), effective_at: at, available_at: at,
                sequence, expected_revision: next.projection.revision(),
                action: FinancialAction::Fill {
                    position_id: fill.position_id.clone(), instrument: fill.instrument,
                    terms_id: fill.terms_id.clone(), treatment: PositionTreatment::Futures(fill.formula),
                    trade_id: fill.id.clone(), delta: fill.delta, price: fill.price,
                    accrued_per_bond: None, commission: fill.commission,
                },
            };
            next.projection.apply(&self.book, event)?;
            next.next_fill += 1;
        }
        if next.clearing.next_deadline() == Some(at) {
            next.last_clearing = Some(next.clearing.advance(&mut next.projection, &self.book, at)?);
        }
        Ok(next)
    }
}

impl SimulationModule for DatedFuturesClearingModule {
    fn scheduled_deadlines(&self) -> Vec<UnixNanos> { self.deadlines.clone() }

    fn pre_process(&self, _: &Data) -> anyhow::Result<()> { Ok(()) }

    fn process(&self, at: UnixNanos, ctx: &ExchangeContext) -> anyhow::Result<SimulationModuleResult> {
        let mut state = self.state.borrow_mut();
        ensure!(!state.failed && state.pending.is_none(), "futures acknowledgement unresolved");
        ensure!(ctx.venue == self.venue && ctx.instruments.is_empty() && ctx.matching_engines.is_empty()
            && ctx.cache.orders(None, None, None, Some(&self.account), None).is_empty()
            && ctx.cache.positions(None, None, None, Some(&self.account), None).is_empty(),
            "futures replay requires dedicated venue without generic execution");
        let account = ctx.cache.account_for_venue(&self.venue).context("missing native futures wallet")?;
        let AccountAny::Margin(margin) = &*account else { anyhow::bail!("futures replay requires margin account"); };
        let prior_margin = state.committed.native_margin;
        ensure!(margin.id() == self.account && margin.margins.is_empty()
            && margin.account_margins.len() == usize::from(prior_margin.is_some())
            && margin.balances().len() == 1, "native futures account identity or collateral mismatch");
        let currency = self.opening.currency;
        let before = state.committed.projection.balance(currency).context("missing projected futures wallet")?;
        let expected = native_money(ExactMoney { currency, amount_nanos: before })?;
        let balance = margin.balance(Some(currency)).context("missing native RUB balance")?;
        let required = prior_margin.map_or(Money::zero(currency), |(initial, maintenance)| initial.max(maintenance));
        ensure!(margin.account_margin(&currency).map(|m| (m.initial, m.maintenance)) == prior_margin
            && balance.total == expected && balance.locked == required.min(expected)
            && balance.free.checked_add(balance.locked) == Some(expected),
            "native futures wallet drift");
        let Some(due) = self.next_boundary(&state.committed) else { return Ok(SimulationModuleResult::NotReady); };
        ensure!(at <= due, "missed futures replay deadline");
        if at < due { return Ok(SimulationModuleResult::NotReady); }
        let mut next = self.stage(&state.committed, at)?;
        let after = next.projection.balance(currency).context("missing staged futures wallet")?;
        ensure!(after >= 0, "negative futures cash requires a default handling policy");
        let total = native_money(ExactMoney { currency, amount_nanos: after })?;
        let (initial, maintenance) = self.requirements(&next.projection, at)?;
        next.native_margin = if initial.is_zero() && maintenance.is_zero() {
            None
        } else { Some((initial, maintenance)) };
        state.pending = Some(next);
        Ok(SimulationModuleResult::IsolatedFuturesWallet(IsolatedFuturesWalletUpdate {
            account: self.account, before_total: expected, before_margin: prior_margin,
            total, initial, maintenance,
        }))
    }

    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        let Some(next) = state.pending.take() else {
            state.failed = true;
            anyhow::bail!("unexpected futures acknowledgement");
        };
        if state.failed || outcomes != [AccountAdjustmentOutcome::Applied] {
            state.failed = true;
            anyhow::bail!("native futures cash adjustment failed; reset required");
        }
        state.committed = next;
        Ok(())
    }

    fn log_diagnostics(&self) -> anyhow::Result<()> {
        let state = self.state.borrow();
        ensure!(!state.failed && state.pending.is_none(), "unresolved futures acknowledgement");
        Ok(())
    }

    fn reset(&self) -> anyhow::Result<()> {
        *self.state.borrow_mut() = State { committed: self.initial.clone(), pending: None, failed: false };
        Ok(())
    }
}

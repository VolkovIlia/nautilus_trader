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

use std::{cell::{Cell, RefCell}, collections::{BTreeMap, BTreeSet, HashSet}, fmt::Debug, rc::Rc};

use anyhow::{Context, ensure};
use nautilus_core::UnixNanos;
use nautilus_common::{cache::Cache, messages::execution::{SubmitOrder, CancelOrder, futures::FuturesCommandLane}};
use nautilus_model::orders::Order;
use nautilus_risk::engine::RiskEngine;
use nautilus_execution::matching_engine::bond::{BondReplayDepth, FuturesFillPreview, preview_reserved_futures_limit, preview_reserved_futures_slice, preview_futures_liquidation};
use nautilus_model::{
    accounts::AccountAny,
    data::{Data, OrderBookDelta, OrderBookDeltas},
    financial::{CashAuthority, DatedTerms, ExactMoney, FinancialAction, FinancialEvent,
        FinancialProjection, FinancialScope, FuturesClearingResult, FuturesClearingSchedule,
        FuturesClearingSession, FuturesCashMarginStatus, FuturesCollateral, FuturesOrderIntent, FuturesOrderReservations, FuturesRiskMark, PositionTreatment, QuoteConvention, Side, TermsBook, VariationFormula},
    identifiers::{AccountId, InstrumentId, Venue},
    types::Money,
    instruments::FuturesContract,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{AccountAdjustmentOutcome, ExchangeContext, IsolatedFuturesWalletUpdate, SimulationModule, SimulationModuleResult};
use nautilus_model::accounts::Account;
use nautilus_portfolio::{Portfolio, futures::{FuturesMark, FuturesAccountSnapshot, FuturesEquityMarginStatus, value_account}};
use super::futures_order_notifications::{FuturesOrderNotification, Transition, notification};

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

/// Explicit, preloaded order lifecycle for a deterministic historical replay.
/// Historical reservations use the financial admission checks, not the live
/// RiskEngine dispatch or submission-rate budget.
#[derive(Clone, Debug)]
pub enum ScheduledFuturesOrderAction {
    Reserve(FuturesOrderIntent),
    Cancel { id: String, at: UnixNanos },
}

impl ScheduledFuturesOrderAction {
    fn at(&self) -> UnixNanos {
        match self { Self::Reserve(order) => order.at, Self::Cancel { at, .. } => *at }
    }
}

/// Explicit fee and source provenance for a simulated execution. The caller
/// must supply point-in-time fee evidence, not infer future actual trade fees.
#[derive(Clone, Debug)]
pub struct FuturesReplayFillEvidence {
    pub trade_id: String,
    pub source_sha256: String,
    pub available_at: UnixNanos,
    pub commission: ExactMoney,
}

/// Optional automatic matching policy. No synthetic fee, broker fill, or
/// trade identity is manufactured when evidence is unavailable.
pub trait FuturesReplayEvidence: Debug {
    fn execution(&self, order: &FuturesOrderIntent, preview: &FuturesFillPreview, at: UnixNanos)
        -> anyhow::Result<Option<FuturesReplayFillEvidence>>;
}

/// Fee and trade identity policy for a forced execution, independently of
/// normal order admission. Returning None leaves the exposure outstanding.
pub trait FuturesLiquidationEvidence: Debug {
    fn execution(&self, position_id: &str, preview: &FuturesFillPreview, at: UnixNanos)
        -> anyhow::Result<Option<FuturesReplayFillEvidence>>;
}

/// Acknowledged forced execution; these are financial lifecycle observations,
/// not fabricated strategy orders.
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesLiquidationRecord {
    pub at: UnixNanos,
    pub financial_revision: u64,
    pub position_id: String,
    pub trade_id: String,
    pub preview: FuturesFillPreview,
    pub commission: ExactMoney,
    pub before: FuturesCollateral,
    pub after: FuturesCollateral,
    pub marked_equity_before: Option<ExactMoney>,
    pub marked_equity_after: Option<ExactMoney>,
}

#[derive(Clone, Debug)]
struct MarketMatching {
    instrument: InstrumentId,
    max_age_ns: u64,
    partial: bool,
    evidence: Rc<dyn FuturesReplayEvidence>,
}

#[derive(Debug)]
struct FuturesEquitySampling {
    marks: BTreeMap<InstrumentId, Vec<FuturesMark>>,
    max_age_ns: u64,
    schedule: RefCell<FuturesSampleSchedule>,
}

#[derive(Debug, Default)]
struct FuturesSampleSchedule {
    start: Option<UnixNanos>,
    deadlines: Vec<UnixNanos>,
    next: usize,
    opened: bool,
}

impl FuturesEquitySampling {
    fn prepare(&self, start: UnixNanos, end: UnixNanos) -> anyhow::Result<()> {
        const DAY: u64 = 86_400_000_000_000;
        ensure!(!start.is_zero() && start < end, "futures sampling requires explicit nonempty run window");
        let mut deadlines = Vec::new();
        let mut next = (start.as_u64() - start.as_u64() % DAY).checked_add(DAY);
        while let Some(at) = next.filter(|at| *at < end.as_u64()) {
            ensure!(deadlines.len() < 9_999, "futures sampling budget exceeded");
            deadlines.push(UnixNanos::from(at));
            next = at.checked_add(DAY);
        }
        deadlines.push(end);
        *self.schedule.borrow_mut() = FuturesSampleSchedule {
            start: Some(start), deadlines, next: 0, opened: false,
        };
        Ok(())
    }

    fn marks_at(&self, projection: &FinancialProjection, at: UnixNanos) -> anyhow::Result<Vec<FuturesMark>> {
        let instruments: BTreeSet<_> = projection.positions().filter(|(_, position)| !position.quantity().is_zero())
            .map(|(_, position)| position.instrument()).collect();
        instruments.into_iter().map(|instrument| {
            let series = self.marks.get(&instrument).context("missing futures mark series")?;
            // Availability is monotonic by construction: only visible records
            // can be selected, even when observation and publication differ.
            let visible = series.partition_point(|mark| mark.available_at <= at);
            let mark = visible.checked_sub(1).and_then(|i| series.get(i))
                .context("no visible futures valuation mark")?;
            ensure!(at.as_u64() - mark.observed_at.as_u64() <= self.max_age_ns, "stale futures sampling mark");
            Ok(mark.clone())
        }).collect()
    }
}

/// A committed cash maintenance/initial breach at an explicit clearing
/// boundary. This is not a continuous mark-to-market risk signal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FuturesMarginCall {
    pub at: UnixNanos,
    pub financial_revision: u64,
    pub status: FuturesCashMarginStatus,
    pub collateral_before_cancel: FuturesCollateral,
    pub collateral_after_cancel: FuturesCollateral,
    pub canceled_orders: Vec<String>,
}

/// A point-in-time marked risk observation, independent of settled cash.
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesIntradayRiskRecord {
    pub at: UnixNanos,
    pub status: FuturesEquityMarginStatus,
    pub before_cancel: FuturesAccountSnapshot,
    pub after_cancel: FuturesAccountSnapshot,
    pub canceled_orders: Vec<String>,
}

/// Financial default state of the simulated account, not a legal bankruptcy finding.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FuturesDefaultStatus {
    #[default]
    SolventCash,
    NegativeCashWithExposure,
    FlatWithDebt,
}

/// Acknowledged negative-cash transition. The debt is retained, not written off.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FuturesDefaultRecord {
    pub at: UnixNanos,
    pub financial_revision: u64,
    pub status: FuturesDefaultStatus,
    pub cash: ExactMoney,
    pub open_positions: usize,
    pub canceled_orders: Vec<String>,
}

#[derive(Clone, Debug)]
struct ReplayState {
    projection: FinancialProjection,
    clearing: FuturesClearingSchedule,
    next_fill: usize,
    next_order_action: usize,
    reservations: FuturesOrderReservations,
    last_clearing: Option<FuturesClearingResult>,
    native_margin: Option<(Money, Money)>,
    depth: Option<BondReplayDepth>,
    last_market_match: Option<UnixNanos>,
    notifications: Vec<FuturesOrderNotification>,
    margin_calls: Vec<FuturesMarginCall>,
    liquidations: Vec<FuturesLiquidationRecord>,
    next_risk_mark: usize,
    risk_blocked: bool,
    intraday_risk_records: Vec<FuturesIntradayRiskRecord>,
    default_status: FuturesDefaultStatus,
    defaults: Vec<FuturesDefaultRecord>,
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
    order_actions: Vec<ScheduledFuturesOrderAction>,
    fill_orders: BTreeMap<String, String>,
    deadlines: Vec<UnixNanos>,
    matching: Option<MarketMatching>,
    equity_sampling: Option<FuturesEquitySampling>,
    risk_deadlines: Vec<UnixNanos>,
    cancel_on_margin_call: bool,
    liquidation: Option<Rc<dyn FuturesLiquidationEvidence>>,
    equity_liquidation: bool,
    allow_negative_cash: bool,
    runtime_contract: RefCell<Option<FuturesContract>>,
    runtime_cache: RefCell<Option<Rc<RefCell<Cache>>>>,
    runtime_open: Cell<bool>,
    published_notifications: Cell<usize>,
    publishing_notifications: Cell<bool>,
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
        let reservations = FuturesOrderReservations::new(scope.clone(), opening.currency)?;
        let projection = FinancialProjection::new(scope, CashAuthority::Calculated, vec![opening])?;
        let initial = ReplayState { projection, clearing, next_fill: 0, next_order_action: 0,
            reservations, last_clearing: None, native_margin: None, depth: None, last_market_match: None, notifications: Vec::new(), margin_calls: Vec::new(), liquidations: Vec::new(), next_risk_mark: 0, risk_blocked: false, intraday_risk_records: Vec::new(), default_status: FuturesDefaultStatus::SolventCash, defaults: Vec::new() };
        Ok(Self { venue, account, opening, book, fills, order_actions: Vec::new(), fill_orders: BTreeMap::new(), deadlines: deadlines.into_iter().collect(), matching: None, equity_sampling: None, risk_deadlines: Vec::new(), cancel_on_margin_call: false, liquidation: None, equity_liquidation: false, allow_negative_cash: false, runtime_contract: RefCell::new(None), runtime_cache: RefCell::new(None), runtime_open: Cell::new(false), published_notifications: Cell::new(0), publishing_notifications: Cell::new(false),
            state: RefCell::new(State { committed: initial.clone(), pending: None, failed: false }),
            initial })
    }

    /// Opt in to a preloaded reservation lifecycle. Every confirmed fill must
    /// be linked to one unique reserved order. Expiry precedes actions, actions
    /// precede fills, and clearing follows fills at a common timestamp.
    /// # Errors
    /// Rejects inconsistent order/fill links, clocks, and venue ownership.
    pub fn with_order_schedule(mut self, mut actions: Vec<ScheduledFuturesOrderAction>,
        fill_orders: BTreeMap<String, String>) -> anyhow::Result<Self> {
        ensure!(self.order_actions.is_empty() && self.fill_orders.is_empty()
            && !actions.is_empty() && actions.len() <= 10_000
            && self.state.borrow().committed.projection.revision() == 0
            && self.state.borrow().committed.next_order_action == 0,
            "invalid or repeated futures order schedule");
        ensure!(fill_orders.len() == self.fills.len()
            && self.fills.iter().all(|fill| fill_orders.contains_key(&fill.id)),
            "every futures fill must reference a reservation");
        let mut ids = HashSet::new();
        let mut deadlines: BTreeSet<_> = self.deadlines.iter().copied().collect();
        for action in &actions {
            ensure!(!action.at().is_zero(), "invalid futures order deadline");
            deadlines.insert(action.at());
            if let ScheduledFuturesOrderAction::Reserve(order) = action {
                ensure!(order.instrument.venue == self.venue && order.at < order.expires_at
                    && ids.insert(order.id.clone()), "invalid or duplicate scheduled futures order");
                deadlines.insert(order.expires_at);
            }
        }
        let mut linked = HashSet::new();
        ensure!(fill_orders.values().all(|id| ids.contains(id) && linked.insert(id)),
            "missing or multiply linked futures reservation");
        actions.sort_by_key(ScheduledFuturesOrderAction::at);
        self.order_actions = actions;
        self.fill_orders = fill_orders;
        self.deadlines = deadlines.into_iter().collect();
        Ok(self)
    }

    /// Enable single-instrument L3 matching for scheduled intents instead of
    /// replaying pre-confirmed fills. Register the corresponding contract with
    /// BacktestEngine::register_futures_market_replay before adding data.
    ///
    /// # Errors
    /// Rejects mixed confirmed fills and simulated executions.
    pub fn with_market_matching(mut self, instrument: InstrumentId, max_age_ns: u64,
        evidence: Rc<dyn FuturesReplayEvidence>) -> anyhow::Result<Self> {
        ensure!(instrument.venue == self.venue && self.matching.is_none()
            && self.fills.is_empty() && self.fill_orders.is_empty()
            && self.order_actions.iter().all(|action| match action {
                ScheduledFuturesOrderAction::Reserve(order) => order.instrument == instrument,
                ScheduledFuturesOrderAction::Cancel { .. } => true,
            }), "market matching requires isolated single-instrument intents without confirmed fills");
        self.matching = Some(MarketMatching { instrument, max_age_ns, partial: false, evidence });
        self.initial.depth = Some(BondReplayDepth::new(instrument));
        self.state.get_mut().committed = self.initial.clone();
        Ok(self)
    }

    /// Enable partial and multi-level taker fills for whole-contract lots.
    /// The default remains full execution on one level. Each slice requires
    /// distinct point-in-time fee/trade evidence.
    pub fn with_partial_market_matching(mut self) -> anyhow::Result<Self> {
        self.matching.as_mut().context("enable market matching first")?.partial = true;
        Ok(self)
    }

    pub(crate) fn validate_market_contract(&self, contract: &FuturesContract) -> anyhow::Result<()> {
        let config = self.matching.as_ref().context("futures market matching is disabled")?;
        ensure!(contract.id == config.instrument && contract.currency == self.opening.currency
            && contract.ts_event <= contract.ts_init && contract.activation_ns < contract.expiration_ns,
            "invalid native futures replay contract");
        ensure!(!config.partial || contract.lot_size.as_decimal() == Decimal::ONE,
            "partial futures matching currently requires one-contract lots");
        for action in &self.order_actions {
            if let ScheduledFuturesOrderAction::Reserve(order) = action {
                let terms = self.book.resolve(contract.id, order.at, order.at)?;
                ensure!(contract.ts_init <= order.at && contract.activation_ns <= order.at
                    && order.expires_at <= contract.expiration_ns
                    && terms.money.currency == contract.currency
                    && terms.money.price_increment == contract.price_increment.as_decimal()
                    && terms.money.quantity_increment == contract.size_increment.as_decimal()
                    && terms.money.lot_size == contract.lot_size.as_decimal(),
                    "native futures contract differs from dated order terms");
            }
        }
        Ok(())
    }

    pub(crate) fn attach_runtime_contract(&self, contract: FuturesContract) -> anyhow::Result<()> {
        self.validate_market_contract(&contract)?;
        ensure!(self.order_actions.is_empty() && self.fills.is_empty()
            && self.runtime_contract.borrow().is_none(), "runtime futures commands require exclusive unscheduled lane");
        *self.runtime_contract.borrow_mut() = Some(contract);
        Ok(())
    }

    pub(crate) fn attach_runtime_cache(&self, cache: Rc<RefCell<Cache>>) -> anyhow::Result<()> {
        let contract = self.runtime_contract.borrow();
        let contract = contract.as_ref().context("missing futures runtime contract")?;
        ensure!(self.runtime_cache.borrow().is_none() && !self.runtime_open.get()
            && cache.borrow().is_isolated_futures_account(&self.account, contract.id),
            "invalid futures order mirror registration");
        *self.runtime_cache.borrow_mut() = Some(cache);
        Ok(())
    }

    fn mirror_pending(&self, prior: &ReplayState, next: &ReplayState, apply: bool) -> anyhow::Result<()> {
        let cache = self.runtime_cache.borrow();
        let Some(cache) = cache.as_ref() else { return Ok(()); };
        let instrument = self.matching.as_ref().context("missing futures matching configuration")?.instrument;
        let events: Vec<_> = next.notifications.get(prior.notifications.len()..)
            .context("futures event cursor regressed")?.iter().map(|n| n.event.clone()).collect();
        if events.is_empty() { return Ok(()); }
        if apply {
            cache.try_borrow_mut().context("futures mirror cache is borrowed")?
                .apply_futures_order_observations(self.account, instrument, &events)
        } else {
            cache.try_borrow().context("futures mirror cache is borrowed")?
                .validate_futures_order_observations(self.account, instrument, &events)
        }
    }

    // Only the explicit runtime lane guarantees typed native identity keys.
    // Observations are staged together with the financial and depth state.
    fn observe(&self, state: &mut ReplayState, order: &FuturesOrderIntent,
        at: UnixNanos, transition: Transition<'_>) -> anyhow::Result<()> {
        if self.runtime_contract.borrow().is_none() { return Ok(()); }
        ensure!(state.notifications.len() < 100_000, "futures observation capacity exceeded");
        let sequence = u64::try_from(state.notifications.len())?.checked_add(1)
            .context("futures observation sequence overflow")?;
        let event = notification(state.projection.scope(), self.account, order,
            sequence, state.projection.revision(), at, transition)?;
        state.notifications.push(event);
        Ok(())
    }

    /// Return committed native order observations after a separate event cursor.
    /// No generic execution or position accounting is performed.
    pub fn order_notifications_since(&self, after: u64) -> anyhow::Result<Vec<FuturesOrderNotification>> {
        let state = self.state.borrow();
        let cursor = usize::try_from(after)?;
        ensure!(cursor <= state.committed.notifications.len(), "futures notification cursor ahead of state");
        Ok(state.committed.notifications[cursor..].to_vec())
    }

    pub(crate) const fn account_id(&self) -> AccountId { self.account }

    /// Publish only acknowledged, cache-mirrored observations, in sequence.
    /// Call outside exchange/risk borrows. Reentrant callbacks can append
    /// observations; the outer publisher drains them in order.
    pub(crate) fn publish_committed_notifications(&self) -> anyhow::Result<()> {
        if self.runtime_cache.borrow().is_none() || self.publishing_notifications.get() {
            return Ok(());
        }
        struct PublishingGuard<'a>(&'a Cell<bool>);
        impl Drop for PublishingGuard<'_> {
            fn drop(&mut self) { self.0.set(false); }
        }
        self.publishing_notifications.set(true);
        let _guard = PublishingGuard(&self.publishing_notifications);
        loop {
            let notification = {
                let state = self.state.borrow();
                ensure!(!state.failed, "failed futures observation owner");
                state.committed.notifications.get(self.published_notifications.get()).cloned()
            };
            let Some(notification) = notification else { break; };
            self.published_notifications.set(self.published_notifications.get() + 1);
            let event = &notification.event;
            let topic = nautilus_common::msgbus::switchboard::get_event_order_topic(event.strategy_id());
            nautilus_common::msgbus::publish_order_event(topic, event);
        }
        Ok(())
    }

    fn check_runtime_clock(&self, state: &ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        ensure!(self.runtime_open.get(), "runtime futures lane is not open");
        ensure!(self.next_boundary(state).is_none_or(|due| at < due),
            "process due futures clearing or expiry before runtime command");
        ensure!(state.last_market_match.is_none_or(|last| last < at),
            "runtime command cannot change a finalized market timestamp");
        Ok(())
    }

    fn stage_wallet(&self, state: &mut State, mut next: ReplayState, at: UnixNanos)
        -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        let currency = self.opening.currency;
        let before = state.committed.projection.balance(currency).context("missing projected futures wallet")?;
        let after = next.projection.balance(currency).context("missing staged futures wallet")?;
        ensure!(after >= 0 || self.allow_negative_cash, "negative futures cash requires a default handling policy");
        self.assess_default(&mut next, at)?;
        let (initial, maintenance) = self.requirements(&next, at)?;
        let update = IsolatedFuturesWalletUpdate {
            account: self.account,
            before_total: native_money(ExactMoney { currency, amount_nanos: before })?,
            before_margin: state.committed.native_margin,
            allow_negative_cash: self.allow_negative_cash,
            total: native_money(ExactMoney { currency, amount_nanos: after })?,
            initial, maintenance,
        };
        next.native_margin = if initial.is_zero() && maintenance.is_zero() {
            None
        } else { Some((initial, maintenance)) };
        self.mirror_pending(&state.committed, &next, false)?;
        state.pending = Some(next);
        Ok(update)
    }

    pub(crate) fn stage_runtime_submit(&self, risk: &mut RiskEngine, lane: &FuturesCommandLane,
        command: &SubmitOrder, formula: VariationFormula, fee_bound: ExactMoney, at: UnixNanos)
        -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        let mut state = self.state.try_borrow_mut().context("futures state is borrowed")?;
        ensure!(!state.failed && state.pending.is_none(), "futures acknowledgement unresolved");
        self.check_runtime_clock(&state.committed, at)?;
        ensure!(!state.committed.risk_blocked && state.committed.default_status == FuturesDefaultStatus::SolventCash,
            "futures equity deficit or default blocks admission");
        let contract = self.runtime_contract.borrow();
        let contract = contract.as_ref().context("runtime futures lane not registered")?;
        if let Some(cache) = self.runtime_cache.borrow().as_ref() {
            let cache = cache.borrow();
            let cached = cache.order_owned(&command.client_order_id).context("missing futures native order mirror")?;
            ensure!(cached.init_event() == &command.order_init
                && cached.status() == nautilus_model::enums::OrderStatus::Initialized
                && cache.position_id(&command.client_order_id).copied() == command.position_id,
                "futures native order mirror differs from submit command");
        }
        let order = lane.submit_intent(command, &self.book, formula, fee_bound, at)?;
        let terms = self.book.resolve(contract.id, at, at)?;
        ensure!(order.instrument == contract.id && contract.ts_init <= at
            && contract.activation_ns <= at && order.expires_at <= contract.expiration_ns
            && terms.money.currency == contract.currency
            && terms.money.price_increment == contract.price_increment.as_decimal()
            && terms.money.quantity_increment == contract.size_increment.as_decimal()
            && terms.money.lot_size == contract.lot_size.as_decimal(),
            "runtime order differs from native futures contract");
        let mut next = state.committed.clone();
        risk.admit_futures_reservation(self.account, &next.projection, &self.book,
            &mut next.reservations, order.clone())?;
        self.observe(&mut next, &order, at, Transition::Accepted)?;
        self.stage_wallet(&mut state, next, at)
    }

    pub(crate) fn stage_runtime_cancel(&self, lane: &FuturesCommandLane, command: &CancelOrder,
        at: UnixNanos) -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        let mut state = self.state.try_borrow_mut().context("futures state is borrowed")?;
        ensure!(!state.failed && state.pending.is_none(), "futures acknowledgement unresolved");
        self.check_runtime_clock(&state.committed, at)?;
        let contract = self.runtime_contract.borrow();
        let contract = contract.as_ref().context("runtime futures lane not registered")?;
        ensure!(command.instrument_id == contract.id, "foreign futures cancellation");
        let id = lane.cancel_key(command, at)?;
        if let Some(venue_order) = command.venue_order_id {
            let cache = self.runtime_cache.borrow();
            let cache = cache.as_ref().context("venue order ID requires native futures mirror")?.borrow();
            let order = cache.order_owned(&command.client_order_id).context("missing futures order mirror")?;
            ensure!(order.venue_order_id() == Some(venue_order), "futures cancellation venue ID mismatch");
        }
        let mut next = state.committed.clone();
        let order = next.reservations.order(&id).context("unknown futures reservation")?.clone();
        next.reservations.cancel(&id, at)?;
        self.observe(&mut next, &order, at, Transition::Canceled)?;
        self.stage_wallet(&mut state, next, at)
    }

    pub(crate) fn apply_market_delta(&self, delta: &OrderBookDelta, now: UnixNanos) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        ensure!(!state.failed && state.pending.is_none(), "futures acknowledgement unresolved");
        let depth = state.committed.depth.as_mut().context("missing futures market replay")?;
        depth.apply_delta(delta, now)
    }

    pub(crate) fn apply_market_deltas(&self, deltas: &OrderBookDeltas, now: UnixNanos) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        ensure!(!state.failed && state.pending.is_none(), "futures acknowledgement unresolved");
        let depth = state.committed.depth.as_mut().context("missing futures market replay")?;
        let mut staged = depth.clone();
        for delta in &deltas.deltas { staged.apply_delta(delta, now)?; }
        *depth = staged;
        Ok(())
    }

    /// Snapshot of the executable simulated book, not the authoritative feed.
    #[must_use]
    pub fn executable_book(&self) -> Option<nautilus_model::orderbook::OrderBook> {
        self.state.borrow().committed.depth.as_ref().map(|depth| depth.book().clone())
    }

    fn market_due(&self, state: &ReplayState, at: UnixNanos) -> bool {
        state.depth.as_ref().is_some_and(|depth| depth.last_available() == Some(at))
            && state.last_market_match != Some(at)
    }

    fn match_market(&self, state: &mut ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        if !self.market_due(state, at) { return Ok(()); }
        if self.liquidate_market(state, at)? {
            state.last_market_match = Some(at);
            return Ok(());
        }
        if state.risk_blocked || state.default_status != FuturesDefaultStatus::SolventCash {
            state.last_market_match = Some(at);
            return Ok(());
        }
        let config = self.matching.as_ref().context("missing futures matching config")?;
        let mut orders: Vec<_> = state.reservations.orders().cloned().collect();
        // Sides consume disjoint books. More aggressive price then admission
        // time and stable identity within each side; no passive queue fills.
        orders.sort_by(|a, b| {
            let buy = a.side == Side::Buy;
            (b.side == Side::Buy).cmp(&buy)
                .then_with(|| if buy { b.limit.cmp(&a.limit) } else { a.limit.cmp(&b.limit) })
                .then_with(|| a.at.cmp(&b.at)).then_with(|| a.id.cmp(&b.id))
        });
        let mut slices = 0_usize;
        for original in orders {
            while let Some(order) = state.reservations.order(&original.id).cloned() {
            ensure!(order.instrument == config.instrument, "foreign futures reservation");
            let depth = state.depth.as_mut().context("missing futures executable depth")?;
            let preview = if config.partial {
                preview_reserved_futures_slice(depth.book(), &order, at, config.max_age_ns)?
            } else {
                preview_reserved_futures_limit(depth.book(), &order, at, config.max_age_ns)?
            };
            let Some(preview) = preview else { break; };
            let Some(evidence) = config.evidence.execution(&order, &preview, at)? else { break; };
            ensure!(slices < 4096, "futures matching slice budget exceeded");
            slices += 1;
            ensure!(!evidence.available_at.is_zero() && evidence.available_at <= at
                && !evidence.trade_id.is_empty() && evidence.trade_id.len() <= 480,
                "invalid or future futures execution evidence");
            let sequence = state.projection.last_sequence().unwrap_or(0).checked_add(1)
                .context("futures match sequence overflow")?;
            let event = FinancialEvent {
                scope: state.projection.scope().clone(), event_id: format!("futures-match:{}", evidence.trade_id),
                source_sha256: evidence.source_sha256, effective_at: at, available_at: at,
                sequence, expected_revision: state.projection.revision(),
                action: FinancialAction::Fill {
                    position_id: order.position_id.clone(), instrument: order.instrument,
                    terms_id: order.terms_id.clone(), treatment: PositionTreatment::Futures(order.formula),
                    trade_id: evidence.trade_id.clone(), delta: if order.side == Side::Buy { preview.quantity.as_decimal() } else { -preview.quantity.as_decimal() },
                    price: preview.price.as_decimal(), accrued_per_bond: None, commission: evidence.commission,
                },
            };
            let matched = if config.partial {
                depth.execute_futures_slice(&mut state.reservations, &mut state.projection,
                    &self.book, &order.id, event, at, config.max_age_ns)?
            } else {
                depth.execute_futures(&mut state.reservations, &mut state.projection,
                    &self.book, &order.id, event, at, config.max_age_ns)?
            };
            ensure!(matched.is_some(), "futures executable depth changed during staged match");
            self.observe(state, &order, at, Transition::Filled {
                trade: &evidence.trade_id, price: preview.price, quantity: preview.quantity,
                commission: evidence.commission,
            })?;
            if !config.partial { break; }
            }
        }
        state.last_market_match = Some(at);
        Ok(())
    }

    /// Enable native economic equity sampling using independently sourced marks.
    /// Opening and final samples are mandatory; UTC day boundaries are sampled
    /// between them, including when there are no market events at the boundary.
    pub fn with_equity_sampling(mut self, marks: Vec<FuturesMark>, max_age_ns: u64) -> anyhow::Result<Self> {
        ensure!(self.equity_sampling.is_none() && marks.len() <= 1_000_000,
            "invalid futures sampling configuration");
        let mut index: BTreeMap<InstrumentId, Vec<FuturesMark>> = BTreeMap::new();
        for mark in marks {
            ensure!(mark.instrument.venue == self.venue && !mark.observed_at.is_zero()
                && mark.observed_at <= mark.available_at
                && mark.source_sha256.len() == 64 && mark.source_sha256.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                "invalid futures sampling mark");
            let terms = self.book.resolve(mark.instrument, mark.observed_at, mark.available_at)?;
            ensure!(terms.id == mark.terms_id && terms.money.currency == self.opening.currency
                && matches!(terms.money.quotation, QuoteConvention::Points { .. }),
                "futures sampling mark terms mismatch");
            index.entry(mark.instrument).or_default().push(mark);
        }
        for series in index.values_mut() {
            series.sort_unstable_by_key(|mark| mark.observed_at);
            ensure!(series.windows(2).all(|pair| pair[0].observed_at < pair[1].observed_at
                && pair[0].available_at <= pair[1].available_at), "ambiguous futures mark series");
        }
        self.equity_sampling = Some(FuturesEquitySampling {
            marks: index, max_age_ns, schedule: RefCell::new(FuturesSampleSchedule::default()),
        });
        Ok(self)
    }

    /// Reconcile the current committed projection with the native margin wallet.
    pub fn record_portfolio_snapshot(&self, portfolio: &Portfolio, marks: &[FuturesMark], max_age_ns: u64)
        -> anyhow::Result<FuturesAccountSnapshot> {
        let (projection, reservations) = {
            let state = self.state.borrow();
            ensure!(!state.failed && state.pending.is_none(), "futures acknowledgement unresolved");
            (state.committed.projection.clone(), state.committed.reservations.clone())
        };
        portfolio.record_futures_snapshot(self.account, &projection, &reservations, &self.book, marks, max_age_ns)
    }

    /// Evaluate marked economic equity at each independently published mark,
    /// not only on clearing. A deficit cancels resting orders and blocks new
    /// admissions until a later visible mark confirms recovery.
    /// This does not authorize equity-based forced fills; the cash-liquidation
    /// policy remains a separate explicitly enabled mechanism.
    pub fn with_intraday_risk(mut self) -> anyhow::Result<Self> {
        ensure!(self.risk_deadlines.is_empty(), "intraday risk already configured");
        let sampling = self.equity_sampling.as_ref().context("intraday risk requires sourced valuation marks")?;
        let deadlines: BTreeSet<_> = sampling.marks.values().flat_map(|series|
            series.iter().map(|mark| mark.available_at)).collect();
        ensure!(!deadlines.is_empty() && deadlines.len() <= 100_000,
            "invalid intraday risk mark inventory");
        self.risk_deadlines = deadlines.into_iter().collect();
        Ok(self)
    }

    /// Committed observations, including recovery and funded marks.
    pub fn intraday_risk_records(&self) -> Vec<FuturesIntradayRiskRecord> {
        self.state.borrow().committed.intraday_risk_records.clone()
    }

    #[must_use]
    pub fn intraday_risk_blocked(&self) -> bool {
        self.state.borrow().committed.risk_blocked
    }

    fn assess_intraday_risk(&self, state: &mut ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        let sampling = self.equity_sampling.as_ref().context("missing intraday risk mark source")?;
        let marks = sampling.marks_at(&state.projection, at)?;
        let before = value_account(&state.projection, &state.reservations, &self.book,
            self.account, self.opening.currency, &marks, at, sampling.max_age_ns)?;
        let status = before.equity_margin_status();
        let mut canceled_orders = Vec::new();
        if status != FuturesEquityMarginStatus::Funded {
            let orders: Vec<_> = state.reservations.orders().cloned().collect();
            for order in orders {
                state.reservations.cancel(&order.id, at)?;
                self.observe(state, &order, at, Transition::Canceled)?;
                canceled_orders.push(order.id);
            }
        }
        let after = value_account(&state.projection, &state.reservations, &self.book,
            self.account, self.opening.currency, &marks, at, sampling.max_age_ns)?;
        state.risk_blocked = after.equity_margin_status() != FuturesEquityMarginStatus::Funded;
        ensure!(state.intraday_risk_records.len() < 200_000, "intraday risk history budget exceeded");
        state.intraday_risk_records.push(FuturesIntradayRiskRecord {
            at, status, before_cancel: before, after_cancel: after, canceled_orders,
        });
        Ok(())
    }

    /// Opt in to canceling all active reservations on a clearing cash
    /// shortfall. No deposit, credit or synthetic liquidation is inferred.
    pub fn with_margin_call_cancellation(mut self) -> Self {
        self.cancel_on_margin_call = true;
        self
    }

    /// Enable explicit cash-based forced reductions on fresh executable L3
    /// observations after a clearing maintenance breach. Open order reserves
    /// are canceled first. No additional broker credit is assumed.
    pub fn with_cash_liquidation(mut self, evidence: Rc<dyn FuturesLiquidationEvidence>) -> anyhow::Result<Self> {
        ensure!(self.matching.is_some() && self.liquidation.is_none(),
            "cash liquidation requires a dedicated L3 market replay");
        self.cancel_on_margin_call = true;
        self.liquidation = Some(evidence);
        Ok(self)
    }

    /// Enable marked-equity forced reductions as well as cash liquidation.
    /// Requires risk marks and a configured L3 fee/identity policy. Equity
    /// forced fills require a contemporaneous mark and visible L3 liquidity
    /// at the same timestamp; an old risk mark never authorizes a forced fill.
    pub fn with_equity_liquidation(mut self) -> anyhow::Result<Self> {
        ensure!(self.liquidation.is_some() && !self.risk_deadlines.is_empty(),
            "equity liquidation requires cash liquidation policy and intraday marks");
        self.equity_liquidation = true;
        Ok(self)
    }

    fn current_liquidation_marks(&self, state: &ReplayState, at: UnixNanos)
        -> anyhow::Result<Option<Vec<FuturesRiskMark>>> {
        if !self.equity_liquidation { return Ok(None); }
        let sampling = self.equity_sampling.as_ref().context("missing equity liquidation mark source")?;
        let instruments: BTreeSet<_> = state.projection.positions()
            .filter(|(_, position)| !position.quantity().is_zero())
            .map(|(_, position)| position.instrument()).collect();
        if instruments.is_empty() { return Ok(None); }
        let mut marks = Vec::new();
        for instrument in instruments {
            let Some(series) = sampling.marks.get(&instrument) else { return Ok(None); };
            let visible = series.partition_point(|mark| mark.available_at <= at);
            let Some(mark) = visible.checked_sub(1).and_then(|i| series.get(i)) else { return Ok(None); };
            if mark.observed_at != at || mark.available_at != at { return Ok(None); }
            marks.push(FuturesRiskMark { instrument, terms_id: mark.terms_id.clone(),
                source_sha256: mark.source_sha256.clone(), observed_at: at, available_at: at,
                price: mark.price, formula: mark.formula });
        }
        Ok(Some(marks))
    }

    /// Acknowledged liquidation executions in deterministic matching order.
    pub fn liquidations(&self) -> Vec<FuturesLiquidationRecord> {
        self.state.borrow().committed.liquidations.clone()
    }

    fn liquidate_market(&self, state: &mut ReplayState, at: UnixNanos) -> anyhow::Result<bool> {
        let Some(policy) = &self.liquidation else { return Ok(false); };
        let config = self.matching.as_ref().context("missing liquidation market replay")?;
        let initial = state.reservations.collateral(&state.projection, &self.book, at)?;
        let breached = |collateral: FuturesCollateral| matches!(collateral.cash_status(),
            FuturesCashMarginStatus::MaintenanceDeficit | FuturesCashMarginStatus::NegativeCash);
        let marks = self.current_liquidation_marks(state, at)?;
        let marked = |state: &ReplayState| -> anyhow::Result<Option<ExactMoney>> {
            marks.as_ref().map(|marks| state.reservations.marked_equity(&state.projection,
                &self.book, marks, at)).transpose()
        };
        let initial_equity = marked(state)?;
        if !breached(initial) && !initial_equity.is_some_and(|equity|
            equity.amount_nanos < initial.position_maintenance.amount_nanos) { return Ok(false); }
        // Never allow ordinary orders to consume scarce depth ahead of a
        // cash liquidation. The same staged state owns every cancellation.
        let orders: Vec<_> = state.reservations.orders().cloned().collect();
        for order in orders {
            state.reservations.cancel(&order.id, at)?;
            self.observe(state, &order, at, Transition::Canceled)?;
        }
        let mut positions: Vec<_> = state.projection.positions()
            .filter(|(_, position)| !position.quantity().is_zero())
            .map(|(id, _)| id.to_owned()).collect();
        positions.sort_unstable();
        let mut slices = 0_usize;
        for id in positions {
            loop {
                let before = state.reservations.collateral(&state.projection, &self.book, at)?;
                let marked_equity_before = marked(state)?;
                let equity_breach = marked_equity_before.is_some_and(|equity|
                    equity.amount_nanos < before.position_maintenance.amount_nanos);
                if !breached(before) && !equity_breach { return Ok(true); }
                let position = state.projection.position(&id).context("missing liquidation position")?;
                if position.quantity().is_zero() { break; }
                ensure!(position.instrument() == config.instrument, "foreign liquidation position");
                let PositionTreatment::Futures(formula) = position.treatment()
                    else { anyhow::bail!("non-futures liquidation position"); };
                let depth = state.depth.as_mut().context("missing liquidation depth")?;
                let Some(preview) = preview_futures_liquidation(depth.book(), &state.projection,
                    &self.book, &id, at, config.max_age_ns)? else { break; };
                let Some(evidence) = policy.execution(&id, &preview, at)? else { break; };
                ensure!(slices < 4096 && state.liquidations.len() < 100_000,
                    "futures liquidation slice or history budget exceeded");
                slices += 1;
                ensure!(!evidence.available_at.is_zero() && evidence.available_at <= at
                    && !evidence.trade_id.is_empty() && evidence.trade_id.len() <= 480,
                    "invalid or future liquidation evidence");
                let terms = self.book.resolve(config.instrument, at, at)?;
                let quantity = preview.quantity.as_decimal();
                let sequence = state.projection.last_sequence().unwrap_or(0).checked_add(1)
                    .context("liquidation sequence overflow")?;
                let event = FinancialEvent {
                    scope: state.projection.scope().clone(), event_id: format!("futures-liquidation:{}", evidence.trade_id),
                    source_sha256: evidence.source_sha256, effective_at: at, available_at: at,
                    sequence, expected_revision: state.projection.revision(),
                    action: FinancialAction::Fill {
                        position_id: id.clone(), instrument: config.instrument,
                        terms_id: terms.id.clone(), treatment: PositionTreatment::Futures(formula),
                        trade_id: evidence.trade_id.clone(), delta: if preview.side == nautilus_model::enums::OrderSide::Buy {
                            quantity
                        } else { -quantity },
                        price: preview.price.as_decimal(), accrued_per_bond: None, commission: evidence.commission,
                    },
                };
                let result = if equity_breach {
                    depth.liquidate_futures_equity(&mut state.reservations, &mut state.projection,
                        &self.book, event, at, config.max_age_ns,
                        marks.as_deref().context("missing current liquidation marks")?)?
                } else {
                    depth.liquidate_futures(&mut state.reservations, &mut state.projection,
                        &self.book, event, at, config.max_age_ns)?
                };
                ensure!(result.is_some(), "liquidation depth changed");
                let after = state.reservations.collateral(&state.projection, &self.book, at)?;
                let marked_equity_after = marked(state)?;
                state.liquidations.push(FuturesLiquidationRecord {
                    at, financial_revision: state.projection.revision(), position_id: id.clone(),
                    trade_id: evidence.trade_id, preview, commission: evidence.commission, before, after,
                    marked_equity_before, marked_equity_after,
                });
            }
        }
        Ok(true)
    }

    /// Committed clearing margin calls; reset clears the history.
    pub fn margin_calls(&self) -> Vec<FuturesMarginCall> {
        self.state.borrow().committed.margin_calls.clone()
    }

    fn assess_clearing_margin(&self, state: &mut ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        let before = state.reservations.collateral(&state.projection, &self.book, at)?;
        let status = before.cash_status();
        if status == FuturesCashMarginStatus::Funded { return Ok(()); }
        let mut canceled_orders = Vec::new();
        if self.cancel_on_margin_call {
            let orders: Vec<_> = state.reservations.orders().cloned().collect();
            for order in orders {
                state.reservations.cancel(&order.id, at)?;
                self.observe(state, &order, at, Transition::Canceled)?;
                canceled_orders.push(order.id);
            }
        }
        let after = state.reservations.collateral(&state.projection, &self.book, at)?;
        ensure!(state.margin_calls.len() < 10_000, "futures margin call history capacity exceeded");
        state.margin_calls.push(FuturesMarginCall {
            at, financial_revision: state.projection.revision(), status,
            collateral_before_cancel: before, collateral_after_cancel: after, canceled_orders,
        });
        Ok(())
    }

    /// Preserve negative settled cash in the native margin wallet. Cancel
    /// active orders and deny new exposure; remaining positions may be closed
    /// by the explicitly configured forced execution policy or future clearing.
    /// No deposit, debt forgiveness or fabricated close is performed.
    pub fn with_negative_cash_accounting(mut self) -> Self {
        self.allow_negative_cash = true;
        self
    }

    #[must_use]
    pub fn default_status(&self) -> FuturesDefaultStatus {
        self.state.borrow().committed.default_status
    }

    pub fn default_records(&self) -> Vec<FuturesDefaultRecord> {
        self.state.borrow().committed.defaults.clone()
    }

    fn assess_default(&self, state: &mut ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        if !self.allow_negative_cash { return Ok(()); }
        let currency = self.opening.currency;
        let cash = state.projection.balance(currency).context("missing default cash")?;
        let open_positions = state.projection.positions().filter(|(_, position)| !position.quantity().is_zero()).count();
        let status = if cash >= 0 {
            FuturesDefaultStatus::SolventCash
        } else if open_positions == 0 {
            FuturesDefaultStatus::FlatWithDebt
        } else {
            FuturesDefaultStatus::NegativeCashWithExposure
        };
        let mut canceled_orders = Vec::new();
        if cash < 0 {
            let orders: Vec<_> = state.reservations.orders().cloned().collect();
            for order in orders {
                state.reservations.cancel(&order.id, at)?;
                self.observe(state, &order, at, Transition::Canceled)?;
                canceled_orders.push(order.id);
            }
        }
        if status != state.default_status || !canceled_orders.is_empty() {
            ensure!(state.defaults.len() < 10_000, "futures default history budget exceeded");
            state.defaults.push(FuturesDefaultRecord {
                at, financial_revision: state.projection.revision(), status,
                cash: ExactMoney { currency, amount_nanos: cash }, open_positions, canceled_orders,
            });
            state.default_status = status;
        }
        Ok(())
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
    fn requirements(&self, state: &ReplayState, at: UnixNanos)
        -> anyhow::Result<(Money, Money)> {
        let collateral = state.reservations.collateral(&state.projection, &self.book, at)?;
        // Native account locks max(initial, maintenance); adding the reserve
        // to both alternatives preserves exactly the conservative gross lock.
        Ok((native_money(collateral.position_initial.checked_add(collateral.order_reserve)?)?,
            native_money(collateral.position_maintenance.checked_add(collateral.order_reserve)?)?))
    }

    fn next_boundary(&self, state: &ReplayState) -> Option<UnixNanos> {
        self.fills.get(state.next_fill).map(|fill| fill.at).into_iter()
            .chain(state.clearing.next_deadline())
            .chain(self.order_actions.get(state.next_order_action).map(ScheduledFuturesOrderAction::at))
            .chain(state.reservations.next_expiry())
            .chain(self.risk_deadlines.get(state.next_risk_mark).copied()).min()
    }

    fn stage(&self, state: &ReplayState, at: UnixNanos) -> anyhow::Result<ReplayState> {
        let mut next = state.clone();
        if !self.order_actions.is_empty() || self.matching.is_some() {
            let expired: Vec<_> = next.reservations.orders()
                .filter(|order| order.expires_at <= at).cloned().collect();
            next.reservations.expire(at)?;
            for order in expired {
                self.observe(&mut next, &order, at, Transition::Expired)?;
            }
            while let Some(action) = self.order_actions.get(next.next_order_action).filter(|action| action.at() == at) {
                match action {
                    ScheduledFuturesOrderAction::Reserve(order) => {
                        ensure!(!next.risk_blocked && next.default_status == FuturesDefaultStatus::SolventCash,
                            "futures equity deficit or default blocks scheduled admission");
                        next.reservations.reserve(&next.projection, &self.book, order.clone(), at)?;
                    }
                    ScheduledFuturesOrderAction::Cancel { id, .. } => next.reservations.cancel(id, at)?,
                }
                next.next_order_action += 1;
            }
        }
        while let Some(fill) = self.fills.get(next.next_fill).filter(|fill| fill.at == at) {
            ensure!(next.default_status == FuturesDefaultStatus::SolventCash,
                "defaulted futures wallet cannot accept scheduled fills; use explicit liquidation");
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
            if self.order_actions.is_empty() {
                next.projection.apply(&self.book, event)?;
            } else {
                let order_id = self.fill_orders.get(&fill.id).context("missing futures reservation link")?;
                next.reservations.execute(&mut next.projection, &self.book, order_id, event, at)?;
            }
            next.next_fill += 1;
            self.assess_default(&mut next, at)?;
        }
        if next.clearing.next_deadline() == Some(at) {
            next.last_clearing = Some(next.clearing.advance(&mut next.projection, &self.book, at)?);
            self.assess_clearing_margin(&mut next, at)?;
        }
        self.assess_default(&mut next, at)?;
        let risk_due = self.risk_deadlines.get(next.next_risk_mark).copied() == Some(at);
        if risk_due {
            self.assess_intraday_risk(&mut next, at)?;
            next.next_risk_mark += 1;
        }
        let revision = next.projection.revision();
        self.match_market(&mut next, at)?;
        self.assess_default(&mut next, at)?;
        if risk_due && revision != next.projection.revision() {
            self.assess_intraday_risk(&mut next, at)?;
        }
        Ok(next)
    }
}

impl SimulationModule for DatedFuturesClearingModule {
    fn scheduled_deadlines(&self) -> Vec<UnixNanos> {
        let mut deadlines = self.deadlines.clone();
        deadlines.extend_from_slice(&self.risk_deadlines);
        if let Some(sampling) = &self.equity_sampling {
            deadlines.extend_from_slice(&sampling.schedule.borrow().deadlines);
        }
        deadlines.sort_unstable();
        deadlines.dedup();
        deadlines
    }

    fn prepare_portfolio(&self, portfolio: &Portfolio, start: UnixNanos, end: UnixNanos,
        streaming: bool) -> anyhow::Result<()> {
        let Some(sampling) = &self.equity_sampling else { return Ok(()); };
        ensure!(!streaming && self.state.borrow().committed.projection.revision() == 0,
            "futures sampling requires fresh non-streaming run");
        ensure!(self.risk_deadlines.iter().all(|at| start < *at && *at <= end),
            "intraday risk marks must fall within the explicit run window after opening");
        sampling.prepare(start, end)?;
        portfolio.register_futures_snapshot_account(self.account)
    }

    fn open_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        if let Some(sampling) = &self.equity_sampling {
            {
                let schedule = sampling.schedule.borrow();
                ensure!(schedule.start == Some(at) && !schedule.opened, "invalid futures opening sample");
            }
            ensure!(portfolio.clock().borrow().timestamp_ns() == at, "futures portfolio clock mismatch");
            self.record_portfolio_snapshot(portfolio, &[], sampling.max_age_ns)?;
            sampling.schedule.borrow_mut().opened = true;
        }
        self.runtime_open.set(self.runtime_contract.borrow().is_some());
        Ok(())
    }

    fn sample_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        let Some(sampling) = &self.equity_sampling else { return Ok(()); };
        {
            let schedule = sampling.schedule.borrow();
            ensure!(schedule.opened, "missing opening futures valuation");
            let Some(due) = schedule.deadlines.get(schedule.next).copied() else { return Ok(()); };
            ensure!(at <= due, "missed futures valuation deadline");
            if at < due { return Ok(()); }
        }
        ensure!(portfolio.clock().borrow().timestamp_ns() == at, "futures portfolio clock mismatch");
        let marks = sampling.marks_at(&self.state.borrow().committed.projection, at)?;
        self.record_portfolio_snapshot(portfolio, &marks, sampling.max_age_ns)?;
        sampling.schedule.borrow_mut().next += 1;
        Ok(())
    }

    fn next_dynamic_deadline(&self) -> Option<UnixNanos> {
        if self.runtime_contract.borrow().is_some() {
            self.state.borrow().committed.reservations.next_expiry()
        } else { None }
    }

    fn pre_process(&self, _: &Data) -> anyhow::Result<()> { Ok(()) }

    fn process(&self, at: UnixNanos, ctx: &ExchangeContext) -> anyhow::Result<SimulationModuleResult> {
        let mut state = self.state.borrow_mut();
        ensure!(!state.failed && state.pending.is_none(), "futures acknowledgement unresolved");
        ensure!(ctx.venue == self.venue && ctx.instruments.is_empty() && ctx.matching_engines.is_empty()
            && if self.runtime_cache.borrow().is_some() {
                self.matching.as_ref().is_some_and(|config|
                    ctx.cache.is_isolated_futures_account(&self.account, config.instrument))
            } else {
                ctx.cache.orders(None, None, None, Some(&self.account), None).is_empty()
                    && ctx.cache.positions(None, None, None, Some(&self.account), None).is_empty()
            },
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
            && balance.total == expected && balance.locked == required.min(expected).max(Money::zero(currency))
            && balance.free.checked_add(balance.locked) == Some(expected),
            "native futures wallet drift");
        let due = self.next_boundary(&state.committed);
        ensure!(due.is_none_or(|due| at <= due), "missed futures replay deadline");
        if due != Some(at) && !self.market_due(&state.committed, at) {
            return Ok(SimulationModuleResult::NotReady);
        }
        let next = self.stage(&state.committed, at)?;
        Ok(SimulationModuleResult::IsolatedFuturesWallet(self.stage_wallet(&mut state, next, at)?))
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
        if let Err(error) = self.mirror_pending(&state.committed, &next, true) {
            state.failed = true;
            return Err(error.context("futures wallet applied but order mirror failed; reset required"));
        }
        state.committed = next;
        Ok(())
    }

    fn log_diagnostics(&self) -> anyhow::Result<()> {
        self.runtime_open.set(false);
        let state = self.state.borrow();
        ensure!(!state.failed && state.pending.is_none(), "unresolved futures acknowledgement");
        Ok(())
    }

    fn reset(&self) -> anyhow::Result<()> {
        self.runtime_open.set(false);
        self.published_notifications.set(0);
        self.publishing_notifications.set(false);
        if let Some(sampling) = &self.equity_sampling {
            *sampling.schedule.borrow_mut() = FuturesSampleSchedule::default();
        }
        *self.state.borrow_mut() = State { committed: self.initial.clone(), pending: None, failed: false };
        Ok(())
    }
}

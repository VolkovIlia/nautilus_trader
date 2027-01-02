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

//! Provides a generic `Portfolio` for all environments.

mod dividends;
mod mixed_snapshots;

use std::{
    cell::{OnceCell, RefCell},
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt::Debug,
    rc::Rc,
};

use ahash::{AHashMap, AHashSet};
use indexmap::{IndexMap, IndexSet};
use nautilus_analysis::{
    analyzer::{PortfolioAnalyzer, Statistic},
    snapshot::PortfolioStatistics,
};
use nautilus_common::{
    cache::{
        AccountLookupError, AccountRef, BondPositionSyncPhase, Cache, OrderRef, netting_position_id,
    },
    clock::Clock,
    enums::LogColor,
    messages::execution::bond::{BondCommandLane, BondStrategyEvidence},
    msgbus::{self, MessagingSwitchboard, TypedHandler, TypedIntoHandler},
    timer::{TimeEvent, TimeEventCallback},
};
use nautilus_core::{DurationNanos, UUID4, UnixNanos, WeakCell, correctness::CorrectnessResult};
use nautilus_model::{
    accounts::{Account, AccountAny, margin_model::FUTURES_MARGIN_PER_LOT},
    data::{Bar, InstrumentClose, MarkPriceUpdate, QuoteTick},
    enums::{
        CurrencyType, InstrumentClass, InstrumentCloseType, OmsType, OptionPremiumStyle, OrderSide,
        OrderType, PositionAdjustmentType, PositionSide, PriceType,
    },
    events::{
        AccountState, OrderEventAny, PortfolioSnapshot,
        account::state::{
            BALANCES_ACCRUED_INFO_KEY, BALANCES_ARE_CASH_INFO_KEY, BALANCES_ARE_EQUITY_INFO_KEY,
        },
        position::PositionEvent,
    },
    financial::{
        BondConsideration, CashAuthority, CashReason, ExactMoney, FinancialAction, FinancialEvent,
        FinancialProjection, FuturesOrderReservations, PositionTreatment, PostedOptionCash,
        PostedVariationMargin, PublishedBondQuote, QuantityUnit, ReportedBondIncome,
        ReportedBondValuation, ReportedDividendIncome, TermsBook,
    },
    identifiers::{AccountId, ClientOrderId, InstrumentId, PositionId, StrategyId, Venue},
    instruments::{Bond, Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    position::{Position, PositionReplayEvent},
    types::{
        AccountBalance, Currency, MarginBalance, Money, Price, Quantity,
        fixed::{FIXED_PRECISION, mantissa_exponent_to_fixed_i128, raw_scales_match},
        money::MoneyRaw,
    },
};
use rust_decimal::Decimal;

use self::mixed_snapshots::DatedMetric;
use crate::{
    bond::BondOrderRequirements, config::PortfolioConfig, manager::AccountsManager,
    mixed::MixedInstrumentValue,
};

// Sized for post-run backtest analysis (e.g. ~11 days at 1s cadence, or years
// at per-minute cadence), long-lived live deployments should consume snapshots
// via the message bus instead of relying on this buffer.
const SNAPSHOT_BUFFER_CAP: usize = 1_000_000;
const EQUITY_CURVE_TIMER_PREFIX: &str = "portfolio_equity_curve.";
const SNAPSHOT_TIMER_PREFIX: &str = "portfolio_snapshot.";

struct DatedPositions {
    open: BTreeMap<(StrategyId, InstrumentId, PositionId), Decimal>,
    totals: IndexMap<InstrumentId, Decimal>,
    cycles: BTreeMap<(InstrumentId, StrategyId, PositionId), Decimal>,
}

impl DatedPositions {
    fn from_projection(
        cache: &Cache,
        account: AccountId,
        projection: &FinancialProjection,
    ) -> anyhow::Result<Self> {
        let mut quantities = BTreeMap::new();
        let settled = projection
            .positions()
            .map(|(key, p)| (key, p.instrument(), p.quantity()));
        let pending = projection
            .pending_bond_fills()
            .map(|fill| (fill.position_id.as_str(), fill.quote.instrument, fill.delta));

        for (key, instrument, delta) in settled.chain(pending) {
            let units = quantities.entry((instrument, key)).or_insert(Decimal::ZERO);
            *units = units
                .checked_add(delta)
                .ok_or_else(|| anyhow::anyhow!("dated position overflow"))?;
        }
        let mut open = BTreeMap::new();

        for ((instrument, key), units) in quantities {
            if units.is_zero() {
                continue;
            }
            let side = if units > Decimal::ZERO {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };

            if let Some((strategy, position)) =
                cache.dated_position_owner(account, instrument, key, side)
            {
                anyhow::ensure!(
                    open.insert((strategy, instrument, position), units)
                        .is_none(),
                    "ambiguous native dated position"
                );
            }
        }
        let mut totals = IndexMap::new();
        let mut cycles = BTreeMap::new();
        let busy: AHashSet<_> = projection
            .reserved_bond_orders()
            .map(|(_, order)| order.position_id.as_str())
            .chain(
                projection
                    .pending_bond_fills()
                    .map(|fill| fill.position_id.as_str()),
            )
            .collect();

        for (id, position) in projection.positions() {
            if position.treatment() == PositionTreatment::Bond {
                let units = totals.entry(position.instrument()).or_insert(Decimal::ZERO);
                let free = projection.available_bond_title(id)?;
                *units = units
                    .checked_add(free)
                    .ok_or_else(|| anyhow::anyhow!("available bond quantity overflow"))?;

                if free > Decimal::ZERO
                    && !busy.contains(id)
                    && let Some((strategy, cycle)) = BondCommandLane::settled_position_owner(
                        cache,
                        account,
                        position.instrument(),
                        id,
                    )
                {
                    cycles.insert((position.instrument(), strategy, cycle), free);
                }
            }
        }
        Ok(Self {
            open,
            totals,
            cycles,
        })
    }
}

type BondLimitTerms<T> = fn(
    &T,
    InstrumentId,
    Price,
    Decimal,
    UnixNanos,
) -> anyhow::Result<(&TermsBook, PublishedBondQuote, ExactMoney)>;

type BondEvidence =
    Rc<dyn Fn(&Bond, OrderSide, Quantity, Price, UnixNanos) -> Option<BondOrderRequirements>>;

// Retain the exchange timestamp even for fallback prices. A contract can
// be registered or revised after the portfolio first observed this symbol.
#[derive(Clone, Copy, Debug)]
struct ValuationPrice {
    value: Price,
    event: UnixNanos,
    received: UnixNanos,
    bar_close: bool,
}

impl ValuationPrice {
    fn point(value: Price, event: UnixNanos, received: UnixNanos) -> Self {
        Self {
            value,
            event,
            received,
            bar_close: false,
        }
    }

    fn visible(self, instrument: Option<&InstrumentAny>) -> bool {
        instrument.is_none_or(|item| {
            if self.bar_close {
                item.accepts_bar_close_time(self.event, self.received)
            } else {
                item.accepts_price_time(self.event, self.received)
            }
        })
    }
}

// Unpriced instruments under each venue, per queried account
type MissingPrices = AHashMap<Venue, AHashMap<Option<AccountId>, AHashSet<InstrumentId>>>;

struct PortfolioState {
    // Configured routes survive a portfolio reset. Only the execution and
    // risk components retain the evidence source for the route's lifetime.
    bond_evidence: AHashMap<(AccountId, InstrumentId, StrategyId), BondEvidence>,
    accounts: AccountsManager,
    analyzer: PortfolioAnalyzer,
    unrealized_pnls: IndexMap<InstrumentId, Money>,
    recorded_closes: IndexMap<ClosedPositionCycle, RecordedClose>,
    processed_fill_voids: AHashMap<PositionId, UUID4>,
    invalidated_trade_snapshots: AHashSet<PositionId>,
    snapshot_sum_per_position: AHashMap<PositionId, Money>,
    snapshot_receipts: AHashMap<PositionId, Option<UnixNanos>>,
    snapshot_last_per_position: AHashMap<PositionId, LastSnapshotFrame>,
    snapshot_currency_mismatches: AHashSet<PositionId>,
    snapshot_aggregation_overflows: AHashSet<PositionId>,
    snapshot_processed_counts: AHashMap<PositionId, usize>,
    snapshot_processed_revisions: AHashMap<PositionId, u64>,
    snapshot_account_ids: AHashMap<PositionId, AccountId>,
    net_positions: IndexMap<InstrumentId, Decimal>,
    mixed_net_positions: IndexMap<AccountId, IndexMap<InstrumentId, Decimal>>,
    mixed_position_revisions: AHashMap<AccountId, (String, u64)>,
    dated_positions: AHashMap<AccountId, DatedPositions>,
    pending_calcs: AHashSet<InstrumentId>,
    bar_close_prices: AHashMap<InstrumentId, ValuationPrice>,
    last_prices: AHashMap<(InstrumentId, PositionSide), ValuationPrice>,
    last_xrates: AHashMap<(Venue, Currency, Currency), (UnixNanos, Decimal)>,
    stale_prices: AHashSet<(InstrumentId, PositionSide)>,
    stale_xrates: AHashSet<(Venue, Currency, Currency)>,
    initialized: bool,
    last_account_state_log_ts: AHashMap<AccountId, UnixNanos>,
    last_published_account_states: AHashMap<AccountId, UUID4>,
    min_account_state_logging_interval_ns: DurationNanos,
    venues_missing_price: MissingPrices,
    // Holdings of other venues which `equity` could not price under a venue. It alone values them,
    // so other queries on that venue must not drop them
    venues_missing_price_elsewhere: MissingPrices,
    account_open_positions: AHashMap<AccountId, usize>,
    equity_curve_accounts: AHashSet<AccountId>,
    equity_curve_finalized: bool,
    portfolio_snapshots: AHashMap<AccountId, VecDeque<PortfolioSnapshot>>,
    unvalued_bond_accounts: AHashSet<AccountId>,
    bond_snapshot_accounts: AHashSet<AccountId>,
    mixed_snapshot_accounts: AHashSet<AccountId>,
    mixed_net_transfers: AHashMap<AccountId, i128>,
    calculated_transfers: BTreeMap<(AccountId, String), (UnixNanos, Money)>,
    dated_transfers: AHashMap<AccountId, Vec<(FinancialEvent, Money)>>,
    calculated_dividends: AHashMap<AccountId, dividends::DividendIncome>,
    dated_bond_values: AHashMap<AccountId, (Currency, crate::mixed::MixedBondValues)>,
    dated_instrument_values: AHashMap<AccountId, BTreeMap<InstrumentId, MixedInstrumentValue>>,
    dated_futures_observation_accounts: AHashMap<AccountId, InstrumentId>,
    dated_mixed_observation_accounts: AHashMap<AccountId, AHashSet<InstrumentId>>,
    dated_snapshot_revisions: AHashMap<AccountId, u64>,
    futures_snapshot_accounts: AHashSet<AccountId>,
    pre_position_fill_events: AHashSet<UUID4>,
    balance_error: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct ClosedPositionCycle {
    position_id: PositionId,
    ts_opened: UnixNanos,
    last_fill_id: Option<UUID4>,
    opening_order_id: Option<ClientOrderId>,
}

impl ClosedPositionCycle {
    fn new(position_id: PositionId, position: &Position) -> Self {
        let last_fill_id = position
            .events
            .last()
            .map(|fill| fill.event_id)
            .or_else(|| position.fee_only_fill_id());

        Self {
            position_id,
            ts_opened: position.ts_opened,
            last_fill_id,
            opening_order_id: last_fill_id.is_none().then_some(position.opening_order_id),
        }
    }
}

struct RecordedClose {
    receipt: Option<UnixNanos>,
    pnl: Money,
    conversion: Option<(Currency, Decimal)>,
    ts_event: UnixNanos,
    fee_only_account: Option<AccountId>,
}

#[derive(Clone, Copy)]
enum CloseRevision {
    Commission,
    FillVoid,
}

impl RecordedClose {
    fn visible_at(&self, at: UnixNanos) -> bool {
        self.receipt.is_some_and(|receipt| receipt <= at)
    }

    fn refresh(
        &mut self,
        cycle: ClosedPositionCycle,
        position: &Position,
        revision: CloseRevision,
    ) -> bool {
        let Some(pnl) = position.realized_pnl else {
            return false;
        };

        if position.ts_last != self.ts_event || pnl.currency != self.pnl.currency {
            return false;
        }

        self.receipt = analysis_receipt(position);

        if matches!(revision, CloseRevision::FillVoid) {
            return pnl == self.pnl;
        }

        // A corrected amount for the same close keeps its original exchange rate,
        // including the absence of a rate when the close was recorded.
        self.pnl = pnl;
        self.fee_only_account = (position.events.is_empty() && cycle.last_fill_id.is_some())
            .then(|| trade_close_account(position, cycle, &position.replay_events));
        true
    }

    fn converted_pnl(&self, position_id: PositionId) -> Option<Money> {
        let (currency, rate) = self.conversion?;
        let Some(amount) = self.pnl.as_decimal().checked_mul(rate) else {
            log::warn!("Cannot convert realized PnL for {position_id}: decimal overflow");
            return None;
        };

        match Money::from_decimal(amount.round_dp(u32::from(currency.precision)), currency) {
            Ok(amount) => Some(amount),
            Err(e) => {
                log::warn!("Cannot record account-currency realized PnL for {position_id}: {e}");
                None
            }
        }
    }
}

struct LastSnapshotFrame {
    realized_pnl: Money,
    fill_ids: AHashSet<UUID4>,
}

// Closed cycles can outlive a listing or its cached definition. Realized
// PnL spans those cycles, so check receipts independently of today's issue.
fn is_moex_derivative_id(id: &InstrumentId) -> bool {
    id.venue.as_str() == "MOEX"
        && (id.symbol.as_str().ends_with("-SPBFUT") || id.symbol.as_str().ends_with("-SPBOPT"))
}

// Non-MOEX ledgers retain their existing visibility regardless of clock.
fn analysis_receipt(position: &Position) -> Option<UnixNanos> {
    if is_moex_derivative_id(&position.instrument_id) {
        realized_receipt(position)
    } else {
        Some(UnixNanos::default())
    }
}

fn realized_receipt(position: &Position) -> Option<UnixNanos> {
    let mut latest = position.ts_last.max(position.ts_closed.unwrap_or_default());
    let mut observe = |event: UnixNanos, received: UnixNanos| {
        latest = latest.max(received);
        (event <= received).then_some(())
    };
    observe(position.ts_opened, position.ts_init)?;

    for fill in &position.events {
        observe(fill.ts_event, fill.ts_init)?;
    }

    for item in &position.adjustments {
        observe(item.ts_event, item.ts_init)?;
    }

    for item in &position.fill_voids {
        observe(item.event.ts_event, item.event.ts_init)?;
    }

    for event in &position.replay_events {
        match event {
            PositionReplayEvent::Filled(fill) => observe(fill.ts_event, fill.ts_init)?,
            PositionReplayEvent::Adjusted(item) => observe(item.ts_event, item.ts_init)?,
            PositionReplayEvent::InstrumentClosed(close)
            | PositionReplayEvent::Settled { close, .. } => observe(close.ts_event, close.ts_init)?,
        }
    }
    Some(latest)
}

impl LastSnapshotFrame {
    fn new(snapshot: &Position, realized_pnl: Money) -> Self {
        Self {
            realized_pnl,
            fill_ids: snapshot.events.iter().map(|fill| fill.event_id).collect(),
        }
    }

    fn duplicates_closed_cycle(&self, position: &Position) -> bool {
        if position.is_open() || position.realized_pnl != Some(self.realized_pnl) {
            return false;
        }

        if position.events.is_empty() {
            // Replay retains the cycle's fill IDs after every effective fill has been voided
            self.fill_ids.is_empty()
                || position.replay_events.iter().any(|event| {
                    matches!(event, PositionReplayEvent::Filled(fill) if self.fill_ids.contains(&fill.event_id))
                })
        } else {
            position
                .events
                .iter()
                .any(|fill| self.fill_ids.contains(&fill.event_id))
        }
    }
}

#[derive(Clone, Copy)]
enum OrderUpdateSource {
    Endpoint,
    Topic,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MarkValueMode {
    Gross,
    Equity,
    Margin,
}

// Broker bond marks and credited cash can be finer than display precision.
// Preserve native units only in the currencies carrying those amounts.
#[derive(Default)]
struct MarkCoverage {
    has_positions: bool,
    exact: AHashSet<Currency>,
}

impl MarkCoverage {
    fn money(&self, amount: Decimal, currency: Currency) -> CorrectnessResult<Money> {
        if self.exact.contains(&currency) {
            Money::from_decimal_exact(amount, currency)
        } else {
            Money::from_decimal(amount, currency)
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UnrealizedPnlError {
    MissingInput,
    Invalid,
}

impl PortfolioState {
    // Cache the required receipt, never the result of a clock comparison.
    // Rewinds and later receipts must work without re-reading old frames.
    fn record_snapshot_receipts(
        &mut self,
        instrument_id: &InstrumentId,
        position_id: PositionId,
        frames: &[Position],
        rebuild: bool,
    ) {
        if !is_moex_derivative_id(instrument_id) {
            return;
        }
        let prior = if rebuild {
            Some(UnixNanos::default())
        } else {
            self.snapshot_receipts
                .get(&position_id)
                .copied()
                .unwrap_or(Some(UnixNanos::default()))
        };
        let latest = prior.and_then(|start| {
            frames.iter().try_fold(start, |latest, frame| {
                Some(latest.max(realized_receipt(frame)?))
            })
        });
        self.snapshot_receipts.insert(position_id, latest);
    }

    // Reconcile the transfer prefix before committing the next isolated valuation.
    // The projected wallet includes these events already.
    fn reconcile_dated_transfers(
        &mut self,
        id: AccountId,
        projection: &FinancialProjection,
        at: UnixNanos,
        currency: Currency,
    ) -> anyhow::Result<()> {
        let prior = self.dated_transfers.get(&id).map_or(&[][..], Vec::as_slice);
        let last = self
            .portfolio_snapshots
            .get(&id)
            .and_then(|ring| ring.back());
        let revision = self
            .dated_snapshot_revisions
            .get(&id)
            .copied()
            .unwrap_or_default();
        let mut next = Vec::new();

        for (event, receipt) in projection.committed_events() {
            let FinancialAction::ExternalCash { money, reason } = &event.action else {
                continue;
            };
            anyhow::ensure!(event.available_at <= at, "unpublished account cash event");

            if *reason != CashReason::Transfer {
                continue;
            }
            anyhow::ensure!(
                money.currency == currency && money.amount_nanos != 0 && receipt.cash_applied,
                "invalid dated account transfer"
            );

            if receipt.revision <= revision {
                anyhow::ensure!(
                    prior
                        .get(next.len())
                        .is_some_and(|(previous, _)| previous == event),
                    "changed dated transfer history"
                );
            } else {
                anyhow::ensure!(
                    next.len() >= prior.len()
                        && last.is_some_and(|row| row.ts_event < event.available_at),
                    "missing or backdated transfer"
                );
            }
            let decimal = Decimal::try_from_i128_with_scale(money.amount_nanos, 9)?;
            let amount = Money::from_decimal_exact(decimal, currency)?;
            next.push((event.clone(), amount));
        }
        anyhow::ensure!(next.len() >= prior.len(), "missing dated transfer history");
        if !next.is_empty() {
            self.dated_transfers.insert(id, next);
        }
        Ok(())
    }

    fn new(
        clock: Rc<RefCell<dyn Clock>>,
        cache: Rc<RefCell<Cache>>,
        config: &PortfolioConfig,
    ) -> Self {
        let min_account_state_logging_interval_ns = config
            .min_account_state_logging_interval_ms
            .map_or_default(DurationNanos::from_millis);

        Self {
            accounts: AccountsManager::new(clock, cache),
            analyzer: PortfolioAnalyzer::default(),
            unrealized_pnls: IndexMap::new(),
            recorded_closes: IndexMap::new(),
            processed_fill_voids: AHashMap::new(),
            invalidated_trade_snapshots: AHashSet::new(),
            snapshot_sum_per_position: AHashMap::new(),
            snapshot_receipts: AHashMap::new(),
            snapshot_last_per_position: AHashMap::new(),
            snapshot_currency_mismatches: AHashSet::new(),
            snapshot_aggregation_overflows: AHashSet::new(),
            snapshot_processed_counts: AHashMap::new(),
            snapshot_processed_revisions: AHashMap::new(),
            snapshot_account_ids: AHashMap::new(),
            net_positions: IndexMap::new(),
            mixed_net_positions: IndexMap::new(),
            mixed_position_revisions: AHashMap::new(),
            bond_evidence: AHashMap::new(),
            dated_positions: AHashMap::new(),
            pending_calcs: AHashSet::new(),
            bar_close_prices: AHashMap::new(),
            last_prices: AHashMap::new(),
            last_xrates: AHashMap::new(),
            stale_prices: AHashSet::new(),
            stale_xrates: AHashSet::new(),
            initialized: false,
            last_account_state_log_ts: AHashMap::new(),
            last_published_account_states: AHashMap::new(),
            min_account_state_logging_interval_ns,
            venues_missing_price: AHashMap::new(),
            venues_missing_price_elsewhere: AHashMap::new(),
            account_open_positions: AHashMap::new(),
            equity_curve_accounts: AHashSet::new(),
            equity_curve_finalized: false,
            portfolio_snapshots: AHashMap::new(),
            unvalued_bond_accounts: AHashSet::new(),
            bond_snapshot_accounts: AHashSet::new(),
            mixed_snapshot_accounts: AHashSet::new(),
            mixed_net_transfers: AHashMap::new(),
            calculated_transfers: BTreeMap::new(),
            dated_transfers: AHashMap::new(),
            calculated_dividends: AHashMap::new(),
            dated_bond_values: AHashMap::new(),
            dated_instrument_values: AHashMap::new(),
            dated_futures_observation_accounts: AHashMap::new(),
            dated_mixed_observation_accounts: AHashMap::new(),
            dated_snapshot_revisions: AHashMap::new(),
            futures_snapshot_accounts: AHashSet::new(),
            pre_position_fill_events: AHashSet::new(),
            balance_error: None,
        }
    }

    fn reset(&mut self) {
        log::debug!("RESETTING");
        self.net_positions.clear();
        self.mixed_net_positions.clear();
        self.mixed_position_revisions.clear();
        self.dated_positions.clear();
        self.unvalued_bond_accounts.clear();
        self.calculated_transfers.clear();
        self.mixed_net_transfers.clear();
        self.dated_transfers.clear();
        self.calculated_dividends.clear();
        self.unrealized_pnls.clear();
        self.recorded_closes.clear();
        self.processed_fill_voids.clear();
        self.invalidated_trade_snapshots.clear();
        self.snapshot_sum_per_position.clear();
        self.snapshot_receipts.clear();
        self.snapshot_last_per_position.clear();
        self.snapshot_currency_mismatches.clear();
        self.snapshot_aggregation_overflows.clear();
        self.snapshot_processed_counts.clear();
        self.snapshot_processed_revisions.clear();
        self.snapshot_account_ids.clear();
        self.pending_calcs.clear();
        self.bar_close_prices.clear();
        self.last_prices.clear();
        self.last_xrates.clear();
        self.stale_prices.clear();
        self.stale_xrates.clear();
        self.last_account_state_log_ts.clear();
        self.last_published_account_states.clear();
        self.venues_missing_price.clear();
        self.venues_missing_price_elsewhere.clear();
        self.account_open_positions.clear();
        self.equity_curve_accounts.clear();
        self.equity_curve_finalized = false;
        self.portfolio_snapshots.clear();
        self.dated_instrument_values.clear();
        self.dated_bond_values.clear();
        self.dated_snapshot_revisions.clear();
        // Explicit account registration is configuration retained across backtest resets.
        self.pre_position_fill_events.clear();
        self.balance_error = None;
        self.analyzer.reset();
        self.initialized = false;
        log::debug!("READY");
    }

    fn check_native_position(&self, position: &Position) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.mixed_net_positions.contains_key(&position.account_id),
            "native position conflicts with financial ledger for {}",
            position.account_id
        );
        Ok(())
    }

    fn mixed_quantity(
        &self,
        instrument: &InstrumentId,
        account: Option<&AccountId>,
    ) -> anyhow::Result<Decimal> {
        self.mixed_net_positions
            .iter()
            .filter(|(id, _)| account.is_none_or(|selected| selected == *id))
            .filter_map(|(_, positions)| positions.get(instrument))
            .try_fold(Decimal::ZERO, |total, qty| {
                total
                    .checked_add(*qty)
                    .ok_or_else(|| anyhow::anyhow!("mixed net position overflow"))
            })
    }

    fn owns_bond_positions(&self, account: AccountId) -> bool {
        self.bond_snapshot_accounts.contains(&account)
            || self.unvalued_bond_accounts.contains(&account)
    }

    fn current_dated_snapshot(
        &self,
        account: AccountId,
        now: UnixNanos,
    ) -> Option<&PortfolioSnapshot> {
        let event = self.portfolio_snapshots.get(&account)?.back()?;
        // A fill may commit at the observation timestamp after sampling.
        if event.ts_event != now
            || self
                .mixed_position_revisions
                .get(&account)
                .is_some_and(|(_, rev)| self.dated_snapshot_revisions.get(&account) != Some(rev))
        {
            return None;
        }
        Some(event)
    }

    fn recorded_realized_pnls(
        &self,
        at: UnixNanos,
    ) -> AHashMap<Currency, Vec<(PositionId, UnixNanos, f64)>> {
        let mut analyzer = PortfolioAnalyzer::new();

        for (cycle, close) in &self.recorded_closes {
            if !close.visible_at(at) {
                continue;
            }
            analyzer.record_trade(&cycle.position_id, close.ts_event, &close.pnl);
            if let Some(pnl) = close.converted_pnl(cycle.position_id) {
                analyzer.record_trade(&cycle.position_id, close.ts_event, &pnl);
            }
        }

        for records in analyzer.recorded_realized_pnls.values_mut() {
            records.sort_by_key(|(_, ts_event, _)| *ts_event);
        }

        analyzer.recorded_realized_pnls
    }

    fn add_unrecorded_trade(
        &self,
        analyzer: &mut PortfolioAnalyzer,
        position: &Position,
        cycle: Option<ClosedPositionCycle>,
    ) {
        if let Some(pnl) = &position.realized_pnl
            && cycle.is_none_or(|cycle| !self.recorded_closes.contains_key(&cycle))
        {
            analyzer.add_trade(&position.id, position.ts_last, pnl);
        }
    }
}

// Scoped to one snapshot so a carried rate cannot mark another account stale.
struct SnapshotXrates {
    at: UnixNanos,
    stale: RefCell<AHashSet<Currency>>,
}

impl SnapshotXrates {
    fn new(at: UnixNanos) -> Self {
        Self {
            at,
            stale: RefCell::default(),
        }
    }
}

pub struct Portfolio {
    snapshot_xrates: Option<SnapshotXrates>,
    pub(crate) clock: Rc<RefCell<dyn Clock>>,
    pub(crate) cache: Rc<RefCell<Cache>>,
    inner: Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
}

impl Debug for Portfolio {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(Portfolio)).finish()
    }
}

impl Portfolio {
    pub fn new(
        clock: Rc<RefCell<dyn Clock>>,
        cache: Rc<RefCell<Cache>>,
        config: Option<PortfolioConfig>,
    ) -> Self {
        let config = config.unwrap_or_default();
        let inner = Rc::new(RefCell::new(PortfolioState::new(
            Rc::clone(&clock),
            Rc::clone(&cache),
            &config,
        )));

        Self::register_message_handlers(&cache, &clock, &inner, config);

        Self {
            snapshot_xrates: None,
            clock,
            cache,
            inner,
            config,
        }
    }

    /// Exact bond-only valuation on the current portfolio clock, reconciled
    /// against the isolated native cash wallet. Does not modify generic
    /// positions, account locks, equity curves or PnL caches.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent account ownership, wallet drift,
    /// missing/stale marks, mixed ledgers, unknown claims or arithmetic errors.
    pub fn bond_account_snapshot(
        &self,
        account_id: AccountId,
        projection: &FinancialProjection,
        book: &TermsBook,
        marks: &[crate::bond::BondMark],
        max_age_ns: u64,
    ) -> anyhow::Result<crate::bond::BondAccountSnapshot> {
        let cache = self.cache.borrow();
        if projection.scope().environment == "sandbox" {
            let (_, venue) = cache.sandbox_bond_owner(account_id, projection)?;
            anyhow::ensure!(
                marks.iter().all(|mark| mark.bond.id().venue == venue),
                "sandbox bond mark outside registered venue"
            );
        }
        let account = cache.try_account(&account_id)?;
        anyhow::ensure!(
            account.is_cash_account()
                && account.id() == account_id
                && cache.is_isolated_bond_account(&account_id),
            "bond valuation requires an isolated native cash account"
        );
        let currency: Currency = "RUB".parse()?;
        let balance = account
            .balance(Some(currency))
            .ok_or_else(|| anyhow::anyhow!("missing native RUB wallet"))?;
        let cash = Decimal::try_from_i128_with_scale(
            projection
                .balance(currency)
                .ok_or_else(|| anyhow::anyhow!("missing projected RUB wallet"))?,
            9,
        )?;
        anyhow::ensure!(
            balance.total.as_decimal() == cash && balance.free == balance.total,
            "native cash wallet diverges from bond projection"
        );
        crate::bond::value_account(
            projection,
            book,
            account_id,
            currency,
            marks,
            self.clock.borrow().timestamp_ns(),
            max_age_ns,
        )
    }

    /// Register the dedicated financial owner of futures order observations.
    /// The native order topic remains available to strategies, but Portfolio
    /// must not treat these observations as a second cash or margin writer.
    /// Registration persists across backtest resets.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent instrument or account ownership.
    pub fn register_dated_futures_observations(
        &self,
        account: AccountId,
        instrument: InstrumentId,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.cache
                .borrow()
                .is_isolated_futures_account(&account, instrument),
            "futures observation account is not isolated"
        );
        let mut state = self.inner.borrow_mut();
        anyhow::ensure!(
            !state
                .dated_mixed_observation_accounts
                .contains_key(&account)
                && state
                    .dated_futures_observation_accounts
                    .get(&account)
                    .is_none_or(|id| *id == instrument),
            "conflicting futures observation owner"
        );
        state
            .dated_futures_observation_accounts
            .insert(account, instrument);
        Ok(())
    }

    /// Register the explicit mixed financial owner before native observations.
    /// These observations are already reflected in the financial wallet and
    /// order cache and must not invoke generic Portfolio accounting again.
    ///
    /// # Errors
    /// Returns an error if it encounters non-isolated caches, duplicate instruments or
    /// conflicting owners.
    pub fn register_dated_mixed_observations(
        &self,
        account: AccountId,
        instruments: &[InstrumentId],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.cache
                .borrow()
                .is_isolated_mixed_account(&account, instruments),
            "mixed observation account is not isolated"
        );
        let allowed: AHashSet<_> = instruments.iter().copied().collect();
        anyhow::ensure!(
            allowed.len() == instruments.len(),
            "duplicate mixed observation instrument"
        );
        let mut state = self.inner.borrow_mut();
        anyhow::ensure!(
            !state
                .dated_futures_observation_accounts
                .contains_key(&account)
                && state
                    .dated_mixed_observation_accounts
                    .get(&account)
                    .is_none_or(|prior| prior == &allowed),
            "conflicting mixed observation owner"
        );
        state
            .dated_mixed_observation_accounts
            .insert(account, allowed);
        Ok(())
    }

    /// Opt in an isolated bond account to explicit, checked equity sampling.
    /// Must be called before the first generic snapshot is emitted.
    ///
    /// # Errors
    /// Returns an error if it encounters accounts already sampled through the generic equity
    /// path.
    pub fn register_bond_snapshot_account(&self, account_id: AccountId) -> anyhow::Result<()> {
        let mut state = self.inner.borrow_mut();
        if state.bond_snapshot_accounts.contains(&account_id) {
            return Ok(());
        }
        Self::check_bond_registration(&state, account_id)?;
        state.bond_snapshot_accounts.insert(account_id);
        Ok(())
    }

    /// Register an isolated simulated bond ledger without scheduled marks.
    /// The ledger supplies quantities. No cash-only equity samples are emitted.
    ///
    /// # Errors
    /// Returns an error if another owner or equity sampling already exists.
    pub fn register_bond_position_account(&self, account_id: AccountId) -> anyhow::Result<()> {
        let cache = self.cache.borrow();
        anyhow::ensure!(
            cache.account_ref(&account_id).is_none_or(|account| {
                account.is_cash_account() && account.calculated_account_state()
            }) && cache
                .positions(None, None, None, Some(&account_id), None)
                .is_empty()
                && cache
                    .orders(None, None, None, Some(&account_id), None)
                    .is_empty(),
            "bond position tracking requires an isolated simulated cash account"
        );
        let mut state = self.inner.borrow_mut();
        Self::check_bond_registration(&state, account_id)?;
        state.unvalued_bond_accounts.insert(account_id);
        Ok(())
    }

    fn check_bond_registration(
        state: &PortfolioState,
        account_id: AccountId,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !state.owns_bond_positions(account_id)
                && !state.futures_snapshot_accounts.contains(&account_id)
                && !state.mixed_snapshot_accounts.contains(&account_id)
                && !state.portfolio_snapshots.contains_key(&account_id)
                && !state.equity_curve_accounts.contains(&account_id)
                && !state
                    .calculated_transfers
                    .keys()
                    .any(|(id, _)| *id == account_id)
                && !state.equity_curve_finalized,
            "register bond account before generic equity sampling starts"
        );
        Ok(())
    }

    /// Register an isolated futures account before generic equity sampling starts.
    /// The caller must provide opening, intermediate and current final valuations.
    ///
    /// # Errors
    /// Returns an error if the operation encounters duplicate registration or an incompatible
    /// snapshot account.
    pub fn register_futures_snapshot_account(&self, account_id: AccountId) -> anyhow::Result<()> {
        let mut state = self.inner.borrow_mut();
        if state.futures_snapshot_accounts.contains(&account_id) {
            return Ok(());
        }
        anyhow::ensure!(
            !state.owns_bond_positions(account_id)
                && !state.mixed_snapshot_accounts.contains(&account_id)
                && !state.portfolio_snapshots.contains_key(&account_id)
                && !state.equity_curve_accounts.contains(&account_id)
                && !state
                    .calculated_transfers
                    .keys()
                    .any(|(id, _)| *id == account_id)
                && !state.equity_curve_finalized,
            "register futures account before generic equity sampling"
        );
        state.futures_snapshot_accounts.insert(account_id);
        Ok(())
    }

    /// Reconcile the dated projection and reservations against the native wallet.
    /// Returns exact unsettled VM and economic equity without booking cash.
    ///
    /// # Errors
    /// Returns an error if the operation encounters an incompatible account, missing marks, or
    /// inconsistent collateral.
    pub fn futures_account_snapshot(
        &self,
        account_id: AccountId,
        projection: &FinancialProjection,
        reservations: &FuturesOrderReservations,
        book: &TermsBook,
        marks: &[crate::futures::FuturesMark],
        max_age_ns: u64,
    ) -> anyhow::Result<crate::futures::FuturesAccountSnapshot> {
        self.futures_account_snapshot_with_fx(
            account_id,
            projection,
            reservations,
            book,
            marks,
            &[],
            max_age_ns,
        )
    }

    /// Reconcile all native cash balances and independently marked FX.
    ///
    /// # Errors
    /// Returns an error if the operation encounters an incompatible account, invalid marks, or
    /// inconsistent collateral.
    #[expect(
        clippy::too_many_arguments,
        reason = "the snapshot receives separate position marks, FX marks, and freshness bounds"
    )]
    pub fn futures_account_snapshot_with_fx(
        &self,
        account_id: AccountId,
        projection: &FinancialProjection,
        reservations: &FuturesOrderReservations,
        book: &TermsBook,
        marks: &[crate::futures::FuturesMark],
        fx_marks: &[crate::futures::FuturesFxMark],
        max_age_ns: u64,
    ) -> anyhow::Result<crate::futures::FuturesAccountSnapshot> {
        let currency: Currency = "RUB".parse()?;
        let exact = crate::futures::value_account_with_fx(
            projection,
            reservations,
            book,
            account_id,
            currency,
            marks,
            fx_marks,
            self.clock.borrow().timestamp_ns(),
            max_age_ns,
        )?;
        let cache = self.cache.borrow();
        let account = cache.try_account(&account_id)?;
        let AccountAny::Margin(margin) = &*account else {
            anyhow::bail!("expected isolated futures margin account");
        };
        let owner = self
            .inner
            .borrow()
            .dated_futures_observation_accounts
            .get(&account_id)
            .copied();
        let isolated = if let Some(instrument) = owner {
            cache.is_isolated_futures_account(&account_id, instrument)
                && exact
                    .exposures
                    .iter()
                    .all(|exposure| exposure.instrument == instrument)
        } else {
            cache
                .orders(None, None, None, Some(&account_id), None)
                .is_empty()
                && cache
                    .positions(None, None, None, Some(&account_id), None)
                    .is_empty()
        };
        anyhow::ensure!(
            isolated
                && margin.balances().len() == projection.cash_balances().count()
                && margin.margins.is_empty(),
            "futures valuation requires isolated native margin account"
        );

        for cash in projection
            .cash_balances()
            .filter(|cash| cash.currency != currency)
        {
            let native = margin
                .balance(Some(cash.currency))
                .ok_or_else(|| anyhow::anyhow!("missing native foreign cash wallet"))?;
            anyhow::ensure!(
                native.total.as_decimal()
                    == Decimal::try_from_i128_with_scale(cash.amount_nanos, 9)?
                    && native.free == native.total
                    && native.locked.is_zero(),
                "native foreign wallet diverges from projection"
            );
        }
        let balance = margin
            .balance(Some(currency))
            .ok_or_else(|| anyhow::anyhow!("missing native RUB wallet"))?;
        let decimal = |nanos| Decimal::try_from_i128_with_scale(nanos, 9);
        let initial = decimal(
            exact
                .initial_margin_nanos
                .checked_add(exact.order_reserve_nanos)
                .and_then(|amount| amount.checked_add(exact.premium_reserve_nanos))
                .ok_or_else(|| anyhow::anyhow!("futures initial collateral overflow"))?,
        )?;
        let maintenance = decimal(
            exact
                .maintenance_margin_nanos
                .checked_add(exact.order_reserve_nanos)
                .and_then(|amount| amount.checked_add(exact.premium_reserve_nanos))
                .ok_or_else(|| anyhow::anyhow!("futures maintenance collateral overflow"))?,
        )?;
        let expected = if initial.is_zero() && maintenance.is_zero() {
            None
        } else {
            Some((initial, maintenance))
        };
        anyhow::ensure!(
            margin.account_margins.len() == usize::from(expected.is_some())
                && margin
                    .account_margin(&currency)
                    .map(|m| (m.initial.as_decimal(), m.maintenance.as_decimal()))
                    == expected
                && balance.total.as_decimal() == decimal(exact.cash_nanos)?
                && balance.locked.as_decimal()
                    == decimal(exact.required_collateral_nanos.min(exact.cash_nanos).max(0))?
                && balance.free.checked_add(balance.locked) == Some(balance.total),
            "native futures wallet or collateral diverges from projection"
        );
        Ok(exact)
    }

    /// Record a reconciled futures valuation in the native equity curve.
    ///
    /// # Errors
    /// Returns an error if the operation encounters invalid valuation evidence or a conflicting
    /// snapshot timestamp.
    pub fn record_futures_snapshot(
        &self,
        account_id: AccountId,
        projection: &FinancialProjection,
        reservations: &FuturesOrderReservations,
        book: &TermsBook,
        marks: &[crate::futures::FuturesMark],
        max_age_ns: u64,
    ) -> anyhow::Result<crate::futures::FuturesAccountSnapshot> {
        self.record_futures_snapshot_with_fx(
            account_id,
            projection,
            reservations,
            book,
            marks,
            &[],
            max_age_ns,
        )
    }

    /// Record economic equity, including the value of delivered currency.
    ///
    /// # Errors
    /// Returns an error if the operation encounters invalid valuation evidence or a conflicting
    /// snapshot timestamp.
    #[expect(
        clippy::too_many_arguments,
        reason = "recording preserves the complete native futures snapshot inputs"
    )]
    pub fn record_futures_snapshot_with_fx(
        &self,
        account_id: AccountId,
        projection: &FinancialProjection,
        reservations: &FuturesOrderReservations,
        book: &TermsBook,
        marks: &[crate::futures::FuturesMark],
        fx_marks: &[crate::futures::FuturesFxMark],
        max_age_ns: u64,
    ) -> anyhow::Result<crate::futures::FuturesAccountSnapshot> {
        let exact = self.futures_account_snapshot_with_fx(
            account_id,
            projection,
            reservations,
            book,
            marks,
            fx_marks,
            max_age_ns,
        )?;
        let money = |nanos| -> anyhow::Result<Money> {
            let decimal = Decimal::try_from_i128_with_scale(nanos, 9)?;
            let value = Money::from_decimal_exact(decimal, exact.currency)?;
            anyhow::ensure!(
                value.as_decimal() == decimal,
                "inexact futures snapshot money"
            );
            Ok(value)
        };
        let equity = money(exact.equity_nanos)?;
        let realized = money(exact.realized_nanos)?;
        let unrealized = money(exact.unrealized_nanos)?;
        let cache = self.cache.borrow();
        let account = cache.try_account(&account_id)?;
        let base_currency = account.base_currency();
        let balances = account.balances().into_values().collect();
        let mut state = self.inner.borrow_mut();
        anyhow::ensure!(
            state.futures_snapshot_accounts.contains(&account_id),
            "futures snapshot account is not registered"
        );
        let prior_revision = state.dated_snapshot_revisions.get(&account_id).copied();
        let prior = state
            .portfolio_snapshots
            .get(&account_id)
            .and_then(|ring| ring.back());
        let registration = prior_revision.is_none();
        if registration {
            anyhow::ensure!(
                exact.revision == 0
                    && exact.exposures.is_empty()
                    && exact.equity_nanos == exact.cash_nanos
                    && exact.order_reserve_nanos == 0
                    && exact.premium_reserve_nanos == 0,
                "futures sampling requires unencumbered opening ledger"
            );
        } else {
            anyhow::ensure!(
                prior_revision.is_some_and(|revision| revision <= exact.revision)
                    && prior.is_some_and(|snapshot| snapshot.ts_event < exact.at),
                "futures samples require increasing time and nondecreasing revision"
            );
        }
        let mut snapshot = PortfolioSnapshot::new(
            account_id,
            account.account_type(),
            base_currency,
            balances,
            vec![],
            vec![unrealized],
            vec![realized],
            vec![equity],
            (self.config.convert_to_account_base_currency && base_currency == Some(exact.currency))
                .then_some(equity),
            false,
            vec![],
            vec![],
            vec![],
            UUID4::new(),
            exact.at,
            exact.at,
        );
        snapshot.is_registration = registration;
        anyhow::ensure!(
            state
                .portfolio_snapshots
                .get(&account_id)
                .is_none_or(|ring| ring.len() < SNAPSHOT_BUFFER_CAP),
            "futures equity sample capacity exceeded"
        );
        state.reconcile_dated_transfers(account_id, projection, exact.at, exact.currency)?;
        push_bounded(
            &mut state.portfolio_snapshots,
            account_id,
            snapshot.clone(),
            SNAPSHOT_BUFFER_CAP,
        );
        state
            .dated_snapshot_revisions
            .insert(account_id, exact.revision);
        drop(state);
        drop(account);
        drop(cache);
        msgbus::publish_portfolio_snapshot(
            format!("events.portfolio.{account_id}").into(),
            &snapshot,
        );
        Ok(exact)
    }

    /// Records a reconciled bond valuation using the native `PortfolioSnapshot`
    /// representation and standard analyzer history. The caller supplies marks
    /// at the opening, each desired sample, and the final simulation timestamp.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid wallet/marks, missing registration, missing
    /// opening valuation, stale revisions/clocks, and inexact native money conversion.
    pub fn record_bond_snapshot(
        &self,
        account_id: AccountId,
        projection: &FinancialProjection,
        book: &TermsBook,
        marks: &[crate::bond::BondMark],
        max_age_ns: u64,
    ) -> anyhow::Result<crate::bond::BondAccountSnapshot> {
        let exact = self.bond_account_snapshot(account_id, projection, book, marks, max_age_ns)?;
        let rows = exact.instrument_values(projection)?;
        let money = |nanos| -> anyhow::Result<Money> {
            let decimal = Decimal::try_from_i128_with_scale(nanos, 9)?;
            let value = Money::from_decimal_exact(decimal, exact.currency)?;
            anyhow::ensure!(value.as_decimal() == decimal, "inexact bond snapshot money");
            Ok(value)
        };
        let equity = money(exact.equity_nanos)?;
        let realized = money(exact.realized_nanos)?;
        let unrealized = money(exact.unrealized_nanos)?;
        let cache = self.cache.borrow();
        let account = cache.try_account(&account_id)?;
        let base_currency = account.base_currency();
        let balances = account.balances().into_values().collect();
        let mut state = self.inner.borrow_mut();
        anyhow::ensure!(
            state.bond_snapshot_accounts.contains(&account_id),
            "bond snapshot account is not registered"
        );
        let prior_revision = state.dated_snapshot_revisions.get(&account_id).copied();
        let prior = state
            .portfolio_snapshots
            .get(&account_id)
            .and_then(|ring| ring.back());
        let registration = prior_revision.is_none();
        if registration {
            anyhow::ensure!(
                exact.revision == 0
                    && exact.exposures.is_empty()
                    && exact.equity_nanos == exact.cash_nanos,
                "bond equity sampling requires opening ledger revision zero"
            );
        } else {
            anyhow::ensure!(
                prior_revision.is_some_and(|revision| revision <= exact.revision)
                    && prior.is_some_and(|snapshot| snapshot.ts_event < exact.at),
                "bond samples require increasing time and nondecreasing revision"
            );
        }
        let mut snapshot = PortfolioSnapshot::new(
            account_id,
            account.account_type(),
            base_currency,
            balances,
            vec![],
            vec![unrealized],
            vec![realized],
            vec![equity],
            (self.config.convert_to_account_base_currency && base_currency == Some(exact.currency))
                .then_some(equity),
            false,
            vec![],
            vec![],
            vec![],
            UUID4::new(),
            exact.at,
            exact.at,
        );
        snapshot.is_registration = registration;
        // Never evict the opening valuation silently; report capacity exhaustion.
        anyhow::ensure!(
            state
                .portfolio_snapshots
                .get(&account_id)
                .is_none_or(|ring| ring.len() < SNAPSHOT_BUFFER_CAP),
            "bond equity sample capacity exceeded"
        );
        state.reconcile_dated_transfers(account_id, projection, exact.at, exact.currency)?;
        push_bounded(
            &mut state.portfolio_snapshots,
            account_id,
            snapshot.clone(),
            SNAPSHOT_BUFFER_CAP,
        );
        state
            .dated_snapshot_revisions
            .insert(account_id, exact.revision);
        state
            .dated_bond_values
            .insert(account_id, (exact.currency, exact.bond_values));
        state.dated_instrument_values.insert(account_id, rows);
        drop(state);
        drop(account);
        drop(cache);
        msgbus::publish_portfolio_snapshot(
            format!("events.portfolio.{account_id}").into(),
            &snapshot,
        );
        Ok(exact)
    }

    /// Creates a shallow clone of the Portfolio that shares the same internal state.
    ///
    /// This is useful when multiple components need to reference the same Portfolio
    /// without creating duplicate msgbus handler registrations.
    #[must_use]
    pub fn clone_shallow(&self) -> Self {
        Self {
            snapshot_xrates: None,
            clock: Rc::clone(&self.clock),
            cache: Rc::clone(&self.cache),
            inner: Rc::clone(&self.inner),
            config: self.config,
        }
    }

    fn register_message_handlers(
        cache: &Rc<RefCell<Cache>>,
        clock: &Rc<RefCell<dyn Clock>>,
        inner: &Rc<RefCell<PortfolioState>>,
        config: PortfolioConfig,
    ) {
        let inner_weak = WeakCell::from(Rc::downgrade(inner));

        // Typed handlers for subscriptions
        let update_account_handler = {
            let cache = Rc::clone(cache);
            let clock = Rc::clone(clock);
            let inner = WeakCell::clone(&inner_weak);

            TypedHandler::from(move |event: &AccountState| {
                if let Some(inner_rc) = inner.upgrade() {
                    let inner_rc: Rc<RefCell<PortfolioState>> = inner_rc.into();
                    update_account(&clock, &cache, &inner_rc, config, event);
                }
            })
        };

        let update_position_handler = {
            let cache = Rc::clone(cache);
            let clock = Rc::clone(clock);
            let inner = WeakCell::clone(&inner_weak);
            TypedHandler::from(move |event: &PositionEvent| {
                if let Some(inner_rc) = inner.upgrade() {
                    let inner_rc: Rc<RefCell<PortfolioState>> = inner_rc.into();
                    update_position(&cache, &clock, &inner_rc, config, event);
                }
            })
        };

        let refresh_futures_handler = {
            let cache = Rc::clone(cache);
            let clock = Rc::clone(clock);
            let inner = WeakCell::clone(&inner_weak);
            TypedHandler::from(move |instrument: &InstrumentAny| {
                if let InstrumentAny::FuturesContract(future) = instrument
                    && future
                        .info
                        .as_ref()
                        .is_some_and(|info| info.contains_key(FUTURES_MARGIN_PER_LOT))
                    && let Some(inner_rc) = inner.upgrade()
                {
                    let inner_rc: Rc<RefCell<PortfolioState>> = inner_rc.into();
                    refresh_futures_margin(&cache, &clock, &inner_rc, config, instrument);
                }
            })
        };

        let update_quote_handler = {
            let cache = Rc::clone(cache);
            let clock = Rc::clone(clock);
            let inner = WeakCell::clone(&inner_weak);
            TypedHandler::from(move |quote: &QuoteTick| {
                if let Some(inner_rc) = inner.upgrade() {
                    let inner_rc: Rc<RefCell<PortfolioState>> = inner_rc.into();
                    update_quote_tick(&cache, &clock, &inner_rc, config, quote);
                }
            })
        };

        let update_bar_handler = {
            let cache = Rc::clone(cache);
            let clock = Rc::clone(clock);
            let inner = WeakCell::clone(&inner_weak);
            TypedHandler::from(move |bar: &Bar| {
                if let Some(inner_rc) = inner.upgrade() {
                    let inner_rc: Rc<RefCell<PortfolioState>> = inner_rc.into();
                    update_bar(&cache, &clock, &inner_rc, config, bar);
                }
            })
        };

        let update_mark_price_handler = {
            let cache = Rc::clone(cache);
            let clock = Rc::clone(clock);
            let inner = WeakCell::clone(&inner_weak);
            TypedHandler::from(move |mark_price: &MarkPriceUpdate| {
                if let Some(inner_rc) = inner.upgrade() {
                    let inner_rc: Rc<RefCell<PortfolioState>> = inner_rc.into();
                    update_instrument_id(
                        &cache,
                        &clock,
                        &inner_rc,
                        config,
                        &mark_price.instrument_id,
                    );
                }
            })
        };

        let update_order_handler = {
            let cache = Rc::clone(cache);
            let clock = Rc::clone(clock);
            let inner = WeakCell::clone(&inner_weak);
            TypedHandler::from(move |event: &OrderEventAny| {
                if let Some(inner_rc) = inner.upgrade() {
                    let inner_rc: Rc<RefCell<PortfolioState>> = inner_rc.into();
                    on_order_event(&cache, &clock, &inner_rc, config, event);
                }
            })
        };

        let endpoint = MessagingSwitchboard::portfolio_update_account();
        msgbus::register_account_state_endpoint(endpoint, update_account_handler);

        let update_order_endpoint_handler = {
            let cache = Rc::clone(cache);
            let clock = Rc::clone(clock);
            let inner = inner_weak;
            TypedIntoHandler::from(move |event: OrderEventAny| {
                if let Some(inner_rc) = inner.upgrade() {
                    let inner_rc: Rc<RefCell<PortfolioState>> = inner_rc.into();
                    update_order(
                        &cache,
                        &clock,
                        &inner_rc,
                        config,
                        &event,
                        OrderUpdateSource::Endpoint,
                    );
                }
            })
        };
        msgbus::register_order_event_endpoint(
            MessagingSwitchboard::portfolio_update_order(),
            update_order_endpoint_handler,
        );

        msgbus::subscribe_instruments(
            "data.instrument.*".into(),
            refresh_futures_handler,
            Some(10),
        );
        msgbus::subscribe_quotes("data.quotes.*".into(), update_quote_handler, Some(10));

        if config.bar_updates {
            msgbus::subscribe_bars("data.bars.*EXTERNAL".into(), update_bar_handler, Some(10));
        }

        if config.use_mark_prices {
            msgbus::subscribe_mark_prices(
                "data.mark_prices.*".into(),
                update_mark_price_handler,
                Some(10),
            );
        }
        msgbus::subscribe_order_events("events.order.*".into(), update_order_handler, Some(10));
        msgbus::subscribe_position_events(
            "events.position.*".into(),
            update_position_handler,
            Some(10),
        );
    }

    pub fn reset(&mut self) {
        log::debug!("RESETTING");
        let (snapshot_accounts, equity_curve_accounts) = {
            let inner = self.inner.borrow();
            (
                inner
                    .account_open_positions
                    .keys()
                    .copied()
                    .collect::<Vec<_>>(),
                inner
                    .equity_curve_accounts
                    .iter()
                    .copied()
                    .collect::<Vec<_>>(),
            )
        };

        for account_id in snapshot_accounts {
            self.clock
                .borrow_mut()
                .cancel_timer(&snapshot_timer_name(account_id));
        }

        for account_id in equity_curve_accounts {
            self.clock
                .borrow_mut()
                .cancel_timer(&equity_curve_timer_name(account_id));
        }
        self.inner.borrow_mut().reset();
        log::debug!("READY");
    }

    /// Returns a reference to the cache.
    #[must_use]
    pub fn cache(&self) -> &Rc<RefCell<Cache>> {
        &self.cache
    }

    /// Returns a reference to the clock.
    #[must_use]
    pub fn clock(&self) -> &Rc<RefCell<dyn Clock>> {
        &self.clock
    }

    /// Returns `true` if the portfolio has been initialized.
    #[must_use]
    pub fn is_initialized(&self) -> bool {
        self.inner.borrow().initialized
    }

    /// Returns the locked balances for the `account_id`, or for the account issued under `venue`
    /// when no account ID is given.
    ///
    /// Locked balances represent funds reserved for open orders. A venue-only query resolves only
    /// when exactly one account is issued under the venue; otherwise it returns an empty map.
    #[must_use]
    pub fn balances_locked(
        &self,
        venue: &Venue,
        account_id: Option<&AccountId>,
    ) -> IndexMap<Currency, Money> {
        let cache = self.cache.borrow();
        resolve_account(&cache, Some(venue), account_id).map_or_else(
            || {
                log::error!(
                    "Cannot get balances locked: no account resolved for venue={venue}, account_id={account_id:?}"
                );
                IndexMap::new()
            },
            |account| account.balances_locked(),
        )
    }

    /// Returns the initial margin requirements for the `account_id`, or for the account issued
    /// under `venue` when no account ID is given.
    ///
    /// Only applicable for margin accounts. Returns empty map for cash accounts. A venue-only
    /// query resolves only when exactly one account is issued under the venue; otherwise it
    /// returns an empty map.
    #[must_use]
    pub fn instrument_initial_margins(
        &self,
        venue: &Venue,
        account_id: Option<&AccountId>,
    ) -> IndexMap<InstrumentId, Money> {
        let cache = self.cache.borrow();
        resolve_account(&cache, Some(venue), account_id).map_or_else(
            || {
                log::error!(
                    "Cannot get initial (order) margins: no account resolved for venue={venue}, account_id={account_id:?}"
                );
                IndexMap::new()
            },
            |account| match &*account {
                AccountAny::Margin(margin_account) => margin_account.initial_margins(),
                AccountAny::Cash(_) | AccountAny::Betting(_) | AccountAny::Wallet(_) => {
                    log::warn!("Initial margins not applicable for unleveraged account");
                    IndexMap::new()
                }
            },
        )
    }

    /// Returns the maintenance margin requirements for the `account_id`, or for the account
    /// issued under `venue` when no account ID is given.
    ///
    /// Only applicable for margin accounts. Returns empty map for cash accounts. A venue-only
    /// query resolves only when exactly one account is issued under the venue; otherwise it
    /// returns an empty map.
    #[must_use]
    pub fn instrument_maintenance_margins(
        &self,
        venue: &Venue,
        account_id: Option<&AccountId>,
    ) -> IndexMap<InstrumentId, Money> {
        let cache = self.cache.borrow();
        resolve_account(&cache, Some(venue), account_id).map_or_else(
            || {
                log::error!(
                    "Cannot get maintenance (position) margins: no account resolved for venue={venue}, account_id={account_id:?}"
                );
                IndexMap::new()
            },
            |account| match &*account {
                AccountAny::Margin(margin_account) => margin_account.maintenance_margins(),
                AccountAny::Cash(_) | AccountAny::Betting(_) | AccountAny::Wallet(_) => {
                    log::warn!("Maintenance margins not applicable for unleveraged account");
                    IndexMap::new()
                }
            },
        )
    }

    /// Returns the unrealized PnLs for all positions at the given venue.
    ///
    /// Calculates mark-to-market PnL based on current market prices.
    #[must_use]
    pub fn unrealized_pnls(
        &mut self,
        venue: &Venue,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<IndexMap<Currency, Money>> {
        if let Some(ids) = self.dated_accounts(*venue, account_id) {
            return self.dated_totals(&ids, target_currency, DatedMetric::Unrealized);
        }

        let (unrealized_pnls, unpriced) =
            self.unrealized_pnls_with_missing(*venue, account_id, target_currency)?;

        if account_id.is_some() {
            self.update_missing_price_state(*venue, account_id.copied(), &unpriced);
        }

        if unpriced.is_empty() {
            Some(unrealized_pnls)
        } else {
            None
        }
    }

    fn unrealized_pnls_with_missing(
        &self,
        venue: Venue,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<(IndexMap<Currency, Money>, AHashSet<InstrumentId>)> {
        let instrument_ids = {
            let cache = self.cache.borrow();
            let positions = cache.positions_open(Some(&venue), None, None, account_id, None);

            if positions.is_empty() {
                return Some((IndexMap::new(), AHashSet::new()));
            }

            // IndexSet preserves the deterministic order of cache.positions
            // through the dedup so the returned currency map iterates in a
            // stable order across runs.
            let instrument_ids: IndexSet<InstrumentId> =
                positions.iter().map(|p| p.instrument_id).collect();

            instrument_ids
        };

        let mut unrealized_pnls: IndexMap<Currency, Money> = IndexMap::new();
        let mut unpriced: AHashSet<InstrumentId> = AHashSet::new();

        for instrument_id in instrument_ids {
            match self.unrealized_pnls_by_account(&instrument_id, None, account_id, target_currency)
            {
                Ok(pnls) => {
                    for pnl in pnls {
                        checked_add_money_map(&mut unrealized_pnls, pnl, "unrealized PnLs")?;
                    }
                }
                Err(UnrealizedPnlError::MissingInput) => {
                    unpriced.insert(instrument_id);
                }
                Err(UnrealizedPnlError::Invalid) => return None,
            }
        }

        Some((unrealized_pnls, unpriced))
    }

    /// Returns realized PnLs at the venue, including settled securities income.
    ///
    /// Account-level withholding is included even without a remaining position.
    /// Instrument queries include only payments attributed to that instrument.
    #[must_use]
    pub fn realized_pnls(
        &mut self,
        venue: &Venue,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<IndexMap<Currency, Money>> {
        if let Some(ids) = self.dated_accounts(*venue, account_id) {
            return self.dated_totals(&ids, target_currency, DatedMetric::Realized);
        }

        let instrument_ids = {
            let cache = self.cache.borrow();
            let positions = cache.positions(Some(venue), None, None, account_id, None);

            let instrument_ids: IndexSet<InstrumentId> =
                positions.iter().map(|p| p.instrument_id).collect();

            instrument_ids
        };

        let mut realized_pnls: IndexMap<Currency, Money> = IndexMap::new();

        for instrument_id in instrument_ids {
            self.ensure_snapshot_pnls_cached_for(&instrument_id);
            for pnl in self.realized_pnls_by_account(&instrument_id, account_id, target_currency)? {
                checked_add_money_map(&mut realized_pnls, pnl, "realized PnLs")?;
            }
        }

        for (_, amount) in self.settled_income(account_id, Some(*venue), None)? {
            let net = self.convert_income(*venue, amount, target_currency)?;
            checked_add_money_map(&mut realized_pnls, net, "settled securities income")?;
        }

        Some(realized_pnls)
    }

    // Both sources are cumulative. Cash already includes these payments.
    fn settled_income(
        &self,
        account_id: Option<&AccountId>,
        venue: Option<Venue>,
        instrument: Option<InstrumentId>,
    ) -> Option<Vec<(Venue, Money)>> {
        let cache = self.cache.borrow();
        let mut incomes = Vec::new();

        let mut collect = |account: &AccountAny| -> Option<()> {
            if account.calculated_account_state() {
                let state = self.inner.borrow();
                if let Some(income) = state.calculated_dividends.get(&account.id())
                    && venue.is_none_or(|v| v == account.id().get_issuer())
                    && let Some(amount) = income.amount(instrument)
                {
                    incomes.push((account.id().get_issuer(), amount));
                }
                return Some(());
            }
            let Some(event) = account.events_ref().last() else {
                return Some(());
            };

            if let Some(value) = event
                .info
                .as_ref()
                .and_then(|info| info.get(ReportedBondIncome::KEY))
                && venue.is_none_or(|v| {
                    value["venue"]
                        .as_str()
                        .is_none_or(|name| name == v.as_str())
                })
            {
                let income =
                    ReportedBondIncome::resolve(event, self.clock.borrow().timestamp_ns())?;
                if event.account_id != account.id()
                    || cache
                        .positions_refs(
                            Some(&income.venue),
                            None,
                            None,
                            Some(&event.account_id),
                            None,
                        )
                        .iter()
                        .any(|position| income.for_instrument(position.instrument_id).is_some())
                {
                    return None;
                }

                if let Some(amount) =
                    instrument.map_or(Some(income.net), |id| income.for_instrument(id))
                {
                    incomes.push((income.venue, amount));
                }
            }

            let Some(value) = event
                .info
                .as_ref()
                .and_then(|info| info.get(ReportedDividendIncome::KEY))
            else {
                return Some(());
            };

            if let Some(venue) = venue
                && value["venue"].as_str()? != venue.as_str()
            {
                return Some(());
            }

            if event.account_id != account.id() {
                return None;
            }
            let income =
                ReportedDividendIncome::resolve(event, self.clock.borrow().timestamp_ns())?;

            if let Some(amount) =
                instrument.map_or(Some(income.net), |id| income.for_instrument(id))
            {
                incomes.push((income.venue, amount));
            }
            Some(())
        };

        if let Some(id) = account_id {
            if let Some(account) = cache.account_ref(id) {
                collect(&account)?;
            }
        } else {
            for account in cache.accounts_all_refs() {
                collect(&account)?;
            }
        }
        Some(incomes)
    }

    pub(crate) fn income_venues(&self, account_id: Option<&AccountId>) -> Option<Vec<Venue>> {
        Some(
            self.settled_income(account_id, None, None)?
                .into_iter()
                .map(|(venue, _)| venue)
                .collect(),
        )
    }

    fn convert_income(
        &self,
        venue: Venue,
        amount: Money,
        target: Option<Currency>,
    ) -> Option<Money> {
        let Some(target) = target.filter(|currency| *currency != amount.currency) else {
            return Some(amount);
        };
        let rate = self.calculate_xrate(venue, amount.currency, target, false)?;
        let converted = amount
            .as_decimal()
            .checked_mul(rate)?
            .round_dp(u32::from(target.precision));
        Money::from_decimal_exact(converted, target).ok()
    }

    #[must_use]
    pub fn net_exposures(
        &self,
        venue: &Venue,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<IndexMap<Currency, Money>> {
        if let Some(ids) = self.dated_accounts(*venue, account_id) {
            return self.dated_totals(&ids, target_currency, DatedMetric::Exposure);
        }

        let cache = self.cache.borrow();

        if let Some(id) = account_id
            && cache.account(id).is_none()
        {
            log::error!("Cannot calculate net exposures: no account for {id}");
            return None;
        }

        if account_id.is_none() && cache.account_for_venue(venue).is_none() {
            let has_position_account = cache
                .positions(Some(venue), None, None, None, None)
                .iter()
                .any(|position| cache.account(&position.account_id).is_some());

            if !has_position_account {
                log::error!("Cannot calculate net exposures: no account registered for {venue}");
                return None;
            }
        }

        let instrument_ids: IndexSet<InstrumentId> = {
            let positions_open = cache.positions_open(Some(venue), None, None, account_id, None);
            if positions_open.is_empty() {
                return Some(IndexMap::new()); // Nothing to calculate
            }
            positions_open
                .iter()
                .map(|position| position.instrument_id)
                .collect()
        };
        drop(cache);

        let mut net_exposures = IndexMap::new();

        for instrument_id in instrument_ids {
            let exposure = self.net_exposure(&instrument_id, None, account_id, target_currency)?;
            if exposure.is_zero() {
                continue;
            }
            checked_add_money_map(&mut net_exposures, exposure, "net exposures")?;
        }

        Some(net_exposures)
    }

    #[must_use]
    pub fn unrealized_pnl(&mut self, instrument_id: &InstrumentId) -> Option<Money> {
        self.unrealized_pnl_for_account(instrument_id, None, None, None)
    }

    #[must_use]
    pub fn unrealized_pnl_for_account(
        &mut self,
        instrument_id: &InstrumentId,
        price: Option<Price>,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Money> {
        if let Some(ids) = self.dated_accounts(instrument_id.venue, account_id) {
            // An isolated price cannot replace dated FX, settlement and accrual evidence.
            if price.is_some() {
                return None;
            }
            return self.dated_value(
                &ids,
                Some(*instrument_id),
                target_currency,
                DatedMetric::Unrealized,
            );
        }

        let use_cache = price.is_none() && account_id.is_none() && target_currency.is_none();
        if use_cache {
            let has_open_position = !self
                .cache
                .borrow()
                .positions_open(None, Some(instrument_id), None, None, None)
                .is_empty();

            if !has_open_position
                && let Some(pnl) = self
                    .inner
                    .borrow()
                    .unrealized_pnls
                    .get(instrument_id)
                    .copied()
            {
                return Some(pnl);
            }
        }

        let pnl = self
            .aggregate_unrealized_pnl_by_account(instrument_id, price, account_id, target_currency)
            .ok()?;

        if use_cache {
            self.inner
                .borrow_mut()
                .unrealized_pnls
                .insert(*instrument_id, pnl);
        }
        Some(pnl)
    }

    #[must_use]
    pub fn realized_pnl(&mut self, instrument_id: &InstrumentId) -> Option<Money> {
        self.realized_pnl_for_account(instrument_id, None, None)
    }

    #[must_use]
    pub fn realized_pnl_for_account(
        &mut self,
        instrument_id: &InstrumentId,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Money> {
        self.realized_result(instrument_id, account_id, target_currency)
            .map(|(amount, _)| amount)
    }

    // The flag identifies a statement with no remaining exposure. It has no
    // unrealized component, even if the instrument is no longer subscribed.
    fn realized_result(
        &self,
        instrument_id: &InstrumentId,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<(Money, bool)> {
        if let Some(ids) = self.dated_accounts(instrument_id.venue, account_id) {
            return self
                .dated_value(
                    &ids,
                    Some(*instrument_id),
                    target_currency,
                    DatedMetric::Realized,
                )
                .map(|amount| (amount, false));
        }

        let mut income = None;

        for (venue, amount) in
            self.settled_income(account_id, Some(instrument_id.venue), Some(*instrument_id))?
        {
            let amount = self.convert_income(venue, amount, target_currency)?;
            income = Some(match income {
                Some(total) => checked_add_money(total, amount, "instrument income")?,
                None => amount,
            });
        }

        // Income may outlive both the holding and its instrument in the cache.
        if income.is_some() {
            let cache = self.cache.borrow();
            if cache
                .positions(None, Some(instrument_id), None, account_id, None)
                .is_empty()
                && cache.position_snapshot_ids(instrument_id).is_empty()
            {
                return income.map(|amount| (amount, true));
            }
        }
        self.ensure_snapshot_pnls_cached_for(instrument_id);
        let pnl =
            self.aggregate_realized_pnl_by_account(instrument_id, account_id, target_currency)?;

        let Some(amount) = income else {
            return Some((pnl, false));
        };
        let realized = checked_add_money(pnl, amount, "realized PnL with income")?;
        let flat = self
            .cache
            .borrow()
            .positions_open(None, Some(instrument_id), None, account_id, None)
            .is_empty();
        Some((realized, flat))
    }

    /// Returns the total PnL for the given instrument ID.
    ///
    /// Total PnL = Realized PnL + Unrealized PnL
    #[must_use]
    pub fn total_pnl(&mut self, instrument_id: &InstrumentId) -> Option<Money> {
        self.total_pnl_for_account(instrument_id, None, None, None)
    }

    #[must_use]
    pub fn total_pnl_for_account(
        &mut self,
        instrument_id: &InstrumentId,
        price: Option<Price>,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Money> {
        let (realized, settled_only) =
            self.realized_result(instrument_id, account_id, target_currency)?;

        if settled_only {
            return Some(realized);
        }
        let unrealized =
            self.unrealized_pnl_for_account(instrument_id, price, account_id, target_currency)?;

        checked_add_money(realized, unrealized, "total PnL")
    }

    /// Returns the total PnLs for the given venue.
    ///
    /// Total PnL = Realized PnL + Unrealized PnL for each currency. Pass `account_id`
    /// to scope the aggregation to a single account when multiple accounts share the venue.
    #[must_use]
    pub fn total_pnls(
        &mut self,
        venue: &Venue,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<IndexMap<Currency, Money>> {
        let realized_pnls = self.realized_pnls(venue, account_id, target_currency)?;
        let unrealized_pnls = self.unrealized_pnls(venue, account_id, target_currency)?;

        let mut total_pnls = realized_pnls;
        for unrealized in unrealized_pnls.into_values() {
            checked_add_money_map(&mut total_pnls, unrealized, "total PnLs")?;
        }

        Some(total_pnls)
    }

    /// Return a fresh clean percentage price for a bond from the native cache.
    ///
    /// Bid and ask require a valid two-sided quote. Last requires a trade.
    /// The age budget applies to exchange time on the portfolio clock. Never
    /// substitute another source or interpret a percentage as a cash value.
    #[must_use]
    pub fn bond_clean_price(
        &self,
        instrument_id: &InstrumentId,
        price_type: PriceType,
        max_age_ns: u64,
    ) -> Option<Price> {
        let now = self.clock.borrow().timestamp_ns();
        let cache = self.cache.borrow();
        let InstrumentAny::Bond(bond) = cache.instrument(instrument_id)? else {
            return None;
        };

        if max_age_ns == 0 || bond.maturity_at().is_some_and(|end| now >= end) {
            return None;
        }
        let (price, event, init) = match price_type {
            PriceType::Bid | PriceType::Ask => {
                let quote = cache.quote(instrument_id)?;
                bond.validate_quote(quote).ok()?;
                (
                    quote.extract_price(price_type).ok()?,
                    quote.ts_event,
                    quote.ts_init,
                )
            }
            PriceType::Last => {
                let trade = cache.trade(instrument_id)?;
                bond.validate_trade(trade).ok()?;
                (trade.price, trade.ts_event, trade.ts_init)
            }
            _ => return None,
        };
        (bond.ts_init() <= init && init <= now && now.as_u64() - event.as_u64() <= max_age_ns)
            .then_some(price)
    }

    /// Return the cached end-of-session clean percentage with its original timestamps.
    /// The age budget applies to exchange time on the portfolio clock.
    #[must_use]
    pub fn bond_session_close(
        &self,
        instrument_id: &InstrumentId,
        max_age_ns: u64,
    ) -> Option<InstrumentClose> {
        self.bond_session_close_at(
            instrument_id,
            max_age_ns,
            self.clock.borrow().timestamp_ns(),
        )
    }

    fn bond_session_close_at(
        &self,
        instrument_id: &InstrumentId,
        max_age_ns: u64,
        now: UnixNanos,
    ) -> Option<InstrumentClose> {
        let cache = self.cache.borrow();
        let InstrumentAny::Bond(bond) = cache.instrument(instrument_id)? else {
            return None;
        };
        let close = cache.instrument_close(instrument_id)?;

        if max_age_ns == 0
            || close.instrument_id != *instrument_id
            || close.close_type != InstrumentCloseType::EndOfSession
            || close.ts_event.is_zero()
            || bond
                .activation_ns()
                .is_some_and(|start| close.ts_event < start)
            || bond.maturity_at().is_some_and(|end| now >= end)
            || bond.ts_init() > close.ts_init
            || close.ts_event > close.ts_init
            || close.ts_init > now
            || now.as_u64() - close.ts_event.as_u64() > max_age_ns
        {
            return None;
        }
        bond.validate_observation_price(close.close_price).ok()?;
        Some(*close)
    }

    /// Value the account's current signed net position at a session close with
    /// independently published settlement accrual. Includes unsettled trades.
    /// This indicative calculation does not change marks, PnL or balances.
    ///
    /// # Errors
    /// Returns an error if the position is flat, the price is stale, the
    /// evidence disagrees, terms change or amounts exceed exact representation.
    pub fn bond_close_valuation(
        &self,
        account_id: &AccountId,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        max_age_ns: u64,
    ) -> anyhow::Result<BondConsideration> {
        let id = quote.instrument;
        let now = self.clock.borrow().timestamp_ns();
        let close = self
            .bond_session_close_at(&id, max_age_ns, now)
            .ok_or_else(|| anyhow::anyhow!("missing or stale bond session close"))?;
        anyhow::ensure!(
            close.ts_init <= quote.available_at
                && quote.trade_at <= now
                && quote.clean_percent == close.close_price.as_decimal(),
            "bond quote does not match available session close"
        );
        let terms = book.unchanged_terms(id, close.ts_event, now, now.max(quote.settlement_at))?;
        anyhow::ensure!(terms.id == quote.terms_id, "bond close terms mismatch");
        let cache = self.cache.borrow();
        anyhow::ensure!(cache.account(account_id).is_some(), "unknown bond account");
        let Some(InstrumentAny::Bond(bond)) = cache.instrument(&id) else {
            anyhow::bail!("missing bond definition");
        };
        let quantity = self.net_position_for_account(&id, Some(account_id))?;
        anyhow::ensure!(!quantity.is_zero(), "no net bond position");
        let mut value = bond.consideration(book, quote, quantity.abs(), QuantityUnit::Native)?;
        value.dirty()?;

        if quantity.is_sign_negative() {
            value.clean.amount_nanos = -value.clean.amount_nanos;
            value.accrued.amount_nanos = -value.accrued.amount_nanos;
        }
        Ok(value)
    }

    /// Return the account's clean bond value and accrued interest, in that order.
    ///
    /// Includes signed unsettled trades in dated simulations. Both amounts are in
    /// the reporting currency. Missing or expired observations return `None`
    /// for the whole account, including legacy marks without a breakdown.
    #[must_use]
    pub fn bond_mark_values(&self, account_id: &AccountId) -> Option<(Money, Money)> {
        self.bond_marks(*account_id, None)
    }

    /// Return signed cash option settlement before fees, in billionths of
    /// the returned currency. A settled zero is distinct from an unknown contract.
    #[must_use]
    pub fn posted_option_cash(
        &self,
        account_id: &AccountId,
        instrument_id: InstrumentId,
    ) -> Option<(Currency, i128)> {
        let cache = self.cache.borrow();
        let account = cache.account(account_id)?;
        let event = account.events_ref().last()?;

        if event.account_id != *account_id || account.id() != *account_id {
            return None;
        }
        let (currency, statement) =
            PostedOptionCash::resolve(event, self.clock.borrow().timestamp_ns())?;
        Some((currency, statement.amount_nanos(instrument_id)?))
    }

    /// Return signed clearing payments already included in the wallet, in
    /// billionths of the returned currency. Without an instrument the total
    /// includes unallocated postings. Contract queries exclude unallocated cash.
    /// Missing statements or unknown attribution return no amount.
    #[must_use]
    pub fn posted_variation_margin(
        &self,
        account_id: &AccountId,
        instrument_id: Option<InstrumentId>,
    ) -> Option<(Currency, i128)> {
        let cache = self.cache.borrow();
        let account = cache.account(account_id)?;
        let event = account.events_ref().last()?;

        if event.account_id != *account_id || account.id() != *account_id {
            return None;
        }
        let (currency, statement) =
            PostedVariationMargin::resolve(event, self.clock.borrow().timestamp_ns())?;
        Some((currency, statement.amount_nanos(instrument_id)?))
    }

    /// Return clean value and accrued interest for one issue in a complete account mark.
    /// Legacy snapshots without issue attribution and unknown issues return `None`.
    #[must_use]
    pub fn bond_mark_values_for_instrument(
        &self,
        account_id: &AccountId,
        instrument_id: &InstrumentId,
    ) -> Option<(Money, Money)> {
        self.bond_marks(*account_id, Some(instrument_id))
    }

    fn bond_marks(
        &self,
        account_id: AccountId,
        instrument_id: Option<&InstrumentId>,
    ) -> Option<(Money, Money)> {
        let now = self.clock.borrow().timestamp_ns();
        let state = self.inner.borrow();
        let (currency, clean, accrued) = if state.owns_bond_positions(account_id)
            || state.mixed_snapshot_accounts.contains(&account_id)
        {
            let snapshot = state.current_dated_snapshot(account_id, now)?;

            if snapshot.is_stale {
                return None;
            }
            let &(currency, total) = state.dated_bond_values.get(&account_id)?;
            let marks = match instrument_id {
                None => total,
                Some(id) => {
                    state
                        .dated_instrument_values
                        .get(&account_id)?
                        .get(id)?
                        .bond_values?
                }
            };
            let (clean, accrued) = marks.net()?;
            (currency, clean, accrued)
        } else {
            let cache = self.cache.borrow();
            let account = cache.account(&account_id)?;
            let event = account.events_ref().last()?;

            if account.calculated_account_state()
                || !event.is_reported
                || event.account_id != account_id
            {
                return None;
            }
            let reported = event.info.as_ref()?.get(ReportedBondValuation::KEY)?;
            let expected = match reported.get("instruments") {
                Some(rows) => rows.as_object()?.len(),
                None => 1,
            };
            let mut seen = AHashSet::new();
            let currency = event.base_currency?;
            let mut selected = None;
            let mut clean = 0_i128;
            let mut accrued = 0_i128;

            for position in cache.positions(None, None, None, Some(&account_id), None) {
                if position.instrument_class != InstrumentClass::Bond {
                    continue;
                }
                let row = resolve_reported_bond(&cache, event, &position, now)?;

                if row.currency != currency || !seen.insert(row.instrument) {
                    return None;
                }
                let interest = row.accrued_mark?;
                let principal = row.dirty_mark?.checked_sub(interest)?;
                if instrument_id == Some(&row.instrument) {
                    selected = Some((currency, principal, interest));
                }
                clean = clean.checked_add(principal)?;
                accrued = accrued.checked_add(interest)?;
            }

            if seen.is_empty() || seen.len() != expected {
                return None;
            }

            match instrument_id {
                Some(_) => selected?,
                None => (currency, clean, accrued),
            }
        };
        let money = |nanos| {
            Money::from_decimal_exact(Decimal::try_from_i128_with_scale(nanos, 9).ok()?, currency)
                .ok()
        };
        Some((money(clean)?, money(accrued)?))
    }

    /// Returns the per-currency mark-to-market value of open positions at the given venue.
    ///
    /// For each open position the valuation uses the portfolio's internal price
    /// resolution, which prefers mark prices (when configured), falls back to
    /// side-appropriate bid/ask, then last trade, then the most recent bar close.
    /// Instruments without any available price are skipped and the venue is flagged
    /// for a no-price warning. Pass `account_id` to scope the aggregation to a
    /// single account when multiple accounts share the venue.
    /// Returns an empty map if a per-currency total exceeds [`Money`] bounds.
    #[must_use]
    pub fn mark_values(
        &mut self,
        venue: &Venue,
        account_id: Option<&AccountId>,
    ) -> IndexMap<Currency, Money> {
        if let Some(ids) = self.dated_accounts(*venue, account_id) {
            return self
                .dated_totals(&ids, None, DatedMetric::Mark)
                .unwrap_or_default();
        }

        self.mark_values_with_mode(*venue, account_id, MarkValueMode::Gross)
    }

    /// Returns the per-currency total equity for the given venue.
    ///
    /// For cash accounts: `balance.total + Σ mark_value(open positions)` per currency.
    /// For calculated margin accounts: balance total plus signed mark values of premium-based
    /// positions and unrealized PnL of other open positions, per currency.
    /// For reported margin accounts: balance total plus unrealized PnL of all open positions,
    /// unless the last account state sets [`BALANCES_ARE_CASH_INFO_KEY`]. A cash balance then
    /// takes signed mark values of positions paid for with cash, nothing for fiat currency pairs
    /// and futures, and unrealized PnL of the other positions, plus the amounts under
    /// [`BALANCES_ACCRUED_INFO_KEY`].
    /// For a reported account whose last state sets [`BALANCES_ARE_EQUITY_INFO_KEY`]: the balance
    /// total alone. No position is valued, so no missing price is tracked.
    /// Calculated accounts have `calculate_account_state` enabled and update balances from fills.
    ///
    /// Without `account_id`, the account is the one issued under the venue. If there is none, it
    /// is the account of a position on the venue: an open position before a closed one, and among
    /// open ones an account with either key first, the lowest account ID when several do.
    ///
    /// A reported margin account with [`BALANCES_ARE_CASH_INFO_KEY`] counts its own open positions
    /// on every venue, so it can be queried at any of them or at the account venue. Any other account
    /// takes the positions on the queried venue, those of every account without `account_id`.
    /// Balances stay exact: only the added values round.
    ///
    /// Open-position instruments that cannot be priced are tracked via
    /// [`Portfolio::missing_price_instruments`] (and warned once) under the queried venue for all
    /// account types, so equity understatement does not go unnoticed. Pass `account_id` to scope
    /// the aggregation to a single account when multiple accounts share the venue. A query that
    /// takes an account reporting cash records them as that account's.
    /// Venue-wide queries select mark or PnL valuation by each position's owning account.
    /// Returns an empty map if a per-currency total exceeds [`Money`] bounds.
    #[must_use]
    pub fn equity(
        &mut self,
        venue: &Venue,
        account_id: Option<&AccountId>,
    ) -> IndexMap<Currency, Money> {
        if let Some(ids) = self.dated_accounts(*venue, account_id) {
            return self
                .dated_totals(&ids, None, DatedMetric::Equity)
                .unwrap_or_default();
        }

        let cache = self.cache.borrow();
        let account = match account_id {
            Some(id) => cache.account(id),
            None => cache.account_for_venue(venue).or_else(|| {
                venue_position_account_id(&cache, *venue).and_then(|id| cache.account(&id))
            }),
        };

        let Some(account) = account else {
            return IndexMap::new();
        };

        let mut equity = account.balances_total();

        if account_reports_equity(&account) {
            set_missing_prices(
                &mut self.inner.borrow_mut().venues_missing_price_elsewhere,
                *venue,
                Some(account.id()),
                &AHashSet::new(),
            );
            return equity;
        }

        let is_margin = matches!(&*account, AccountAny::Margin(_));
        let cash_account_id = account_reports_cash(&account).then(|| account.id());
        let venue_account_id = cash_account_id.or(account_id.copied());
        let mut venues = IndexSet::from([*venue]);
        let mut unpriced = AHashSet::new();

        if let Some(id) = cash_account_id {
            let inner = self.inner.borrow();
            let tracked = inner
                .venues_missing_price
                .get(venue)
                .and_then(|by_account| by_account.get(&Some(id)));

            for position in cache.positions_open(None, None, None, Some(&id), None) {
                let instrument_id = position.instrument_id;
                venues.insert(instrument_id.venue);

                // Equity skips these positions, so it cannot resolve a missing PnL price
                if tracked.is_some_and(|ids| ids.contains(&instrument_id))
                    && position_is_in_cash_balance(&position, &cache)
                {
                    unpriced.insert(instrument_id);
                }
            }
        }

        let mut values = IndexMap::new();
        let mut exact = AHashSet::new();
        let mut venue_has_positions = false;

        for scope_venue in venues {
            let has_positions = if is_margin {
                self.accumulate_margin_equity(
                    scope_venue,
                    venue_account_id.as_ref(),
                    &mut values,
                    &mut unpriced,
                )
            } else {
                self.accumulate_mark_values(
                    scope_venue,
                    venue_account_id.as_ref(),
                    &mut values,
                    &mut unpriced,
                    MarkValueMode::Equity,
                )
                .map(|coverage| {
                    exact.extend(coverage.exact);
                    coverage.has_positions
                })
            };

            let Some(has_positions) = has_positions else {
                return IndexMap::new();
            };

            if scope_venue == *venue {
                venue_has_positions = has_positions;
            }
        }

        let (unpriced, elsewhere): (AHashSet<InstrumentId>, AHashSet<InstrumentId>) =
            unpriced.into_iter().partition(|id| id.venue == *venue);
        self.warn_missing_prices(*venue, &elsewhere);
        set_missing_prices(
            &mut self.inner.borrow_mut().venues_missing_price_elsewhere,
            *venue,
            Some(account.id()),
            &elsewhere,
        );

        if venue_has_positions
            || cache.positions_open_count(Some(venue), None, None, account_id, None) > 0
        {
            // Equity of one account alone says nothing about the prices of another's holdings
            self.update_missing_price_state(*venue, venue_account_id, &unpriced);
        } else {
            self.clear_missing_price_state(*venue, account_id.copied());
        }

        if add_accrued_balances(&account, &cache, &mut values).is_none() {
            return IndexMap::new();
        }

        if let Some(currency) = account
            .events_ref()
            .last()
            .filter(|event| {
                event.is_reported
                    && event
                        .info
                        .as_ref()
                        .is_some_and(|info| info.contains_key(ReportedBondValuation::KEY))
            })
            .and_then(|event| event.base_currency)
        {
            exact.insert(currency);
        }

        match add_amounts(&mut equity, values, is_margin, &exact) {
            Some(()) => equity,
            None => IndexMap::new(),
        }
    }

    /// Builds a [`PortfolioSnapshot`] for the given account at the current clock time.
    ///
    /// Unrealized PnL and mark values span the venues the account currently
    /// holds open positions on; realized PnL spans every venue the account has
    /// touched (open or closed) so a multi-venue account where one venue is
    /// now flat still reports its accumulated realized PnL. Returns `None` if
    /// no account is registered or exact PnL or equity valuation fails, such as a
    /// per-currency total exceeding [`Money`] bounds.
    ///
    /// Unpriced open positions are also recorded in the missing-price tracker
    /// under the account's scope (see [`Portfolio::missing_price_instruments`]).
    #[must_use]
    pub fn build_snapshot(&mut self, account_id: &AccountId) -> Option<PortfolioSnapshot> {
        if self.config.max_valuation_xrate_age_ns.is_some() {
            let mut view = self.clone_shallow();
            view.snapshot_xrates = Some(SnapshotXrates::new(self.clock.borrow().timestamp_ns()));
            return view.build_snapshot_inner(*account_id, true);
        }
        self.build_snapshot_inner(*account_id, true)
    }

    fn build_snapshot_inner(
        &mut self,
        account_id: AccountId,
        track_missing_prices: bool,
    ) -> Option<PortfolioSnapshot> {
        // Never substitute a wallet-only sample for a registered bond account.
        let has_dated_snapshot = {
            let state = self.inner.borrow();
            state.owns_bond_positions(account_id)
                || state.futures_snapshot_accounts.contains(&account_id)
                || state.mixed_snapshot_accounts.contains(&account_id)
        };

        if has_dated_snapshot {
            let now = self.clock.borrow().timestamp_ns();
            return self
                .inner
                .borrow()
                .current_dated_snapshot(account_id, now)
                .cloned();
        }
        let account_id = &account_id;
        // The snapshot reads only current balances and margins, so skip copying the account
        // event history, which grows with every account state
        let account = self
            .cache
            .borrow()
            .account_ref(account_id)
            .map(|account| account.clone_without_events())?;

        let balances: Vec<AccountBalance> = account.balances().into_values().collect();

        // Collect venues the account has touched. `open_venues` drives the
        // unrealized PnL and mark-value sums; `all_venues` extends to closed
        // positions so realized PnL on a venue with no open exposure (a
        // multi-venue account where one venue is now flat) still rolls up.
        let (open_venues, mut valuation_instrument_ids, mut valuation_price_keys) = {
            let cache = self.cache.borrow();
            let positions = cache.positions_open(None, None, None, Some(account_id), None);
            let venues: AHashSet<Venue> = positions
                .iter()
                .map(|position| position.instrument_id.venue)
                .collect();
            let instrument_ids: AHashSet<InstrumentId> = positions
                .iter()
                .map(|position| position.instrument_id)
                .collect();
            let price_keys: AHashSet<(InstrumentId, PositionSide)> = positions
                .iter()
                .map(|position| (position.instrument_id, position.side))
                .collect();
            (venues, instrument_ids, price_keys)
        };

        let margins: Vec<MarginBalance> = match &account {
            AccountAny::Margin(margin) => {
                valuation_instrument_ids.extend(margin.option_variations().map(|(id, _)| id));
                margin
                    .margins
                    .values()
                    .copied()
                    .chain(margin.account_margins.values().copied())
                    .collect()
            }
            AccountAny::Cash(_) | AccountAny::Betting(_) | AccountAny::Wallet(_) => Vec::new(),
        };

        let mut all_venues: AHashSet<Venue> = self
            .cache
            .borrow()
            .positions(None, None, None, Some(account_id), None)
            .iter()
            .map(|p| p.instrument_id.venue)
            .collect();
        let income_venues = self.income_venues(Some(account_id))?;
        all_venues.extend(income_venues.iter().copied());
        let mut unrealized: IndexMap<Currency, Money> = IndexMap::new();
        let mut realized: IndexMap<Currency, Money> = IndexMap::new();
        let mut snapshot_unpriced = AHashMap::new();

        let pnl_result = open_venues.iter().try_for_each(|venue| {
            let (unrealized_pnls, venue_unpriced) =
                self.unrealized_pnls_with_missing(*venue, Some(account_id), None)?;

            snapshot_unpriced.insert(*venue, venue_unpriced);

            unrealized_pnls.into_values().try_for_each(|money| {
                checked_add_money_map(&mut unrealized, money, "snapshot unrealized PnL")
            })
        });

        let equity = pnl_result.and_then(|()| {
            self.calculate_snapshot_equity(
                &account,
                &open_venues,
                &unrealized,
                &mut snapshot_unpriced,
            )
        });

        if track_missing_prices {
            for (venue, unpriced) in &snapshot_unpriced {
                self.update_missing_price_state(*venue, Some(*account_id), unpriced);
            }
        }

        let equity = equity?;

        for venue in &all_venues {
            let realized_pnls = match self.realized_pnls(venue, Some(account_id), None) {
                Some(pnls) => pnls,
                None if !income_venues.contains(venue)
                    && !self.has_nonzero_realized_pnl(*venue, *account_id) =>
                {
                    IndexMap::new()
                }
                None => return None,
            };

            for money in realized_pnls.into_values() {
                checked_add_money_map(&mut realized, money, "snapshot realized PnL")?;
            }
        }

        let base_currency_equity = if !self.config.convert_to_account_base_currency {
            None
        } else if let Some(currency) = account.base_currency() {
            equity.get(&currency).copied()
        } else if equity.len() > 1 {
            self.convert_equity_to_funding_currency(
                &account,
                &equity,
                &mut valuation_price_keys,
                &mut snapshot_unpriced,
            )
        } else {
            None
        };
        valuation_instrument_ids.extend(valuation_price_keys.iter().map(|(id, _)| *id));

        let (mut stale_instruments, mut stale_currencies, mut unpriced_instruments) = {
            let inner = self.inner.borrow();
            let stale_instruments = inner
                .stale_prices
                .iter()
                .filter(|key| valuation_price_keys.contains(key))
                .map(|(instrument_id, _)| *instrument_id)
                .collect::<AHashSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            let stale_currencies = if let Some(snapshot) = &self.snapshot_xrates {
                snapshot.stale.borrow().iter().copied().collect()
            } else {
                account
                    .base_currency()
                    .map_or_else(Vec::new, |base_currency| {
                        inner
                            .stale_xrates
                            .iter()
                            .filter(|(venue, _, target)| {
                                open_venues.contains(venue) && *target == base_currency
                            })
                            .map(|(_, source, _)| *source)
                            .collect::<AHashSet<_>>()
                            .into_iter()
                            .collect()
                    })
            };

            let unpriced_instruments: Vec<InstrumentId> = snapshot_unpriced
                .values()
                .flatten()
                .filter(|instrument_id| valuation_instrument_ids.contains(instrument_id))
                .copied()
                .collect();
            (stale_instruments, stale_currencies, unpriced_instruments)
        };
        stale_instruments.sort_unstable();
        stale_currencies.sort_unstable_by_key(|currency| currency.code);
        unpriced_instruments.sort_unstable();
        let is_stale = !stale_instruments.is_empty()
            || !stale_currencies.is_empty()
            || !unpriced_instruments.is_empty();

        let unrealized_pnls: Vec<Money> = unrealized.into_values().collect();
        let realized_pnls: Vec<Money> = realized.into_values().collect();
        let total_equity: Vec<Money> = equity.into_values().collect();

        let ts_now = self.clock.borrow().timestamp_ns();

        Some(PortfolioSnapshot::new(
            account.id(),
            account.account_type(),
            account.base_currency(),
            balances,
            margins,
            unrealized_pnls,
            realized_pnls,
            total_equity,
            base_currency_equity,
            is_stale,
            stale_instruments,
            stale_currencies,
            unpriced_instruments,
            UUID4::new(),
            self.snapshot_xrates.as_ref().map_or(ts_now, |s| s.at),
            ts_now,
        ))
    }

    /// Converts the equity of a cash or wallet account to the one currency it was funded with.
    ///
    /// A spot purchase splits account equity across two currencies, so no single entry of
    /// `equity` is the account value. Each other currency is valued like a position in that
    /// asset, using its spot pair into the funding currency and the usual price fallbacks.
    ///
    /// Returns `None` if the account was funded in several currencies, or if a held currency has
    /// no spot pair or price. An unpriced pair is added to `unpriced`.
    fn convert_equity_to_funding_currency(
        &self,
        account: &AccountAny,
        equity: &IndexMap<Currency, Money>,
        price_keys: &mut AHashSet<(InstrumentId, PositionSide)>,
        unpriced: &mut AHashMap<Venue, AHashSet<InstrumentId>>,
    ) -> Option<Money> {
        // Reported margin equity counts a spot holding in both its balance and unrealized PnL
        if !matches!(account, AccountAny::Cash(_) | AccountAny::Wallet(_)) {
            return None;
        }

        let starting_balances = account.starting_balances();
        let mut funding = starting_balances.values().filter(|money| !money.is_zero());
        let target = funding.next()?.currency;
        if funding.next().is_some() {
            return None;
        }

        // Resolve every pair first so the flagged instruments do not depend on balance order
        let spot_pairs = self.spot_pairs(account.id().get_issuer(), target, equity);
        let holdings = equity
            .values()
            .filter(|money| !money.is_zero() && money.currency != target)
            .map(|money| Some((money, spot_pairs.get(&money.currency)?)))
            .collect::<Option<Vec<_>>>()?;
        let mut total = equity.get(&target)?.as_decimal();
        let mut is_priced = true;

        for (money, instrument_ids) in holdings {
            let side = if money.is_positive() {
                PositionSide::Long
            } else {
                PositionSide::Short
            };

            // Only the selected pair contributes to the snapshot's price metadata.
            if let Some((instrument_id, price)) = instrument_ids
                .iter()
                .find_map(|id| self.price_for_side(id, side).map(|price| (*id, price)))
            {
                price_keys.insert((instrument_id, side));
                let value = money.as_decimal().checked_mul(price.as_decimal())?;
                total = total.checked_add(value)?;
            } else {
                let instrument_id = *instrument_ids.first()?;
                price_keys.insert((instrument_id, side));
                unpriced
                    .entry(instrument_id.venue)
                    .or_default()
                    .insert(instrument_id);
                is_priced = false;
            }
        }

        if !is_priced {
            return None;
        }

        Money::from_decimal_native(total, target).ok()
    }

    /// Returns spot instruments into `quote` for each currency in `equity`, sorted by
    /// preference for the `account_venue`, then by instrument ID.
    fn spot_pairs(
        &self,
        account_venue: Venue,
        quote: Currency,
        equity: &IndexMap<Currency, Money>,
    ) -> AHashMap<Currency, Vec<InstrumentId>> {
        let cache = self.cache.borrow();
        let preference = |id: &InstrumentId| (id.venue != account_venue, *id);
        let mut spot_pairs: AHashMap<Currency, Vec<InstrumentId>> = AHashMap::new();

        for instrument_id in cache.instrument_ids(None) {
            let Some(instrument) = cache.instrument(instrument_id) else {
                continue;
            };

            if instrument.instrument_class() != InstrumentClass::Spot
                || instrument.quote_currency() != quote
            {
                continue;
            }

            if let Some(base) = instrument.base_currency()
                && equity.contains_key(&base)
            {
                spot_pairs.entry(base).or_default().push(*instrument_id);
            }
        }

        for instrument_ids in spot_pairs.values_mut() {
            instrument_ids.sort_unstable_by_key(preference);
        }

        spot_pairs
    }

    fn calculate_snapshot_equity(
        &self,
        account: &AccountAny,
        open_venues: &AHashSet<Venue>,
        unrealized: &IndexMap<Currency, Money>,
        snapshot_unpriced: &mut AHashMap<Venue, AHashSet<InstrumentId>>,
    ) -> Option<IndexMap<Currency, Money>> {
        let account_id = account.id();
        let mut equity: IndexMap<Currency, Money> = account.balances_total().into_iter().collect();

        // `account` carries no events, so the balance markers come from the cached account
        if self
            .cache
            .borrow()
            .account_ref(&account_id)
            .is_some_and(|account| account_reports_equity(&account))
        {
            return Some(equity);
        }

        let adds_unrealized = matches!(account, AccountAny::Margin(_))
            && !account.calculated_account_state()
            && !self
                .cache
                .borrow()
                .account_ref(&account_id)
                .is_some_and(|account| account_reports_cash(&account));

        if adds_unrealized {
            for value in unrealized.values() {
                checked_add_money_map(&mut equity, *value, "snapshot equity")?;
            }

            return Some(equity);
        }

        let mut margin_equity = matches!(account, AccountAny::Margin(_)).then(IndexMap::new);

        let variation_venues = match account {
            AccountAny::Margin(account) => account
                .option_variations()
                .map(|(id, _)| id.venue)
                .filter(|venue| !open_venues.contains(venue))
                .collect::<AHashSet<_>>(),
            _ => AHashSet::new(),
        };

        for venue in open_venues.iter().chain(&variation_venues) {
            let mut values = IndexMap::new();
            let venue_unpriced = snapshot_unpriced.entry(*venue).or_default();
            let mut coverage = MarkCoverage::default();

            match account {
                AccountAny::Margin(_) => {
                    self.accumulate_margin_equity(
                        *venue,
                        Some(&account_id),
                        margin_equity.as_mut().unwrap_or(&mut values),
                        venue_unpriced,
                    )?;
                }
                AccountAny::Cash(_) | AccountAny::Betting(_) | AccountAny::Wallet(_) => {
                    coverage = self.accumulate_mark_values(
                        *venue,
                        Some(&account_id),
                        &mut values,
                        venue_unpriced,
                        MarkValueMode::Equity,
                    )?;
                }
            }

            if margin_equity.is_none() {
                add_amounts(&mut equity, values, false, &coverage.exact)?;
            }
        }

        if let Some(mut values) = margin_equity {
            let cache = self.cache.borrow();
            if let Some(account) = cache.account_ref(&account_id) {
                add_accrued_balances(&account, &cache, &mut values)?;
            }

            add_amounts(&mut equity, values, true, &AHashSet::new())?;
        }

        Some(equity)
    }

    fn has_nonzero_realized_pnl(&self, venue: Venue, account_id: AccountId) -> bool {
        let cache = self.cache.borrow();
        cache
            .positions(Some(&venue), None, None, Some(&account_id), None)
            .iter()
            .any(|position| position.realized_pnl.is_some_and(|pnl| !pnl.is_zero()))
            || cache
                .position_snapshots(None, Some(&account_id))
                .iter()
                .any(|position| {
                    position.instrument_id.venue == venue
                        && position.realized_pnl.is_some_and(|pnl| !pnl.is_zero())
                })
    }

    /// Returns the recorded portfolio snapshots for the given account, in order of emission.
    ///
    /// With `equity_curve` enabled, snapshots are recorded at account registration, every
    /// UTC midnight including while flat, and shutdown. Setting `snapshot_interval_ms` adds
    /// fine-grained samples while the account holds an open position. The ring is bounded;
    /// long-lived live deployments should consume snapshots via the message bus instead of
    /// relying on this buffer. Cleared on [`Portfolio::reset`].
    #[must_use]
    pub fn snapshots(&self, account_id: &AccountId) -> Vec<PortfolioSnapshot> {
        self.inner
            .borrow()
            .portfolio_snapshots
            .get(account_id)
            .map_or_default(|ring| ring.iter().cloned().collect())
    }

    /// Returns the first error from a cash, betting, or wallet account rejecting a fill's
    /// balances, such as a balance that would become negative without borrowing.
    ///
    /// The fill's balances are not applied. Cleared on [`Portfolio::reset`].
    #[doc(hidden)]
    #[must_use]
    pub fn balance_error(&self) -> Option<String> {
        self.inner.borrow().balance_error.clone()
    }

    /// Records one final equity-curve sample for every registered account and stops its timer.
    ///
    /// Has no effect when `equity_curve` is disabled. Calling this method more than once
    /// before [`Portfolio::reset`] has no effect.
    pub fn finalize_equity_curve(&mut self) {
        if !self.config.equity_curve {
            return;
        }

        let account_ids = {
            let mut inner = self.inner.borrow_mut();
            if inner.equity_curve_finalized {
                return;
            }
            inner.equity_curve_finalized = true;
            inner
                .equity_curve_accounts
                .iter()
                .copied()
                .collect::<Vec<_>>()
        };
        let ts_event = self.clock.borrow().timestamp_ns();

        for account_id in account_ids {
            emit_snapshot(
                &self.cache,
                &self.clock,
                &self.inner,
                self.config,
                account_id,
                ts_event,
                false,
            );
            self.clock
                .borrow_mut()
                .cancel_timer(&equity_curve_timer_name(account_id));
        }
    }

    /// Returns the instruments currently flagged as unpriceable for the given venue and account.
    ///
    /// An entry is added the first time [`Portfolio::mark_values`] cannot value an open position
    /// because its price is missing or its notional is invalid (after also emitting a warn log),
    /// and removed once the instrument can be valued again so a subsequent drop re-warns.
    #[must_use]
    pub fn missing_price_instruments(
        &self,
        venue: &Venue,
        account_id: Option<&AccountId>,
    ) -> Vec<InstrumentId> {
        let inner = self.inner.borrow();
        let mut ids: Vec<InstrumentId> = [
            &inner.venues_missing_price,
            &inner.venues_missing_price_elsewhere,
        ]
        .into_iter()
        .filter_map(|tracked| tracked.get(venue))
        .flatten()
        .filter(|(owner, _)| account_id.is_none_or(|id| **owner == Some(*id)))
        .flat_map(|(_, ids)| ids.iter().copied())
        .collect::<AHashSet<_>>()
        .into_iter()
        .collect();
        // Sort so the public Vec is deterministic even though the underlying
        // tracking set is AHash-backed.
        ids.sort();
        ids
    }

    fn update_missing_price_state(
        &self,
        venue: Venue,
        account_id: Option<AccountId>,
        unpriced: &AHashSet<InstrumentId>,
    ) {
        self.warn_missing_prices(venue, unpriced);
        set_missing_prices(
            &mut self.inner.borrow_mut().venues_missing_price,
            venue,
            account_id,
            unpriced,
        );
    }

    // Warns once for each instrument which nothing under the venue tracks yet
    fn warn_missing_prices(&self, venue: Venue, unpriced: &AHashSet<InstrumentId>) {
        let inner = self.inner.borrow();
        let tracked: AHashSet<InstrumentId> = [
            &inner.venues_missing_price,
            &inner.venues_missing_price_elsewhere,
        ]
        .into_iter()
        .filter_map(|tracked| tracked.get(&venue))
        .flat_map(|observations| observations.values())
        .flatten()
        .copied()
        .collect();

        // Sort first so the warn-log sequence is deterministic across runs.
        let mut ids: Vec<InstrumentId> = unpriced.iter().copied().collect();
        ids.sort();
        for instrument_id in ids {
            if !tracked.contains(&instrument_id) {
                log::warn!(
                    "Cannot value open position {instrument_id}; ensure its notional inputs are \
                    valid and subscribe to quotes, trades, or bars for continuous mark-to-market \
                    equity"
                );
            }
        }
    }

    fn clear_missing_price_state(&self, venue: Venue, account_id: Option<AccountId>) {
        let mut inner = self.inner.borrow_mut();
        let Some(account_id) = account_id else {
            inner.venues_missing_price.remove(&venue);
            return;
        };
        let remove_venue = if let Some(observations) = inner.venues_missing_price.get_mut(&venue) {
            observations.remove(&Some(account_id));
            observations.is_empty()
        } else {
            false
        };

        if remove_venue {
            inner.venues_missing_price.remove(&venue);
        }
    }

    fn mark_values_with_mode(
        &self,
        venue: Venue,
        account_id: Option<&AccountId>,
        mode: MarkValueMode,
    ) -> IndexMap<Currency, Money> {
        let mut values: IndexMap<Currency, Decimal> = IndexMap::new();
        let mut unpriced: AHashSet<InstrumentId> = AHashSet::new();

        let Some(coverage) =
            self.accumulate_mark_values(venue, account_id, &mut values, &mut unpriced, mode)
        else {
            return IndexMap::new();
        };

        if coverage.has_positions {
            self.update_missing_price_state(venue, account_id.copied(), &unpriced);
        } else {
            self.clear_missing_price_state(venue, account_id.copied());
        }

        decimal_map_to_money(values, |amount, currency| coverage.money(amount, currency))
            .unwrap_or_default()
    }

    fn accumulate_margin_equity(
        &self,
        venue: Venue,
        account_id: Option<&AccountId>,
        values: &mut IndexMap<Currency, Decimal>,
        unpriced: &mut AHashSet<InstrumentId>,
    ) -> Option<bool> {
        let mut instrument_ids = IndexSet::new();
        let mut instrument_accounts_reported = IndexSet::new();
        let mut has_marks = false;

        let has_positions = {
            let cache = self.cache.borrow();
            let mut positions: Vec<_> = cache
                .iter_position_open_ids(Some(&venue), None, None, account_id)
                .map(|id| {
                    cache
                        .position(&id)
                        .expect("Open position is not in the cache")
                })
                .collect();

            positions.sort_unstable_by_key(|position| position.id);

            let reports_cash = scope_reports_cash(account_id, &cache);

            for position in &positions {
                if position_uses_option_variation(position, &cache)
                    || reports_cash && position_is_in_cash_balance(position, &cache)
                {
                    continue;
                }

                if position_uses_margin_mark(position, reports_cash, &cache) {
                    has_marks = true;
                } else if position.instrument_class.is_premium_based() {
                    instrument_accounts_reported
                        .insert((position.instrument_id, position.account_id));
                } else {
                    instrument_ids.insert(position.instrument_id);
                }
            }

            !positions.is_empty()
        };

        if has_marks {
            self.accumulate_mark_values(
                venue,
                account_id,
                values,
                unpriced,
                MarkValueMode::Margin,
            )?;
        }

        let instruments = instrument_ids
            .into_iter()
            .map(|id| (id, account_id.copied()))
            .chain(
                instrument_accounts_reported
                    .into_iter()
                    .map(|(id, account)| (id, Some(account))),
            );

        for (instrument_id, pnl_account_id) in instruments {
            let pnl =
                self.calculate_unrealized_pnl(&instrument_id, None, pnl_account_id.as_ref(), None);

            match pnl {
                Some(pnl) => {
                    checked_add_decimal_map(values, pnl.currency, pnl.as_decimal())?;
                }
                None => {
                    unpriced.insert(instrument_id);
                }
            }
        }

        Some(
            self.accumulate_option_variation(venue, account_id, values, unpriced)? || has_positions,
        )
    }

    fn accumulate_option_variation(
        &self,
        venue: Venue,
        account_id: Option<&AccountId>,
        values: &mut IndexMap<Currency, Decimal>,
        unpriced: &mut AHashSet<InstrumentId>,
    ) -> Option<bool> {
        let cache = self.cache.borrow();
        let mut accounts: Vec<_> = match account_id {
            Some(id) => cache.account_ref(id).into_iter().collect(),
            None => cache.accounts_all_refs().collect(),
        };

        accounts.sort_unstable_by_key(|account| account.id());

        let variations = accounts
            .iter()
            .filter_map(|account| match &**account {
                AccountAny::Margin(margin) if margin.calculate_account_state => Some(margin),
                _ => None,
            })
            .flat_map(|account| {
                account
                    .option_variations()
                    .filter(move |(id, _)| id.venue == venue)
                    .map(|(id, variation)| (account.id, id, variation))
            });

        let mut has_variation = false;

        for (owner, instrument_id, variation) in variations {
            let Some(instrument) = cache.instrument(&instrument_id) else {
                unpriced.insert(instrument_id);
                has_variation = true;
                continue;
            };

            let positions =
                cache.positions_open(None, Some(&instrument_id), None, Some(&owner), None);

            let pnl = variation
                .pending_equity(instrument, positions.iter().map(|p| &**p), |p| {
                    self.get_price(p)
                })
                .inspect_err(|e| {
                    log::error!("Cannot value option variation for {instrument_id}: {e}");
                })
                .ok()
                .flatten();

            match pnl {
                Some(pnl) if !pnl.is_zero() => {
                    checked_add_decimal_map(values, pnl.currency, pnl.as_decimal())?;
                    has_variation = true;
                }
                Some(_) => (),
                None => {
                    unpriced.insert(instrument_id);
                    has_variation = true;
                }
            }
        }

        Some(has_variation)
    }

    // A flat venue clears the tracker. Overflow invalidates the valuation instead.
    fn accumulate_mark_values(
        &self,
        venue: Venue,
        account_id: Option<&AccountId>,
        values: &mut IndexMap<Currency, Decimal>,
        unpriced: &mut AHashSet<InstrumentId>,
        mode: MarkValueMode,
    ) -> Option<MarkCoverage> {
        let cache = self.cache.borrow();
        let mut positions = cache.positions_open(Some(&venue), None, None, account_id, None);
        if positions.is_empty() {
            return Some(MarkCoverage::default());
        }

        let mut coverage = MarkCoverage {
            has_positions: true,
            exact: AHashSet::new(),
        };
        let valuation_account = account_id.map_or_else(
            || {
                cache
                    .account_for_venue(&venue)
                    .or_else(|| positions.first().and_then(|p| cache.account(&p.account_id)))
            },
            |id| cache.account(id),
        );

        let equity_account_id = if mode == MarkValueMode::Equity {
            valuation_account.as_ref().map(|a| a.id())
        } else {
            None
        };
        let mut xrate_cache: AHashMap<Currency, Option<Decimal>> = AHashMap::new();

        let reports_cash = scope_reports_cash(account_id, &cache);
        positions.retain(|p| {
            mode != MarkValueMode::Margin || position_uses_margin_mark(p, reports_cash, &cache)
        });

        for position in positions {
            let sign = match position.side {
                PositionSide::Long => Decimal::ONE,
                PositionSide::Short => Decimal::NEGATIVE_ONE,
                PositionSide::Flat => continue,
            };

            let instrument = match cache.instrument(&position.instrument_id) {
                Some(i) => i,
                None => {
                    unpriced.insert(position.instrument_id);
                    continue;
                }
            };

            let position_account = cache.account(&position.account_id);

            if mode == MarkValueMode::Equity
                && equity_account_id == Some(position.account_id)
                && let Some(account) = position_account.as_ref()
                && account.base_currency().is_none()
                && matches!(&**account, AccountAny::Cash(_) | AccountAny::Wallet(_))
            {
                // A delivered commodity can be held in the account without being an FX base.
                let credited_asset = match (&**account, instrument) {
                    (AccountAny::Cash(cash), InstrumentAny::Commodity(_)) => {
                        let Ok(asset) = cash.cash_asset(instrument) else {
                            unpriced.insert(position.instrument_id);
                            continue;
                        };
                        asset
                    }
                    _ => position.base_currency,
                };

                if credited_asset.is_some_and(|asset| {
                    position.settlement_currency != asset && account.balances().contains_key(&asset)
                }) {
                    continue;
                }
            }

            let notional = if position.instrument_class == InstrumentClass::Bond {
                let Some(value) = position_account
                    .as_ref()
                    .and_then(|account| self.reported_bond(account, &position))
                    .and_then(ReportedBondValuation::market_value)
                else {
                    unpriced.insert(position.instrument_id);
                    continue;
                };
                value
            } else {
                let price = match self.get_price(&position) {
                    Some(p) => p,
                    None => {
                        unpriced.insert(position.instrument_id);
                        continue;
                    }
                };

                match position.try_notional_value(price) {
                    Ok(notional) => notional,
                    Err(e) => {
                        log::error!(
                            "Cannot calculate mark value: invalid notional value for {}: {e}",
                            position.instrument_id
                        );
                        unpriced.insert(position.instrument_id);
                        continue;
                    }
                }
            };
            let cost_currency = notional.currency;

            let conversion = valuation_account.as_ref().and_then(|account| {
                self.conversion_base_currency(account)
                    .map(|currency| (account, currency))
            });

            let (xrate, currency) = if let Some((account, base_currency)) = conversion {
                let xrate_opt = *xrate_cache.entry(cost_currency).or_insert_with(|| {
                    self.calculate_xrate_to_base(instrument, account, cost_currency)
                });
                let xrate = match xrate_opt {
                    Some(x) => x,
                    None => {
                        unpriced.insert(position.instrument_id);
                        continue;
                    }
                };
                (xrate, base_currency)
            } else {
                (Decimal::ONE, cost_currency)
            };

            if position.instrument_class == InstrumentClass::Bond && currency == cost_currency {
                coverage.exact.insert(currency);
            }

            // Sum exact Decimals; the caller rounds once so sub-precision positions survive
            let Some(value) = notional.as_decimal().checked_mul(xrate) else {
                log::error!(
                    "Cannot convert mark value for {} to {currency}: Decimal overflow",
                    position.instrument_id
                );
                return None;
            };

            checked_add_decimal_map(values, currency, value * sign)?;
        }

        Some(coverage)
    }

    #[must_use]
    pub fn net_exposure(
        &self,
        instrument_id: &InstrumentId,
        price: Option<Price>,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Money> {
        if let Some(ids) = self.dated_accounts(instrument_id.venue, account_id) {
            // An isolated price cannot replace dated FX, settlement and accrual evidence.
            if price.is_some() {
                return None;
            }
            return self.dated_value(
                &ids,
                Some(*instrument_id),
                target_currency,
                DatedMetric::Exposure,
            );
        }

        let cache = self.cache.borrow();

        let instrument = if let Some(instrument) = cache.instrument(instrument_id) {
            instrument
        } else {
            log::error!("Cannot calculate net exposure: no instrument for {instrument_id}");
            return None;
        };

        if let Some(account_id) = account_id
            && cache.account(account_id).is_none()
        {
            log::error!("Cannot calculate net exposure: no account for {account_id}");
            return None;
        }

        let positions_open =
            cache.positions_open(None, Some(instrument_id), None, account_id, None);

        if positions_open.is_empty() {
            return Some(Money::zero(
                target_currency.unwrap_or_else(|| instrument.cost_currency()),
            ));
        }

        if instrument.instrument_class() == InstrumentClass::Bond {
            if price.is_some() || target_currency.is_some_and(|c| c != instrument.cost_currency()) {
                return None;
            }
            let mut total = Money::zero(instrument.cost_currency());

            for position in &positions_open {
                let account = cache.account(&position.account_id)?;
                let value = self.reported_bond(&account, position)?.market_value()?;
                total = checked_add_money(total, value, "bond exposure")?;
            }
            return Some(total);
        }

        let mut net_exposure = Decimal::ZERO;
        let mut output_currency = target_currency;
        let mut native_currency: Option<Currency> = None;

        for position in &positions_open {
            if !self.position_visible(instrument, position) {
                return None;
            }

            let sign = match position.side {
                PositionSide::Long => Decimal::ONE,
                PositionSide::Short => Decimal::NEGATIVE_ONE,
                PositionSide::Flat => {
                    log::error!(
                        "Cannot calculate net exposure: position is flat for {}",
                        position.instrument_id
                    );
                    continue; // Nothing to calculate
                }
            };

            // Get account for THIS position
            let account = if let Some(account) = cache.account(&position.account_id) {
                account
            } else if account_id.is_none()
                && let Some(account) = cache.account_for_venue(&instrument.id().venue)
            {
                account
            } else {
                log::error!(
                    "Cannot calculate net exposure: no account for {}",
                    position.account_id
                );
                return None;
            };

            let base_currency = self.conversion_base_currency(&account);

            // Validate consistent base currency across accounts when the caller did not select a
            // target. An explicit target provides the common aggregation currency instead.
            if target_currency.is_none()
                && let Some(base) = base_currency
            {
                match output_currency {
                    None => {
                        output_currency = Some(base);
                    }
                    Some(first) if first != base => {
                        log::error!(
                            "Cannot calculate net exposure: accounts have different base \
                            currencies ({first} vs {base}); multi-account aggregation requires \
                            consistent base currencies"
                        );
                        return None;
                    }
                    _ => {}
                }
            }

            let price = price.or_else(|| self.price_for_side(instrument_id, position.side))?;
            let notional_value = match position.try_notional_value(price) {
                Ok(notional) => notional,
                Err(e) => {
                    log::error!(
                        "Cannot calculate net exposure: invalid notional value for {}: {e}",
                        position.instrument_id
                    );
                    return None;
                }
            };
            let source_currency = notional_value.currency;

            if target_currency.is_some() {
                match native_currency {
                    None => native_currency = Some(source_currency),
                    Some(first) if first != source_currency => {
                        log::error!(
                            "Cannot calculate net exposure: positions have different cost \
                            currencies ({first} vs {source_currency})"
                        );
                        return None;
                    }
                    _ => {}
                }

                let Some(signed) = notional_value.as_decimal().checked_mul(sign) else {
                    log::error!("Cannot calculate net exposure: signed notional overflow");
                    return None;
                };
                let Some(updated) = net_exposure.checked_add(signed) else {
                    log::error!("Cannot calculate net exposure: total overflow");
                    return None;
                };
                net_exposure = updated;
                continue;
            }

            if base_currency.is_none() {
                match output_currency {
                    None => output_currency = Some(source_currency),
                    Some(first) if first != source_currency => {
                        log::error!(
                            "Cannot calculate net exposure: positions have different cost \
                            currencies ({first} vs {source_currency})"
                        );
                        return None;
                    }
                    _ => {}
                }
            }

            let xrate = self.calculate_xrate_to_base(instrument, &account, source_currency);
            let xrate = if let Some(xrate) = xrate {
                xrate
            } else {
                log::error!(
                    "Cannot calculate net exposures: insufficient data for {}/{:?}",
                    source_currency,
                    account.base_currency()
                );
                return None;
            };

            let Some(converted) = notional_value.as_decimal().checked_mul(xrate) else {
                log::error!("Cannot calculate net exposure: currency conversion overflow");
                return None;
            };
            let Some(signed) = converted.checked_mul(sign) else {
                log::error!("Cannot calculate net exposure: signed notional overflow");
                return None;
            };
            let Some(updated) = net_exposure.checked_add(signed) else {
                log::error!("Cannot calculate net exposure: total overflow");
                return None;
            };
            net_exposure = updated;
        }

        // Net exposure is reported as a magnitude once opposing sides are netted
        let mut net_exposure = if net_exposure.is_sign_negative() {
            let Some(value) = net_exposure.checked_mul(Decimal::NEGATIVE_ONE) else {
                log::error!("Cannot calculate net exposure: absolute value overflow");
                return None;
            };
            value
        } else {
            net_exposure
        };

        if let Some(target_currency) = target_currency {
            if net_exposure == Decimal::ZERO {
                return Some(Money::zero(target_currency));
            }

            let source_currency = native_currency.unwrap_or_else(|| instrument.cost_currency());
            let Some(xrate) = self.calculate_xrate(
                instrument.id().venue,
                source_currency,
                target_currency,
                false,
            ) else {
                log::error!(
                    "Cannot calculate net exposure: insufficient data for {source_currency}/{target_currency}"
                );
                return None;
            };
            let Some(converted) = net_exposure.checked_mul(xrate) else {
                log::error!("Cannot calculate net exposure: currency conversion overflow");
                return None;
            };
            net_exposure = converted.round_dp(u32::from(target_currency.precision));
        }

        let output_currency = output_currency.unwrap_or_else(|| instrument.cost_currency());
        match Money::from_decimal(net_exposure, output_currency) {
            Ok(money) => Some(money),
            Err(e) => {
                log::error!("Cannot calculate net exposure: {e}");
                None
            }
        }
    }

    /// Share a registered simulation route's pricing source with strategy readers.
    /// Dropping the route also disables future previews.
    pub fn bind_bond_order_evidence(
        &self,
        account: AccountId,
        instrument: InstrumentId,
        strategy: StrategyId,
        source: &Rc<dyn BondStrategyEvidence>,
    ) {
        self.bind_bond_limit_pricing(
            account,
            instrument,
            strategy,
            source,
            |provider, id, price, _, at| provider.limit_terms(id, price, at),
        );
    }

    /// Bind read-only quantity-aware pricing to the lifetime of a simulation route.
    /// The callback must use only terms visible at the supplied portfolio time.
    pub fn bind_bond_limit_pricing<T: ?Sized + 'static>(
        &self,
        account: AccountId,
        instrument: InstrumentId,
        strategy: StrategyId,
        source: &Rc<T>,
        terms: BondLimitTerms<T>,
    ) {
        let source = Rc::downgrade(source);
        let price: BondEvidence = Rc::new(move |bond, side, quantity, limit, now| {
            let provider = source.upgrade()?;
            let (book, quote, fee) =
                terms(&provider, instrument, limit, quantity.as_decimal(), now).ok()?;
            if quote.trade_at != now
                || quote.clean_percent != limit.as_decimal()
                || quote.settlement_at <= now
                || bond.ts_init() > now
            {
                return None;
            }
            let cost = bond
                .order_economics(book, &quote, side, quantity.as_decimal(), fee)
                .ok()?;
            Some(BondOrderRequirements {
                currency: fee.currency,
                settlement_ns: quote.settlement_at.as_u64(),
                clean_nanos: cost.consideration.clean.amount_nanos,
                accrued_nanos: cost.consideration.accrued.amount_nanos,
                dirty_nanos: cost.consideration.dirty().ok()?.amount_nanos,
                fee_bound_nanos: fee.amount_nanos,
                cash_required_nanos: cost.cash_required.amount_nanos,
                title_required: cost.title_required,
            })
        });
        self.inner
            .borrow_mut()
            .bond_evidence
            .insert((account, instrument, strategy), price);
    }

    /// Price a clean-percentage limit on the portfolio clock using the same
    /// settlement terms and fee bound as the registered simulation route.
    /// Returns None without applicable evidence. Does not check liquidity,
    /// authorize an order or change wallet reservations.
    #[must_use]
    pub fn bond_order_requirements(
        &self,
        instrument_id: InstrumentId,
        account_id: AccountId,
        strategy_id: StrategyId,
        side: OrderSide,
        quantity: Quantity,
        limit: Price,
    ) -> Option<BondOrderRequirements> {
        let source = self
            .inner
            .try_borrow()
            .ok()?
            .bond_evidence
            .get(&(account_id, instrument_id, strategy_id))
            .cloned()?;
        let now = self.clock.try_borrow().ok()?.timestamp_ns();
        let cache = self.cache.try_borrow().ok()?;
        let InstrumentAny::Bond(bond) = cache.instrument(&instrument_id)? else {
            return None;
        };
        bond.validate_observation_size(quantity).ok()?;
        bond.validate_observation_price(limit).ok()?;
        source(bond, side, quantity, limit, now)
    }

    /// Track a bound simulated bond wallet through order and settlement transitions.
    /// The cache holds only weak references to the portfolio and clock.
    ///
    /// # Errors
    /// Returns an error if registration, ownership or opening quantities are invalid.
    pub fn bind_sandbox_bond_positions(&self, account: AccountId) -> anyhow::Result<()> {
        let state = Rc::downgrade(&self.inner);
        let clock = Rc::downgrade(&self.clock);
        self.cache.try_borrow_mut()?.bind_sandbox_bond_positions(
            account,
            Box::new(move |cache, ledger, phase| {
                let inner = state
                    .upgrade()
                    .ok_or_else(|| anyhow::anyhow!("sandbox bond portfolio unavailable"))?;
                let clock = clock
                    .upgrade()
                    .ok_or_else(|| anyhow::anyhow!("sandbox bond clock unavailable"))?;
                let now = clock.try_borrow()?.timestamp_ns();
                let venue = cache
                    .sandbox_bond_venue(account)
                    .ok_or_else(|| anyhow::anyhow!("sandbox bond venue unavailable"))?;
                let mut state = inner.try_borrow_mut()?;
                anyhow::ensure!(
                    state.owns_bond_positions(account) && ledger.scope().environment == "sandbox",
                    "sandbox bond portfolio not registered"
                );
                Self::sync_position_quantities(
                    &mut state, cache, account, venue, ledger, now, phase,
                )
            }),
        )
    }

    /// Update trade-date net quantities from an acknowledged mixed or isolated bond account.
    /// Pending bond trades affect exposure until title moves at settlement.
    /// The financial ledger remains the sole writer of balances and collateral.
    ///
    /// # Errors
    /// Returns an error if scope, clock, instrument ownership or quantities are invalid.
    pub fn sync_mixed_positions(
        &self,
        account: AccountId,
        projection: &FinancialProjection,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            projection.scope().environment == "backtest",
            "invalid mixed position scope or clock"
        );
        let now = self.clock.try_borrow()?.timestamp_ns();
        let cache = self.cache.try_borrow()?;
        let mut state = self.inner.try_borrow_mut()?;
        Self::sync_position_quantities(
            &mut state,
            &cache,
            account,
            account.get_issuer(),
            projection,
            now,
            BondPositionSyncPhase::Publish,
        )
    }

    fn sync_position_quantities(
        state: &mut PortfolioState,
        cache: &Cache,
        account: AccountId,
        venue: Venue,
        projection: &FinancialProjection,
        now: UnixNanos,
        phase: BondPositionSyncPhase,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            projection.scope().account == account.to_string()
                && projection.cash_authority() == CashAuthority::Calculated
                && projection.last_effective().is_none_or(|at| at <= now),
            "invalid mixed position scope or clock"
        );
        let mut next = IndexMap::new();
        let available = DatedPositions::from_projection(cache, account, projection)?;
        let settled = projection
            .positions()
            .map(|(_, p)| (p.instrument(), p.quantity()));
        let pending = projection
            .pending_bond_fills()
            .map(|fill| (fill.quote.instrument, fill.delta));

        for (instrument, quantity) in settled.chain(pending) {
            anyhow::ensure!(instrument.venue == venue, "mixed position venue mismatch");
            let total = next.entry(instrument).or_insert(Decimal::ZERO);
            *total = total
                .checked_add(quantity)
                .ok_or_else(|| anyhow::anyhow!("mixed net position overflow"))?;
        }
        anyhow::ensure!(
            (state.mixed_snapshot_accounts.contains(&account)
                || (state.owns_bond_positions(account)
                    && projection.is_single_currency_bond_book(Currency::RUB())))
                && state.mixed_position_revisions.get(&account).is_none_or(
                    |(dataset, revision)| {
                        *dataset == projection.scope().dataset && *revision < projection.revision()
                    }
                ),
            "mixed position ownership or revision mismatch"
        );
        anyhow::ensure!(
            cache
                .positions_open(None, None, None, Some(&account), None)
                .is_empty(),
            "mixed account already has native positions"
        );
        next.retain(|_, quantity| !quantity.is_zero());
        let mut affected: IndexSet<_> = next.keys().copied().collect();
        if let Some(prior) = state.mixed_net_positions.get(&account) {
            affected.extend(prior.keys().copied());
        }

        // Stage every aggregate before advancing the account revision. A single
        // overflow must leave all previously published quantities intact.
        let mut books: IndexMap<_, _> = state
            .mixed_net_positions
            .iter()
            .map(|(id, book)| (*id, book))
            .collect();
        books.insert(account, &next);
        let mut totals = IndexMap::new();

        for instrument in affected {
            let mut total = books
                .values()
                .filter_map(|book| book.get(&instrument))
                .try_fold(Decimal::ZERO, |sum, quantity| sum.checked_add(*quantity))
                .ok_or_else(|| anyhow::anyhow!("mixed net position overflow"))?;

            for position in cache.positions_open(None, Some(&instrument), None, None, None) {
                state.check_native_position(&position)?;
                total = total
                    .checked_add(position.signed_decimal_qty())
                    .ok_or_else(|| anyhow::anyhow!("net position exceeds Decimal bounds"))?;
            }
            totals.insert(instrument, total);
        }

        if phase == BondPositionSyncPhase::Validate {
            return Ok(());
        }
        state.mixed_position_revisions.insert(
            account,
            (projection.scope().dataset.clone(), projection.revision()),
        );
        state.mixed_net_positions.insert(account, next);
        state.dated_positions.insert(account, available);

        for (instrument, quantity) in totals {
            if quantity.is_zero() {
                state.net_positions.swap_remove(&instrument);
            } else {
                state.net_positions.insert(instrument, quantity);
            }
        }
        Ok(())
    }

    /// Settled bond units free of issuer commitments and sale reservations.
    /// Returns zero for absent holdings on a synchronized dated account and
    /// `None` if no financial ledger has published quantities for that account.
    /// The order must still pass position-specific admission checks.
    #[must_use]
    pub fn available_bond_quantity(
        &self,
        instrument_id: &InstrumentId,
        account_id: &AccountId,
    ) -> Option<Decimal> {
        self.inner
            .borrow()
            .dated_positions
            .get(account_id)
            .map(|holdings| {
                holdings
                    .totals
                    .get(instrument_id)
                    .copied()
                    .unwrap_or(Decimal::ZERO)
            })
    }

    /// Return signed trade-date quantities by account, instrument and native position
    /// for a strategy. Includes pending bond trades, excludes imported balances with
    /// no matching native fill. These quantities are not available title.
    #[must_use]
    pub fn dated_positions(
        &self,
        strategy_id: &StrategyId,
    ) -> Vec<(AccountId, InstrumentId, PositionId, Decimal)> {
        let state = self.inner.borrow();
        let mut positions = Vec::new();

        for (account, book) in &state.dated_positions {
            for ((owner, instrument, position), units) in &book.open {
                if owner == strategy_id {
                    positions.push((*account, *instrument, *position, *units));
                }
            }
        }
        positions.sort_unstable();
        positions
    }

    /// Return settled native bond cycles and available units for a strategy,
    /// ordered by position ID. Cycles with active orders or unsettled fills
    /// cannot take another reservation. For broker cash accounts the latest
    /// reconciliation must cover the native opening and the last position fill.
    /// Returns `None` when the required ownership or settlement evidence is missing.
    #[must_use]
    pub fn closable_bond_positions(
        &self,
        instrument_id: &InstrumentId,
        account_id: &AccountId,
        strategy_id: &StrategyId,
    ) -> Option<Vec<(PositionId, Decimal)>> {
        let state = self.inner.borrow();
        let Some(holdings) = state.dated_positions.get(account_id) else {
            return self
                .reported_bond_exit(*instrument_id, *account_id, *strategy_id)
                .map(|row| vec![row]);
        };
        let cycles = &holdings.cycles;
        Some(
            cycles
                .iter()
                .filter(|((instrument, strategy, _), _)| {
                    instrument == instrument_id && strategy == strategy_id
                })
                .map(|((_, _, position), quantity)| (*position, *quantity))
                .collect(),
        )
    }

    // A broker statement reports one aggregate quantity for the issue. Never
    // attribute that quantity to one of several independent position cycles.
    fn reported_bond_exit(
        &self,
        instrument: InstrumentId,
        account: AccountId,
        strategy: StrategyId,
    ) -> Option<(PositionId, Decimal)> {
        let cache = self.cache.borrow();
        let wallet = cache.account(&account)?;
        let positions = cache.positions_open(None, Some(&instrument), None, Some(&account), None);
        let [position] = positions.as_slice() else {
            return None;
        };
        let client = cache.client_id(&position.opening_order_id)?;
        let first = position.events.first()?;
        let current = self.reported_bond(&wallet, position)?;
        let now = self.clock.borrow().timestamp_ns();
        let InstrumentAny::Bond(bond) = cache.instrument(&instrument)? else {
            return None;
        };

        if strategy.is_external()
            || position.strategy_id != strategy
            || position.id != netting_position_id(instrument, strategy)
            || cache.resolve_oms_type(strategy, Some(*client)) != OmsType::Netting
            || cache.reported_bond_account(client) != Some(&account)
            || cache.account_id_for_client(client) != Some(&account)
            || !matches!(&*wallet, AccountAny::Cash(cash) if !cash.allow_borrowing)
        {
            return None;
        }

        if first.order_side != OrderSide::Buy
            || first.client_order_id != position.opening_order_id
            || !reported_bond_fills_match(&cache, position)
        {
            return None;
        }

        if current.quantity <= Decimal::ZERO
            || wallet.events_ref().last()?.ts_init > now
            || current.currency != bond.currency()
            || now > current.valid_until
            || bond.ts_init() > now
            || bond
                .activation_ns()
                .is_none_or(|start| start > current.observed_at)
            || bond.maturity_at().is_some_and(|end| now >= end)
        {
            return None;
        }

        // A dispatched order can still lack an account and a position ID
        // until its first acknowledgement. Check the execution client too.
        if cache.has_orders_open(None, Some(&instrument), None, Some(&account), None)
            || cache.has_orders_inflight(None, Some(&instrument), None, Some(&account), None)
            || cache
                .iter_client_order_ids(None, Some(&instrument), None, None)
                .any(|id| {
                    cache.is_order_dispatched(&id)
                        && cache.client_id(&id).is_none_or(|owner| {
                            owner == client || cache.account_id_for_client(owner) == Some(&account)
                        })
                })
        {
            return None;
        }
        Some((position.id, current.quantity))
    }

    /// Return the signed trade-date quantity, optionally restricted to one account.
    ///
    /// # Errors
    /// Returns an error if combining positions exceeds decimal bounds.
    pub fn net_position_for_account(
        &self,
        instrument_id: &InstrumentId,
        account_id: Option<&AccountId>,
    ) -> anyhow::Result<Decimal> {
        let state = self.inner.borrow();
        let mixed = state.mixed_quantity(instrument_id, account_id)?;
        self.cache
            .borrow()
            .positions_open(None, Some(instrument_id), None, account_id, None)
            .iter()
            .try_fold(mixed, |total, position| {
                state.check_native_position(position)?;
                total
                    .checked_add(position.signed_decimal_qty())
                    .ok_or_else(|| anyhow::anyhow!("net position exceeds Decimal bounds"))
            })
    }

    /// Return whether all instrument nets in the selected accounts are zero.
    ///
    /// # Errors
    /// Returns an error if combining positions exceeds decimal bounds.
    pub fn is_completely_net_flat_for_account(
        &self,
        account_id: Option<&AccountId>,
    ) -> anyhow::Result<bool> {
        let cache = self.cache.borrow();
        let state = self.inner.borrow();
        let mut nets = IndexMap::new();

        for (id, positions) in &state.mixed_net_positions {
            if account_id.is_some_and(|filter| filter != id) {
                continue;
            }

            for (instrument, quantity) in positions {
                let total = nets.entry(*instrument).or_insert(Decimal::ZERO);
                *total = total
                    .checked_add(*quantity)
                    .ok_or_else(|| anyhow::anyhow!("mixed net position overflow"))?;
            }
        }

        for position in cache.positions_open(None, None, None, account_id, None) {
            state.check_native_position(&position)?;
            let total = nets.entry(position.instrument_id).or_insert(Decimal::ZERO);
            *total = total
                .checked_add(position.signed_decimal_qty())
                .ok_or_else(|| anyhow::anyhow!("net position exceeds Decimal bounds"))?;
        }
        Ok(nets.values().all(Decimal::is_zero))
    }

    #[must_use]
    pub fn net_position(&self, instrument_id: &InstrumentId) -> Decimal {
        self.inner
            .borrow()
            .net_positions
            .get(instrument_id)
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    #[must_use]
    pub fn is_net_long(&self, instrument_id: &InstrumentId) -> bool {
        self.net_position(instrument_id) > Decimal::ZERO
    }

    #[must_use]
    pub fn is_net_short(&self, instrument_id: &InstrumentId) -> bool {
        self.net_position(instrument_id) < Decimal::ZERO
    }

    #[must_use]
    pub fn is_net_flat(&self, instrument_id: &InstrumentId) -> bool {
        self.net_position(instrument_id) == Decimal::ZERO
    }

    #[must_use]
    pub fn is_completely_net_flat(&self) -> bool {
        for net_position in self.inner.borrow().net_positions.values() {
            if *net_position != Decimal::ZERO {
                return false;
            }
        }
        true
    }

    /// Rebuilds local reservations and position state after loading the execution cache.
    ///
    /// Position valuations may still need fresh prices. Open order reservations must be
    /// available before a strategy can rely on the free balance.
    ///
    /// # Errors
    ///
    /// Returns an error if order reservations are incomplete or a cache update fails.
    pub fn restore_from_cache(&mut self) -> anyhow::Result<()> {
        self.try_initialize_orders()?;
        anyhow::ensure!(
            self.is_initialized(),
            "Failed to restore open order reservations"
        );
        self.try_initialize_positions()?;
        self.initialize_wallet_orders()
    }

    /// Initializes account margin based on existing open orders.
    ///
    /// Cash and margin accounts with `calculate_account_state` disabled retain reported balances
    /// and reservations.
    ///
    /// # Panics
    ///
    /// Panics if updating the cache with a mutated account fails.
    pub fn initialize_orders(&mut self) {
        self.try_initialize_orders()
            .expect("Failed to update cached account");
    }

    fn try_initialize_orders(&self) -> anyhow::Result<()> {
        let mut initialized = true;
        let orders_and_instruments = {
            let cache = self.cache.borrow();

            let mut instruments_with_orders = Vec::new();

            // Ordered so margin recalculation materializes any unreported balance currency
            // in a stable sequence; the account balance map preserves insertion order.
            let instruments: BTreeSet<_> = cache
                .iter_client_order_ids_open(None, None, None, None)
                .filter_map(|client_order_id| cache.order(&client_order_id))
                .map(|order| order.instrument_id())
                .collect();

            for instrument_id in instruments {
                let Some(instrument) = cache.instrument(&instrument_id) else {
                    log::error!(
                        "Cannot update initial (order) margin: no instrument found for {instrument_id}"
                    );
                    self.inner.borrow_mut().pending_calcs.insert(instrument_id);
                    initialized = false;
                    continue;
                };

                let orders = cache
                    .orders_open(None, Some(&instrument_id), None, None, None)
                    .into_iter()
                    .map(|order| order.clone())
                    .collect::<Vec<OrderAny>>();
                instruments_with_orders.push((instrument.clone(), orders));
            }
            instruments_with_orders
        };

        for (instrument, orders_open) in &orders_and_instruments {
            let mut by_account: IndexMap<Option<AccountId>, Vec<&OrderAny>> = IndexMap::new();
            for order in orders_open {
                by_account
                    .entry(order.account_id())
                    .or_default()
                    .push(order);
            }

            for (account_id, orders) in by_account {
                let account = {
                    let cache = self.cache.borrow();

                    match resolve_account_for_instrument(
                        &cache,
                        &instrument.id(),
                        account_id.as_ref(),
                    ) {
                        Some(account)
                            if matches!(&*account, AccountAny::Cash(_) | AccountAny::Margin(_))
                                && !account.calculated_account_state() =>
                        {
                            continue;
                        }
                        Some(account) => account.cloned(),
                        None => {
                            log::error!(
                                "Cannot update initial (order) margin: no account registered for {}",
                                instrument.id().venue
                            );
                            self.inner
                                .borrow_mut()
                                .pending_calcs
                                .insert(instrument.id());
                            initialized = false;
                            continue;
                        }
                    }
                };

                let result = self.inner.borrow_mut().accounts.update_orders(
                    &account,
                    instrument,
                    &orders,
                    self.clock.borrow().timestamp_ns(),
                );

                match result {
                    Some((updated_account, _)) => {
                        self.cache.borrow_mut().update_account(&updated_account)?;
                    }
                    None => {
                        self.inner
                            .borrow_mut()
                            .pending_calcs
                            .insert(instrument.id());
                        initialized = false;
                    }
                }
            }
        }

        let total_orders = orders_and_instruments
            .into_iter()
            .map(|(_, orders)| orders.len())
            .sum::<usize>();

        log::info!(
            color = if total_orders > 0 { LogColor::Blue as u8 } else { LogColor::Normal as u8 };
            "Initialized {} open order{}",
            total_orders,
            if total_orders == 1 { "" } else { "s" }
        );

        self.inner.borrow_mut().initialized = initialized;
        Ok(())
    }

    /// Rebuilds Wallet account reservations from locally active orders.
    ///
    /// This runs independently of venue reconciliation because Wallet reservations are transient
    /// and must be reconstructed after every cache restore.
    ///
    /// # Errors
    ///
    /// Returns an error if an active Wallet order cannot be resolved to an instrument or its debit
    /// reservation cannot be reconstructed exactly.
    pub fn initialize_wallet_orders(&mut self) -> anyhow::Result<()> {
        let grouped_orders = {
            let cache = self.cache.borrow();
            let mut client_order_ids = BTreeSet::new();
            client_order_ids.extend(cache.iter_client_order_ids_open(None, None, None, None));
            client_order_ids.extend(cache.iter_client_order_ids_inflight(None, None, None, None));

            let mut grouped: IndexMap<(AccountId, InstrumentId), Vec<OrderAny>> = IndexMap::new();

            for client_order_id in client_order_ids {
                let Some(order) = cache.order(&client_order_id) else {
                    continue;
                };

                if !wallet_order_reserves_balance(&order) {
                    continue;
                }

                let Some(account) = resolve_account_for_instrument(
                    &cache,
                    &order.instrument_id(),
                    order.account_id().as_ref(),
                ) else {
                    continue;
                };

                if !matches!(&*account, AccountAny::Wallet(_)) {
                    continue;
                }

                if cache.instrument(&order.instrument_id()).is_none() {
                    anyhow::bail!(
                        "cannot rebuild Wallet reservations: no instrument found for {}",
                        order.instrument_id()
                    );
                }

                grouped
                    .entry((account.id(), order.instrument_id()))
                    .or_default()
                    .push((*order).clone());
            }
            grouped
        };

        let total_orders = grouped_orders.values().map(Vec::len).sum::<usize>();
        for ((account_id, instrument_id), orders) in grouped_orders {
            let (account, instrument) = {
                let cache = self.cache.borrow();
                let account = cache.account_owned(&account_id).ok_or_else(|| {
                    anyhow::anyhow!(
                        "cannot rebuild Wallet reservations: account {account_id} not found"
                    )
                })?;
                let instrument = cache.instrument(&instrument_id).cloned().ok_or_else(|| {
                    anyhow::anyhow!(
                        "cannot rebuild Wallet reservations: instrument {instrument_id} not found"
                    )
                })?;
                (account, instrument)
            };
            let order_refs = orders.iter().collect::<Vec<_>>();
            let Some((updated_account, _)) = self.inner.borrow().accounts.update_orders(
                &account,
                &instrument,
                &order_refs,
                self.clock.borrow().timestamp_ns(),
            ) else {
                anyhow::bail!(
                    "cannot rebuild Wallet reservations for account {account_id} and instrument {instrument_id}"
                );
            };
            self.cache.borrow_mut().update_account(&updated_account)?;
        }

        log::info!(
            color = if total_orders > 0 { LogColor::Blue as u8 } else { LogColor::Normal as u8 };
            "Initialized {} Wallet reservation{}",
            total_orders,
            if total_orders == 1 { "" } else { "s" }
        );
        Ok(())
    }

    /// Initializes net positions, PnL, and calculated position margin.
    ///
    /// Margin accounts with `calculate_account_state` disabled retain reported balances and margins.
    ///
    /// # Panics
    ///
    /// Panics if calculation of PnL or updating the cache with a mutated account fails.
    pub fn initialize_positions(&mut self) {
        self.try_initialize_positions()
            .expect("Failed to update cached account");
    }

    fn try_initialize_positions(&self) -> anyhow::Result<()> {
        {
            let cache = self.cache.borrow();
            let mut state = self.inner.borrow_mut();

            for position in cache.positions_refs(None, None, None, None, None) {
                if position.instrument_class == InstrumentClass::Bond {
                    record_reported_bond_trades(
                        &cache,
                        &mut state,
                        &position,
                        self.clock.borrow().timestamp_ns(),
                    );
                } else {
                    restore_native_closes(&cache, &mut state, &position);
                }
            }
        }

        self.inner.borrow_mut().unrealized_pnls.clear();
        let all_positions_open: Vec<Position>;

        // Ordered for the same reason as `initialize_orders`
        let mut instruments = BTreeSet::new();
        {
            let cache = self.cache.borrow();
            all_positions_open = cache
                .positions_open(None, None, None, None, None)
                .into_iter()
                .map(|p| p.cloned())
                .collect();

            for position in &all_positions_open {
                instruments.insert(position.instrument_id);
            }
        }

        let mut initialized = self.orders_initialized();

        for instrument_id in instruments {
            let positions_open: Vec<Position> = {
                let cache = self.cache.borrow();
                cache
                    .positions_open(None, Some(&instrument_id), None, None, None)
                    .into_iter()
                    .map(|p| p.cloned())
                    .collect()
            };

            let position_refs: Vec<&Position> = positions_open.iter().collect();
            self.update_net_position(&instrument_id, &position_refs);

            if let Some(calculated_unrealized_pnl) =
                self.calculate_unrealized_pnl(&instrument_id, None, None, None)
            {
                self.inner
                    .borrow_mut()
                    .unrealized_pnls
                    .insert(instrument_id, calculated_unrealized_pnl);
            } else {
                log::debug!(
                    "Failed to calculate unrealized PnL for {instrument_id}, marking as pending"
                );
                self.inner.borrow_mut().pending_calcs.insert(instrument_id);
                initialized = false;
            }

            if self
                .calculate_realized_pnl(&instrument_id, None, None)
                .is_none()
            {
                log::warn!(
                    "Failed to calculate realized PnL for {instrument_id}, marking as pending"
                );
                self.inner.borrow_mut().pending_calcs.insert(instrument_id);
                initialized = false;
            }

            let instrument = {
                let cache = self.cache.borrow();
                let Some(instrument) = cache.instrument(&instrument_id).cloned() else {
                    log::error!(
                        "Cannot update maintenance (position) margin: no instrument found for {instrument_id}"
                    );
                    initialized = false;
                    break;
                };
                instrument
            };

            initialized &= self.initialize_position_margins(&instrument, &positions_open)?;
        }

        let open_count = all_positions_open.len();
        self.inner.borrow_mut().initialized = initialized;
        log::info!(
            color = if open_count > 0 { LogColor::Blue as u8 } else { LogColor::Normal as u8 };
            "Initialized {} open position{}",
            open_count,
            if open_count == 1 { "" } else { "s" }
        );

        if self.config.snapshot_interval_ms.is_some() {
            let account_ids: AHashSet<AccountId> =
                all_positions_open.iter().map(|p| p.account_id).collect();

            for account_id in account_ids {
                update_snapshot_timer_state(
                    &self.cache,
                    &self.clock,
                    &self.inner,
                    self.config,
                    account_id,
                );
            }
        }
        Ok(())
    }

    fn initialize_position_margins(
        &self,
        instrument: &InstrumentAny,
        positions_open: &[Position],
    ) -> anyhow::Result<bool> {
        let mut initialized = true;
        let mut by_account: IndexMap<AccountId, Vec<&Position>> = IndexMap::new();
        for position in positions_open {
            by_account
                .entry(position.account_id)
                .or_default()
                .push(position);
        }

        for (account_id, positions) in by_account {
            let account = {
                let cache = self.cache.borrow();

                let Some(account) = cache.account(&account_id).map(|a| a.cloned()) else {
                    log::error!(
                        "Cannot update maintenance (position) margin: no account registered for {account_id}"
                    );
                    initialized = false;
                    continue;
                };

                account
            };

            let AccountAny::Margin(margin_account) = account else {
                continue;
            };

            if !margin_account.calculate_account_state {
                continue;
            }

            let result = self.inner.borrow_mut().accounts.update_positions(
                &margin_account,
                instrument,
                positions,
                self.clock.borrow().timestamp_ns(),
            );

            match result {
                Some((updated_account, _)) => {
                    self.cache
                        .borrow_mut()
                        .update_account(&AccountAny::Margin(updated_account))?;
                }
                None => initialized = false,
            }
        }

        Ok(initialized)
    }

    fn orders_initialized(&self) -> bool {
        let inner = self.inner.borrow();
        if inner.initialized {
            return true;
        }

        let cache = self.cache.borrow();
        cache
            .iter_client_order_ids_open(None, None, None, None)
            .filter_map(|client_order_id| cache.order(&client_order_id))
            .all(|order| !inner.pending_calcs.contains(&order.instrument_id()))
    }

    /// Updates portfolio calculations based on a new quote tick.
    ///
    /// Recalculates unrealized PnL for positions affected by the quote update.
    pub fn update_quote_tick(&mut self, quote: &QuoteTick) {
        update_quote_tick(&self.cache, &self.clock, &self.inner, self.config, quote);
    }

    /// Updates portfolio calculations based on a new bar.
    ///
    /// Updates cached bar close prices and recalculates unrealized PnL.
    pub fn update_bar(&mut self, bar: &Bar) {
        update_bar(&self.cache, &self.clock, &self.inner, self.config, bar);
    }

    /// Updates portfolio with a new account state event.
    pub fn update_account(&mut self, event: &AccountState) {
        update_account(&self.clock, &self.cache, &self.inner, self.config, event);
    }

    /// Updates portfolio calculations based on an order event.
    ///
    /// Handles balance updates for order fills and margin calculations for order changes.
    /// Fill voids also revise recorded trade closes.
    pub fn update_order(&mut self, event: &OrderEventAny) {
        update_order(
            &self.cache,
            &self.clock,
            &self.inner,
            self.config,
            event,
            OrderUpdateSource::Topic,
        );
    }

    /// Returns exact realized amounts recorded in the given currency, ordered by close time.
    ///
    /// Each row contains the position ID, close timestamp and native or converted amount.
    /// Equal timestamps retain ledger order. Missing conversions produce no row in the
    /// requested currency. MOEX derivative closes appear once their histories are received.
    #[must_use]
    pub fn recorded_realized_pnl_amounts(
        &self,
        currency: Currency,
    ) -> Vec<(PositionId, UnixNanos, Money)> {
        let inner = self.inner.borrow();
        let mut rows = Vec::new();
        let at = self.clock.borrow().timestamp_ns();

        for (cycle, close) in &inner.recorded_closes {
            if !close.visible_at(at) {
                continue;
            }
            let amount = if close.pnl.currency == currency {
                close.pnl
            } else if close
                .conversion
                .is_some_and(|(target, _)| target == currency)
                && let Some(converted) = close.converted_pnl(cycle.position_id)
            {
                converted
            } else {
                continue;
            };
            rows.push((cycle.position_id, close.ts_event, amount));
        }
        rows.sort_by_key(|(_, ts, _)| *ts);
        rows
    }

    /// Returns realized PnLs recorded during portfolio event processing.
    ///
    /// Each record is `(position_id, ts_event, realized_pnl)`, in ascending timestamp order.
    /// Commission updates preserve the original conversion for the same close,
    /// including when no conversion was available.
    /// Fill voids discard prior records for revised or removed closes.
    /// Unaffected closes retain their close-time
    /// base-currency conversion. Rebuilt closes that need a new conversion use the rate
    /// available during correction.
    #[must_use]
    pub fn recorded_realized_pnls(&self) -> AHashMap<Currency, Vec<(PositionId, UnixNanos, f64)>> {
        self.inner
            .borrow()
            .recorded_realized_pnls(self.clock.borrow().timestamp_ns())
    }

    /// Computes an owned [`PortfolioStatistics`] snapshot from the portfolio's current cache state.
    ///
    /// Aggregates balances across every account, includes cached positions and their snapshots, and
    /// merges close-time PnLs recorded during processing. Recomputes on each call; callers on hot paths
    /// should invoke it sparingly.
    ///
    /// Logs and omits PnL statistics for currencies with unrepresentable balance totals.
    /// Also logs and omits PnL statistics and equity series that need unsupported float precision.
    /// Use [`Self::try_analyzer`] to receive an error.
    #[must_use]
    pub fn statistics(&self) -> PortfolioStatistics {
        self.analyzer().statistics()
    }

    /// Builds a [`PortfolioAnalyzer`] populated from the portfolio's current cache state.
    ///
    /// Aggregates balances across every account, includes cached positions and their snapshots,
    /// merges close-time PnLs recorded during processing, and carries the registered statistics
    /// so custom registrations participate. Every analysis path builds its analyzer here, so a
    /// new caller cannot omit the registrations. Recomputes on each call; callers on hot paths
    /// should invoke it sparingly.
    ///
    /// Aggregates balances and handles unsupported inputs as described in
    /// [`PortfolioAnalyzer::from_accounts_with_snapshots`]. Use [`Self::try_analyzer`] to receive an error.
    #[must_use]
    pub fn analyzer(&self) -> PortfolioAnalyzer {
        let has_dated_snapshot = {
            let state = self.inner.borrow();
            !state.calculated_transfers.is_empty()
                || !state.bond_snapshot_accounts.is_empty()
                || !state.futures_snapshot_accounts.is_empty()
                || !state.mixed_snapshot_accounts.is_empty()
        };

        let result = if has_dated_snapshot {
            self.try_analyzer()
        } else {
            self.build_analyzer(|accounts, positions, history, snapshots, pnls| {
                Ok(PortfolioAnalyzer::from_accounts_with_snapshots(
                    accounts, positions, history, snapshots, pnls,
                ))
            })
        };
        result.unwrap_or_else(|e| {
            log::error!("Cannot analyze portfolio: {e}");
            let mut analyzer = PortfolioAnalyzer::new();
            analyzer.replace_statistics(self.inner.borrow().analyzer.statistics.clone());
            analyzer
        })
    }

    /// Record acknowledged external capital for performance analysis. This does
    /// not adjust balances or generate a realized trade.
    ///
    /// # Errors
    /// Returns an error if the account, timestamp or transfer identity is invalid.
    pub fn record_calculated_transfer(
        &self,
        account_id: AccountId,
        event_id: &str,
        at: UnixNanos,
        amount: Money,
    ) -> anyhow::Result<()> {
        let cache = self.cache.borrow();
        let account = cache
            .account_ref(&account_id)
            .ok_or_else(|| anyhow::anyhow!("transfer account missing"))?;
        let mut state = self.inner.borrow_mut();
        anyhow::ensure!(
            (account.is_cash_account() || account.is_margin_account())
                && account.calculated_account_state()
                && !state.futures_snapshot_accounts.contains(&account_id)
                && account.balance(Some(amount.currency)).is_some()
                && !state.mixed_snapshot_accounts.contains(&account_id)
                && !state.owns_bond_positions(account_id)
                && !event_id.trim().is_empty()
                && event_id.len() <= 512
                && !amount.is_zero()
                && !at.is_zero()
                && at == self.clock.borrow().timestamp_ns(),
            "invalid calculated transfer"
        );
        let value = (at, amount);
        let prior = state
            .calculated_transfers
            .entry((account_id, event_id.to_owned()))
            .or_insert(value);
        anyhow::ensure!(*prior == value, "conflicting calculated transfer");
        Ok(())
    }

    /// Builds an analyzer from the current accounts, positions, and portfolio snapshots.
    ///
    /// # Errors
    ///
    /// Returns an error if MOEX derivative history is not yet available or
    /// [`PortfolioAnalyzer::try_from_accounts_with_snapshots`] fails.
    pub fn try_analyzer(&self) -> anyhow::Result<PortfolioAnalyzer> {
        let mut analyzer =
            self.build_analyzer(|accounts, positions, history, snapshots, pnls| {
                let state = self.inner.borrow();
                let flows = state
                    .calculated_transfers
                    .iter()
                    .map(|((id, _), (at, amount))| (*id, *at, *amount))
                    .chain(state.dated_transfers.iter().flat_map(|(id, entries)| {
                        entries
                            .iter()
                            .map(move |(event, amount)| (*id, event.available_at, *amount))
                    }));
                PortfolioAnalyzer::try_from_accounts_with_transfers(
                    accounts, positions, history, snapshots, pnls, flows,
                )
                .map_err(Into::into)
            })?;

        self.apply_mixed_equity(&mut analyzer)?;
        let state = self.inner.borrow();
        if !state.bond_snapshot_accounts.is_empty() || !state.futures_snapshot_accounts.is_empty() {
            // Restrict the checked analyzer to one isolated account for now.
            // Avoid conflating trade-close statistics and external cash flows.
            anyhow::ensure!(
                state.bond_snapshot_accounts.len() + state.futures_snapshot_accounts.len() == 1
                    && self.cache.borrow().accounts_all_owned().len() == 1
                    && analyzer.positions.is_empty(),
                "mixed bond performance analysis unsupported"
            );
            let id = state
                .bond_snapshot_accounts
                .iter()
                .chain(&state.futures_snapshot_accounts)
                .next()
                .ok_or_else(|| anyhow::anyhow!("missing dated snapshot account"))?;
            let samples = state
                .portfolio_snapshots
                .get(id)
                .ok_or_else(|| anyhow::anyhow!("missing bond equity samples"))?;
            let first = samples
                .front()
                .ok_or_else(|| anyhow::anyhow!("missing bond opening sample"))?;
            let last = samples
                .back()
                .ok_or_else(|| anyhow::anyhow!("missing bond final sample"))?;
            anyhow::ensure!(
                first.is_registration
                    && last.ts_event == self.clock.borrow().timestamp_ns()
                    && first.total_equity.len() == 1
                    && last.total_equity.len() == 1,
                "bond analysis requires opening and current final valuations"
            );
            let start = first.total_equity[0];
            let finish = last.total_equity[0];
            anyhow::ensure!(
                start.currency == finish.currency
                    && analyzer.account_balances_starting.get(&start.currency) == Some(&start),
                "bond opening equity differs from native starting cash"
            );
            // The standard total PnL uses account_balances - starting balances.
            // For this isolated analysis, the ending economic equity replaces
            // settled cash ONLY in the analyzer, never in the actual wallet.
            if state.futures_snapshot_accounts.contains(id) {
                anyhow::ensure!(
                    analyzer
                        .account_balances_starting
                        .iter()
                        .all(|(currency, amount)| *currency == start.currency || amount.is_zero()),
                    "foreign opening capital is unsupported in isolated futures analysis"
                );
                // Foreign balances are already included in RUB equity.
                analyzer
                    .account_balances
                    .retain(|currency, _| *currency == finish.currency);
                analyzer
                    .account_balances_starting
                    .retain(|currency, _| *currency == start.currency);
            }
            let mut adjusted = finish;

            if let Some(entries) = state.dated_transfers.get(id) {
                for (_, amount) in entries {
                    adjusted = adjusted.checked_sub(*amount).ok_or_else(|| {
                        anyhow::anyhow!("dated transfer-adjusted equity overflow")
                    })?;
                }
            }
            analyzer.account_balances.insert(finish.currency, adjusted);
        }
        Ok(analyzer)
    }

    fn build_analyzer(
        &self,
        build: impl FnOnce(
            &[AccountAny],
            &[Position],
            &[Position],
            Vec<&PortfolioSnapshot>,
            AHashMap<Currency, Vec<(PositionId, UnixNanos, f64)>>,
        ) -> anyhow::Result<PortfolioAnalyzer>,
    ) -> anyhow::Result<PortfolioAnalyzer> {
        let cache = self.cache.borrow();
        let mut accounts = cache.accounts_all_owned();
        // An unmarked bond purchase is a cash outflow, not a trading loss.
        // Leave the entire account out of performance statistics.
        let state = self.inner.borrow();
        accounts.retain(|account| !state.unvalued_bond_accounts.contains(&account.id()));
        drop(state);
        let positions: Vec<Position> = cache
            .positions(None, None, None, None, None)
            .into_iter()
            .map(|p| p.cloned())
            .collect();
        let inner = self.inner.borrow();
        let mut snapshots = Vec::new();
        let mut trades = PortfolioAnalyzer::new();

        let at = self.clock.borrow().timestamp_ns();

        // Seed the native series in ledger order so matches consume these rows before unrecorded ties.
        for (cycle, close) in &inner.recorded_closes {
            anyhow::ensure!(
                close.visible_at(at),
                "unavailable MOEX close history for {}",
                cycle.position_id
            );
            trades.add_trade(&cycle.position_id, close.ts_event, &close.pnl);
        }

        for position in &positions {
            anyhow::ensure!(
                analysis_receipt(position).is_some_and(|receipt| receipt <= at),
                "unavailable MOEX position history for {}",
                position.id
            );
            let cycle = position
                .is_closed()
                .then(|| ClosedPositionCycle::new(position.id, position));
            inner.add_unrecorded_trade(&mut trades, position, cycle);
        }

        for position in &positions {
            snapshots.extend(collect_trade_snapshots(
                &cache,
                &inner,
                position,
                &mut trades,
                at,
            )?);
        }

        let recorded = inner.recorded_realized_pnls(at);
        let portfolio_snapshots = inner
            .portfolio_snapshots
            .values()
            .flat_map(|ring| ring.iter())
            .collect::<Vec<_>>();
        let mut analyzer = build(
            &accounts,
            &positions,
            &snapshots,
            portfolio_snapshots,
            recorded,
        )?;
        analyzer.realized_pnls = trades.realized_pnls;
        analyzer.replace_statistics(inner.analyzer.statistics.clone());
        Ok(analyzer)
    }

    /// Returns the statistics registered for portfolio and backtest analysis.
    ///
    /// The set contains the built-in defaults plus any statistic registered through
    /// [`Self::register_statistic`], minus any deregistered.
    #[must_use]
    pub fn registered_statistics(&self) -> AHashMap<String, Statistic> {
        self.inner.borrow().analyzer.statistics.clone()
    }

    /// Registers `statistic` for inclusion in portfolio and backtest analysis.
    ///
    /// The registration persists across [`Self::statistics`] calls and analyzer state resets.
    /// Registering a statistic whose name matches an existing one replaces it.
    pub fn register_statistic(&mut self, statistic: Statistic) {
        self.inner
            .borrow_mut()
            .analyzer
            .register_statistic(statistic);
    }

    /// Removes the statistic matching `statistic` by name from analysis.
    pub fn deregister_statistic(&mut self, statistic: &Statistic) {
        self.inner
            .borrow_mut()
            .analyzer
            .deregister_statistic(statistic);
    }

    /// Removes all registered statistics, including the built-in defaults.
    pub fn deregister_statistics(&mut self) {
        self.inner.borrow_mut().analyzer.deregister_statistics();
    }

    /// Updates portfolio calculations based on a position event.
    ///
    /// Recalculates net positions, unrealized PnL, and margin requirements.
    pub fn update_position(&mut self, event: &PositionEvent) {
        update_position(&self.cache, &self.clock, &self.inner, self.config, event);
    }

    fn update_net_position(&self, instrument_id: &InstrumentId, positions: &[&Position]) {
        let state = self.inner.borrow();
        let result = state.mixed_quantity(instrument_id, None).and_then(|mixed| {
            positions.iter().try_fold(mixed, |total, position| {
                state.check_native_position(position)?;
                total
                    .checked_add(position.signed_decimal_qty())
                    .ok_or_else(|| anyhow::anyhow!("net position exceeds Decimal bounds"))
            })
        });
        drop(state);
        let net_position = match result {
            Ok(total) => total,
            Err(e) => {
                log::error!("Cannot update net position for {instrument_id}: {e}");
                return;
            }
        };

        let existing_position = self.net_position(instrument_id);
        if existing_position != net_position {
            self.inner
                .borrow_mut()
                .net_positions
                .insert(*instrument_id, net_position);
            log::info!("{instrument_id} net_position={net_position}");
        }
    }

    fn aggregate_unrealized_pnl_by_account(
        &self,
        instrument_id: &InstrumentId,
        price: Option<Price>,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Result<Money, UnrealizedPnlError> {
        let pnls =
            self.unrealized_pnls_by_account(instrument_id, price, account_id, target_currency)?;
        let mut total: Option<Money> = None;
        for pnl in pnls {
            total = Some(match total {
                Some(total) => checked_add_money(total, pnl, "PnL aggregation")
                    .ok_or(UnrealizedPnlError::Invalid)?,
                None => pnl,
            });
        }

        total.ok_or(UnrealizedPnlError::Invalid)
    }

    fn unrealized_pnls_by_account(
        &self,
        instrument_id: &InstrumentId,
        price: Option<Price>,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Result<Vec<Money>, UnrealizedPnlError> {
        let mut account_ids = if let Some(account_id) = account_id {
            vec![*account_id]
        } else {
            let cache = self.cache.borrow();
            cache
                .positions_open(None, Some(instrument_id), None, None, None)
                .iter()
                .map(|position| position.account_id)
                .collect::<Vec<_>>()
        };

        account_ids.sort();
        account_ids.dedup();
        if account_ids.is_empty() {
            let cache = self.cache.borrow();
            let account_id = if let Some(account_id) = account_id {
                cache.account(account_id).map(|account| account.id())
            } else {
                cache
                    .account_for_venue(&instrument_id.venue)
                    .map(|account| account.id())
            }
            .ok_or(UnrealizedPnlError::Invalid)?;
            account_ids.push(account_id);
        }

        let mut pnls = Vec::with_capacity(account_ids.len());
        for account_id in account_ids {
            let pnl = self.calculate_unrealized_pnl_result(
                instrument_id,
                price,
                Some(&account_id),
                target_currency,
            )?;
            pnls.push(pnl);
        }

        Ok(pnls)
    }

    fn aggregate_realized_pnl_by_account(
        &self,
        instrument_id: &InstrumentId,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Money> {
        let pnls = self.realized_pnls_by_account(instrument_id, account_id, target_currency)?;
        let mut total: Option<Money> = None;
        for pnl in pnls {
            total = Some(match total {
                Some(total) => checked_add_money(total, pnl, "PnL aggregation")?,
                None => pnl,
            });
        }

        total
    }

    fn realized_pnls_by_account(
        &self,
        instrument_id: &InstrumentId,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Vec<Money>> {
        let mut account_ids = if let Some(account_id) = account_id {
            vec![*account_id]
        } else {
            let cache = self.cache.borrow();
            cache
                .positions(None, Some(instrument_id), None, None, None)
                .iter()
                .map(|position| position.account_id)
                .collect::<Vec<_>>()
        };

        if account_id.is_none() {
            let inner = self.inner.borrow();
            account_ids.extend(
                self.cache
                    .borrow()
                    .position_snapshot_ids(instrument_id)
                    .iter()
                    .filter_map(|position_id| inner.snapshot_account_ids.get(position_id))
                    .copied(),
            );
        }

        account_ids.sort();
        account_ids.dedup();
        if account_ids.is_empty() {
            let cache = self.cache.borrow();
            let account_id = if let Some(account_id) = account_id {
                cache.account(account_id).map(|account| account.id())
            } else {
                cache
                    .account_for_venue(&instrument_id.venue)
                    .map(|account| account.id())
            }?;
            account_ids.push(account_id);
        }

        let mut pnls = Vec::with_capacity(account_ids.len());
        for account_id in account_ids {
            let pnl =
                self.calculate_realized_pnl(instrument_id, Some(&account_id), target_currency)?;
            pnls.push(pnl);
        }

        Some(pnls)
    }

    fn calculate_unrealized_pnl(
        &self,
        instrument_id: &InstrumentId,
        price: Option<Price>,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Money> {
        self.calculate_unrealized_pnl_result(instrument_id, price, account_id, target_currency)
            .ok()
    }

    // A reported bond position mirrors quantity, not cost. A bare quote cannot
    // replace a reconciled dirty mark or identify the accrued interest date.
    fn reported_bond(
        &self,
        account: &AccountAny,
        position: &Position,
    ) -> Option<ReportedBondValuation> {
        if account.calculated_account_state() {
            return None;
        }
        let state = account.events_ref().last()?;
        resolve_reported_bond(
            &self.cache.borrow(),
            state,
            position,
            self.clock.borrow().timestamp_ns(),
        )
    }

    fn calculate_unrealized_pnl_result(
        &self,
        instrument_id: &InstrumentId,
        price: Option<Price>,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Result<Money, UnrealizedPnlError> {
        let cache = self.cache.borrow();
        let account = resolve_account_for_instrument(&cache, instrument_id, account_id);
        let account = if let Some(account) = account {
            account
        } else {
            log::error!(
                "Cannot calculate unrealized PnL: no account for {} / {account_id:?}",
                instrument_id.venue,
            );
            return Err(UnrealizedPnlError::Invalid);
        };

        let conversion_currency =
            target_currency.or_else(|| self.conversion_base_currency(&account));
        let allow_stale_xrate = target_currency.is_none();
        let mut output_currency = conversion_currency;

        let positions_open =
            cache.positions_open(None, Some(instrument_id), None, account_id, None);

        if positions_open.is_empty()
            && let Some(currency) = cache
                .instrument(instrument_id)
                .map(Instrument::cost_currency)
                .or_else(|| {
                    cache
                        .positions(None, Some(instrument_id), None, account_id, None)
                        .first()
                        .map(|position| position.settlement_currency)
                })
        {
            return Ok(Money::zero(output_currency.unwrap_or(currency)));
        }

        let Some(instrument) = cache.instrument(instrument_id) else {
            log::error!("Cannot calculate unrealized PnL: no instrument for {instrument_id}");
            return Err(UnrealizedPnlError::Invalid);
        };

        if instrument.instrument_class() == InstrumentClass::Bond {
            let [position] = positions_open.as_slice() else {
                return Err(UnrealizedPnlError::Invalid);
            };

            if price.is_some()
                || conversion_currency.is_some_and(|c| c != position.settlement_currency)
            {
                return Err(UnrealizedPnlError::Invalid);
            }
            return self
                .reported_bond(&account, position)
                .and_then(ReportedBondValuation::unrealized)
                .ok_or(UnrealizedPnlError::MissingInput);
        }

        let mut total_pnl = Decimal::ZERO;
        // Market data stays immutably borrowed, so each side needs only one price lookup
        let prices = [OnceCell::new(), OnceCell::new()];

        for position in positions_open {
            if position.instrument_id != *instrument_id {
                continue; // Nothing to calculate
            }

            if position.side == PositionSide::Flat {
                continue; // Nothing to calculate
            }

            if !self.position_visible(instrument, &position) {
                return Err(UnrealizedPnlError::Invalid);
            }

            let price = if let Some(price) = price.or_else(|| {
                *prices[usize::from(position.side == PositionSide::Short)]
                    .get_or_init(|| self.price_for_side(instrument_id, position.side))
            }) {
                price
            } else {
                log::debug!("Cannot calculate unrealized PnL: no prices for {instrument_id}");
                self.inner.borrow_mut().pending_calcs.insert(*instrument_id);
                return Err(UnrealizedPnlError::MissingInput);
            };

            let position_pnl = match position.try_unrealized_pnl(price) {
                Ok(pnl) => pnl,
                Err(e) => {
                    log::error!(
                        "Cannot calculate unrealized PnL for {}: {e}",
                        position.instrument_id
                    );
                    self.inner.borrow_mut().pending_calcs.insert(*instrument_id);
                    return Err(UnrealizedPnlError::Invalid);
                }
            };
            let source_currency = position_pnl.currency;
            let currency = conversion_currency.unwrap_or(source_currency);
            match output_currency {
                None => output_currency = Some(currency),
                Some(first) if first != currency => {
                    log::error!(
                        "Cannot calculate unrealized PnL: positions have different output \
                        currencies ({first} vs {currency})"
                    );
                    return Err(UnrealizedPnlError::Invalid);
                }
                _ => {}
            }

            let mut pnl = position_pnl.as_decimal();

            if let Some(conversion_currency) = conversion_currency {
                let xrate = if let Some(xrate) = self.calculate_xrate(
                    instrument.id().venue,
                    source_currency,
                    conversion_currency,
                    allow_stale_xrate,
                ) {
                    xrate
                } else {
                    log::warn!(
                        "Cannot calculate unrealized PnL for {instrument_id}: missing exchange rate \
                        for {source_currency}/{conversion_currency}"
                    );
                    self.inner.borrow_mut().pending_calcs.insert(*instrument_id);
                    return Err(UnrealizedPnlError::MissingInput);
                };

                let Some(converted) = pnl.checked_mul(xrate) else {
                    log::error!("Cannot calculate unrealized PnL: currency conversion overflow");
                    self.inner.borrow_mut().pending_calcs.insert(*instrument_id);
                    return Err(UnrealizedPnlError::Invalid);
                };
                pnl = converted.round_dp(u32::from(currency.precision));
            }

            let Some(updated_total) = total_pnl.checked_add(pnl) else {
                log::error!("Cannot calculate unrealized PnL: total overflow");
                self.inner.borrow_mut().pending_calcs.insert(*instrument_id);
                return Err(UnrealizedPnlError::Invalid);
            };
            total_pnl = updated_total;
        }

        let currency = output_currency.unwrap_or_else(|| instrument.cost_currency());
        match Money::from_decimal(total_pnl, currency) {
            Ok(money) => Ok(money),
            Err(e) => {
                log::error!("Cannot calculate unrealized PnL: {e}");
                Err(UnrealizedPnlError::Invalid)
            }
        }
    }

    fn ensure_snapshot_pnls_cached_for(&self, instrument_id: &InstrumentId) {
        // Performance: This method maintains an incremental cache of snapshot PnLs
        // It only deserializes new snapshots that haven't been processed yet
        // Tracks sum and last PnL per position for efficient NETTING OMS support

        // Get all position IDs that have snapshots for this instrument
        let snapshot_position_ids = self.cache.borrow().position_snapshot_ids(instrument_id);

        if snapshot_position_ids.is_empty() {
            return; // Nothing to process
        }

        let mut rebuild = false;

        // Detect purge/reset (count regression) or a settle that replaced frames without moving
        // the count, both of which invalidate the cached per-position aggregates
        for position_id in &snapshot_position_ids {
            let curr_count = self.cache.borrow().position_snapshot_count(position_id);
            let curr_revision = self.cache.borrow().position_snapshot_revision(position_id);
            let prev_count = self
                .inner
                .borrow()
                .snapshot_processed_counts
                .get(position_id)
                .copied()
                .unwrap_or(0);
            let prev_revision = self
                .inner
                .borrow()
                .snapshot_processed_revisions
                .get(position_id)
                .copied()
                .unwrap_or(0);

            if prev_count > curr_count || prev_revision != curr_revision {
                rebuild = true;
                break;
            }
        }

        if rebuild {
            // Full rebuild: process all snapshots from scratch
            for position_id in &snapshot_position_ids {
                // Track the raw frame count, not the decoded count: snapshots that fail
                // to deserialize are skipped and would otherwise make the incremental
                // path reprocess trailing valid frames next time.
                let snapshot_count = self.cache.borrow().position_snapshot_count(position_id);
                let snapshot_revision = self.cache.borrow().position_snapshot_revision(position_id);
                let snapshots = self
                    .cache
                    .borrow()
                    .position_snapshots(Some(position_id), None);

                let mut sum_pnl: Option<Money> = None;
                let mut last_frame: Option<(&Position, Money)> = None;
                let mut snapshot_account_id: Option<AccountId> = None;
                let mut currency_mismatch = false;
                let mut aggregation_overflow = false;

                for snapshot in &snapshots {
                    snapshot_account_id.get_or_insert(snapshot.account_id);
                    if let Some(realized_pnl) = snapshot.realized_pnl {
                        if let Some(sum) = sum_pnl {
                            if sum.currency == realized_pnl.currency {
                                if let Some(updated) = sum.checked_add(realized_pnl) {
                                    sum_pnl = Some(updated);
                                } else {
                                    aggregation_overflow = true;
                                }
                            } else {
                                currency_mismatch = true;
                            }
                        } else {
                            sum_pnl = Some(realized_pnl);
                        }

                        last_frame = Some((snapshot, realized_pnl));
                    }
                }

                let mut inner = self.inner.borrow_mut();

                inner.record_snapshot_receipts(instrument_id, *position_id, &snapshots, true);
                if !aggregation_overflow && let Some(sum) = sum_pnl {
                    inner.snapshot_sum_per_position.insert(*position_id, sum);
                    if let Some((snapshot, last_pnl)) = last_frame {
                        inner
                            .snapshot_last_per_position
                            .insert(*position_id, LastSnapshotFrame::new(snapshot, last_pnl));
                    }
                } else {
                    inner.snapshot_sum_per_position.remove(position_id);
                    inner.snapshot_last_per_position.remove(position_id);
                }

                if currency_mismatch {
                    inner.snapshot_currency_mismatches.insert(*position_id);
                } else {
                    inner.snapshot_currency_mismatches.remove(position_id);
                }

                if aggregation_overflow {
                    inner.snapshot_aggregation_overflows.insert(*position_id);
                } else {
                    inner.snapshot_aggregation_overflows.remove(position_id);
                }

                if let Some(account_id) = snapshot_account_id {
                    inner.snapshot_account_ids.insert(*position_id, account_id);
                } else {
                    inner.snapshot_account_ids.remove(position_id);
                }

                inner
                    .snapshot_processed_counts
                    .insert(*position_id, snapshot_count);
                inner
                    .snapshot_processed_revisions
                    .insert(*position_id, snapshot_revision);
            }
        } else {
            // Incremental path: only process new snapshots
            for position_id in &snapshot_position_ids {
                // Compare raw frame counts first so untouched positions skip any
                // allocation/serde cost on repeated PnL refreshes.
                let curr_count = self.cache.borrow().position_snapshot_count(position_id);
                let curr_revision = self.cache.borrow().position_snapshot_revision(position_id);
                let prev_count = self
                    .inner
                    .borrow()
                    .snapshot_processed_counts
                    .get(position_id)
                    .copied()
                    .unwrap_or(0);

                if prev_count >= curr_count {
                    continue;
                }

                let mut sum_pnl = self
                    .inner
                    .borrow()
                    .snapshot_sum_per_position
                    .get(position_id)
                    .copied();
                let mut last_frame: Option<(&Position, Money)> = None;
                let mut snapshot_account_id: Option<AccountId> = None;
                let mut currency_mismatch = self
                    .inner
                    .borrow()
                    .snapshot_currency_mismatches
                    .contains(position_id);
                let mut aggregation_overflow = self
                    .inner
                    .borrow()
                    .snapshot_aggregation_overflows
                    .contains(position_id);

                let new_snapshots = self
                    .cache
                    .borrow()
                    .position_snapshots_from(position_id, prev_count);

                for snapshot in &new_snapshots {
                    snapshot_account_id.get_or_insert(snapshot.account_id);
                    if let Some(realized_pnl) = snapshot.realized_pnl {
                        if let Some(sum) = sum_pnl {
                            if sum.currency == realized_pnl.currency {
                                if let Some(updated) = sum.checked_add(realized_pnl) {
                                    sum_pnl = Some(updated);
                                } else {
                                    aggregation_overflow = true;
                                }
                            } else {
                                currency_mismatch = true;
                            }
                        } else {
                            sum_pnl = Some(realized_pnl);
                        }

                        last_frame = Some((snapshot, realized_pnl));
                    }
                }

                let mut inner = self.inner.borrow_mut();

                inner.record_snapshot_receipts(instrument_id, *position_id, &new_snapshots, false);
                if !aggregation_overflow && let Some(sum) = sum_pnl {
                    inner.snapshot_sum_per_position.insert(*position_id, sum);
                    if let Some((snapshot, last_pnl)) = last_frame {
                        inner
                            .snapshot_last_per_position
                            .insert(*position_id, LastSnapshotFrame::new(snapshot, last_pnl));
                    }
                }

                if currency_mismatch {
                    inner.snapshot_currency_mismatches.insert(*position_id);
                }

                if aggregation_overflow {
                    inner.snapshot_aggregation_overflows.insert(*position_id);
                    inner.snapshot_sum_per_position.remove(position_id);
                    inner.snapshot_last_per_position.remove(position_id);
                }

                if let Some(account_id) = snapshot_account_id
                    && !inner.snapshot_account_ids.contains_key(position_id)
                {
                    inner.snapshot_account_ids.insert(*position_id, account_id);
                }

                inner
                    .snapshot_processed_counts
                    .insert(*position_id, curr_count);
                inner
                    .snapshot_processed_revisions
                    .insert(*position_id, curr_revision);
            }
        }
    }

    fn calculate_realized_pnl(
        &self,
        instrument_id: &InstrumentId,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Money> {
        // Ensure snapshot PnLs are cached for this instrument
        self.ensure_snapshot_pnls_cached_for(instrument_id);

        let cache = self.cache.borrow();
        let account = resolve_account_for_instrument(&cache, instrument_id, account_id);
        let account = if let Some(account) = account {
            account
        } else {
            log::error!(
                "Cannot calculate realized PnL: no account for {} / {account_id:?}",
                instrument_id.venue,
            );
            return None;
        };

        let instrument = cache.instrument(instrument_id);
        let positions = cache.positions(None, Some(instrument_id), None, account_id, None);

        // A reconciled netted balance includes prior closed cycles. Adding
        // cached position snapshots here would count those executions twice.
        if instrument.is_some_and(|i| i.instrument_class() == InstrumentClass::Bond)
            && !account.calculated_account_state()
            && !positions.is_empty()
        {
            let [position] = positions.as_slice() else {
                return None;
            };

            if target_currency
                .or_else(|| self.conversion_base_currency(&account))
                .is_some_and(|c| c != position.settlement_currency)
            {
                return None;
            }
            return self.reported_bond(&account, position)?.realized();
        }

        // Filter snapshots by account when requested so closed-position PnL
        // from other accounts on the same venue does not leak in. Sort the
        // collected IDs so the per-snapshot pending-calcs/early-return path
        // and the value accumulation iterate in a deterministic sequence.
        let mut snapshot_position_ids: Vec<PositionId> = if let Some(filter_id) = account_id {
            let inner = self.inner.borrow();
            cache
                .position_snapshot_ids(instrument_id)
                .into_iter()
                .filter(|pid| {
                    inner
                        .snapshot_account_ids
                        .get(pid)
                        .is_some_and(|id| id == filter_id)
                })
                .collect()
        } else {
            cache
                .position_snapshot_ids(instrument_id)
                .into_iter()
                .collect()
        };
        snapshot_position_ids.sort();

        if is_moex_derivative_id(instrument_id) {
            let at = self.clock.borrow().timestamp_ns();
            let inner = self.inner.borrow();

            if positions.iter().any(|position| {
                if position.is_open() {
                    instrument.is_none_or(|item| !position.history_visible_at(item, at))
                } else {
                    realized_receipt(position).is_none_or(|received| received > at)
                }
            }) || snapshot_position_ids.iter().any(|id| {
                !matches!(inner.snapshot_receipts.get(id), Some(Some(received)) if *received <= at)
            }) {
                return None;
            }
        }

        if snapshot_position_ids.iter().any(|position_id| {
            self.inner
                .borrow()
                .snapshot_currency_mismatches
                .contains(position_id)
        }) {
            log::error!(
                "Cannot calculate realized PnL: snapshots for {instrument_id} contain mixed \
                cost currencies"
            );
            return None;
        }

        if snapshot_position_ids.iter().any(|position_id| {
            self.inner
                .borrow()
                .snapshot_aggregation_overflows
                .contains(position_id)
        }) {
            log::error!(
                "Cannot calculate realized PnL: snapshot aggregation for {instrument_id} exceeds Money bounds"
            );
            return None;
        }

        let conversion_currency =
            target_currency.or_else(|| self.conversion_base_currency(&account));
        let allow_stale_xrate = target_currency.is_none();

        // Recorded PnL retains its currency after the instrument definition is purged
        let currency = positions
            .first()
            .map(|position| position.settlement_currency)
            .or_else(|| {
                let inner = self.inner.borrow();
                snapshot_position_ids.iter().find_map(|position_id| {
                    inner
                        .snapshot_sum_per_position
                        .get(position_id)
                        .map(|pnl| pnl.currency)
                })
            })
            .or_else(|| instrument.map(Instrument::cost_currency))
            .or_else(|| {
                log::error!("Cannot calculate realized PnL: no instrument for {instrument_id}");
                None
            })?;
        let currency = conversion_currency.unwrap_or(currency);

        let mut total_pnl = Decimal::ZERO;

        for position_id in &snapshot_position_ids {
            let Some(mut sum_pnl) = self
                .inner
                .borrow()
                .snapshot_sum_per_position
                .get(position_id)
                .copied()
            else {
                continue;
            };

            // A closed position whose final cycle was snapshotted carries that cycle both in
            // its last frame and in its own realized PnL, which the loop below adds; drop
            // the frame here so the cycle lands once, matching fills as well as PnL since an
            // earlier cycle can realize the same amount.
            let position = positions.iter().find(|p| p.id == *position_id);

            let last_pnl = position.and_then(|position| {
                self.inner
                    .borrow()
                    .snapshot_last_per_position
                    .get(position_id)
                    .filter(|last| last.duplicates_closed_cycle(position))
                    .map(|last| last.realized_pnl)
            });

            if let Some(last_pnl) = last_pnl {
                sum_pnl = match sum_pnl.checked_sub(last_pnl) {
                    Some(remaining) => remaining,
                    None => {
                        log::error!(
                            "Cannot calculate realized PnL: snapshot adjustment exceeds Money bounds"
                        );
                        return None;
                    }
                };
            }

            if !pnl_currency_is_compatible(conversion_currency, currency, sum_pnl.currency) {
                return None;
            }

            let pnl = if let Some(conversion_currency) = conversion_currency {
                self.checked_convert_realized_pnl(
                    sum_pnl,
                    conversion_currency,
                    *instrument_id,
                    allow_stale_xrate,
                )?
            } else {
                sum_pnl.as_decimal()
            };

            total_pnl = self.checked_add_realized_pnl(total_pnl, pnl, *instrument_id)?;
        }

        // Add realized PnL from current active positions
        for position in positions {
            if position.instrument_id != *instrument_id {
                continue;
            }

            let Some(realized_pnl) = position.realized_pnl else {
                continue;
            };

            if !pnl_currency_is_compatible(conversion_currency, currency, realized_pnl.currency) {
                return None;
            }

            let pnl = if let Some(conversion_currency) = conversion_currency {
                self.checked_convert_realized_pnl(
                    realized_pnl,
                    conversion_currency,
                    *instrument_id,
                    allow_stale_xrate,
                )?
            } else {
                realized_pnl.as_decimal()
            };

            total_pnl = self.checked_add_realized_pnl(total_pnl, pnl, *instrument_id)?;
        }

        match Money::from_decimal_exact(total_pnl, currency) {
            Ok(money) => Some(money),
            Err(e) => {
                log::error!("Cannot calculate realized PnL: {e}");
                None
            }
        }
    }

    fn checked_convert_realized_pnl(
        &self,
        pnl: Money,
        currency: Currency,
        instrument_id: InstrumentId,
        allow_stale_xrate: bool,
    ) -> Option<Decimal> {
        // Native commissions can be smaller than the currency display unit.
        if pnl.currency == currency {
            return Some(pnl.as_decimal());
        }

        let xrate = if let Some(xrate) = self.calculate_xrate(
            instrument_id.venue,
            pnl.currency,
            currency,
            allow_stale_xrate,
        ) {
            xrate
        } else {
            log::warn!(
                "Cannot calculate realized PnL: insufficient exchange rate data for {}/{}, marking as pending calculation",
                pnl.currency,
                currency
            );
            self.inner.borrow_mut().pending_calcs.insert(instrument_id);
            return None;
        };

        let Some(converted) = pnl.as_decimal().checked_mul(xrate) else {
            log::error!("Cannot calculate realized PnL: currency conversion overflow");
            self.inner.borrow_mut().pending_calcs.insert(instrument_id);
            return None;
        };
        Some(converted.round_dp(u32::from(currency.precision)))
    }

    fn checked_add_realized_pnl(
        &self,
        total: Decimal,
        pnl: Decimal,
        instrument_id: InstrumentId,
    ) -> Option<Decimal> {
        let Some(total) = total.checked_add(pnl) else {
            log::error!("Cannot calculate realized PnL: total overflow");
            self.inner.borrow_mut().pending_calcs.insert(instrument_id);
            return None;
        };
        Some(total)
    }

    fn position_visible(&self, instrument: &InstrumentAny, position: &Position) -> bool {
        instrument.moex_derivative_lifetime().is_none()
            || position.history_visible_at(instrument, self.clock.borrow().timestamp_ns())
    }

    fn get_price(&self, position: &Position) -> Option<Price> {
        if position.instrument_id.venue.as_str() == "MOEX"
            && let Some(instrument) = self.cache.borrow().instrument(&position.instrument_id)
            && !self.position_visible(instrument, position)
        {
            return None;
        }
        self.price_for_side(&position.instrument_id, position.side)
    }

    fn price_for_side(&self, instrument_id: &InstrumentId, side: PositionSide) -> Option<Price> {
        let cache = self.cache.borrow();

        let price_type = match side {
            PositionSide::Long => PriceType::Bid,
            PositionSide::Short => PriceType::Ask,
            PositionSide::Flat => {
                log::error!("Cannot get price for invalid position side {side}");
                return None;
            }
        };

        // A price at or below zero is valid where the instrument allows it
        let instrument = cache.instrument(instrument_id);
        let cutoff = instrument
            .and_then(InstrumentAny::moex_derivative_lifetime)
            .map(|_| self.clock.borrow().timestamp_ns());

        if let (Some(at), Some(item)) = (cutoff, instrument)
            && item.ts_init() > at
        {
            return None;
        }

        let visible = |price: &ValuationPrice| {
            price.visible(instrument) && cutoff.is_none_or(|at| price.received <= at)
        };
        let on_grid = |price: Price| {
            instrument.is_none_or(|item| item.matches_required_price_increment(price))
        };
        let is_valid = |price: &Price| {
            !price.is_sentinel()
                && (price.is_positive()
                    || instrument.is_some_and(Instrument::allows_negative_price))
        };
        let valid_observation = |price: &Price| on_grid(*price) && is_valid(price);
        let mark_price = if self.config.use_mark_prices {
            cache
                .mark_price(instrument_id)
                .map(|mark| ValuationPrice::point(mark.value, mark.ts_event, mark.ts_init))
        } else {
            None
        };
        // An empty quote side can arrive as a zero price with zero size, so a price at or below
        // zero counts only with size behind it
        let quote_price = || {
            cache.quote(instrument_id).and_then(|quote| {
                if instrument.is_some_and(|item| !item.meets_quote_rules(quote)) {
                    return None;
                }
                let (price, size) = match price_type {
                    PriceType::Bid => (quote.bid_price, quote.bid_size),
                    _ => (quote.ask_price, quote.ask_size),
                };
                (is_valid(&price) && (price.as_decimal() > Decimal::ZERO || size.is_positive()))
                    .then_some(ValuationPrice::point(price, quote.ts_event, quote.ts_init))
            })
        };
        let current = mark_price
            .filter(|mark| visible(mark) && is_valid(&mark.value))
            .or_else(|| quote_price().filter(visible))
            .or_else(|| {
                cache
                    .trade(instrument_id)
                    .filter(|trade| instrument.is_none_or(|item| item.meets_trade_rules(trade)))
                    .filter(|trade| is_valid(&trade.price))
                    .map(|trade| ValuationPrice::point(trade.price, trade.ts_event, trade.ts_init))
                    .filter(visible)
            })
            .or_else(|| {
                self.inner
                    .borrow()
                    .bar_close_prices
                    .get(instrument_id)
                    .filter(|price| visible(price) && valid_observation(&price.value))
                    .copied()
            });

        let key = (*instrument_id, side);
        let mut inner = self.inner.borrow_mut();
        if let Some(price) = current {
            inner.last_prices.insert(key, price);
            inner.stale_prices.remove(&key);
            Some(price.value)
        } else if let Some(price) = inner.last_prices.get(&key).copied().filter(visible) {
            inner.stale_prices.insert(key);
            Some(price.value)
        } else {
            inner.last_prices.remove(&key);
            inner.stale_prices.remove(&key);
            None
        }
    }

    fn calculate_xrate_to_base(
        &self,
        instrument: &InstrumentAny,
        account: &AccountAny,
        source_currency: Currency,
    ) -> Option<Decimal> {
        if !self.config.convert_to_account_base_currency {
            return Some(Decimal::ONE); // No conversion needed
        }

        let base_currency = match account.base_currency() {
            Some(base_currency) => base_currency,
            None => return Some(Decimal::ONE),
        };

        self.calculate_xrate(instrument.id().venue, source_currency, base_currency, true)
    }

    fn valuation_xrate(
        &self,
        venue: Venue,
        source: Currency,
        target: Currency,
        age: u64,
        allow_stale: bool,
    ) -> Option<Decimal> {
        let snapshot = self.snapshot_xrates.as_ref();
        let now = snapshot.map_or_else(|| self.clock.borrow().timestamp_ns(), |s| s.at);
        let start = UnixNanos::from(now.as_u64().saturating_sub(age));
        let current = self.cache.borrow().try_get_xrate_in_window(
            venue,
            source,
            target,
            PriceType::Mid,
            start,
            now,
        );
        let key = (venue, source, target);
        let mut inner = self.inner.borrow_mut();

        match current {
            Ok(Some(rate)) if rate > Decimal::ZERO => {
                inner.last_xrates.insert(key, (now, rate));
                return Some(rate);
            }
            Err(e) => log::error!("Failed to calculate valuation exchange rate: {e}"),
            Ok(_) => {}
        }

        // Only snapshots can report that their conversion used a carried rate.
        let snapshot = snapshot?;
        let (at, rate) = inner.last_xrates.get(&key)?;
        if !allow_stale || *at > now {
            return None;
        }
        snapshot.stale.borrow_mut().insert(source);
        Some(*rate)
    }

    fn calculate_xrate(
        &self,
        venue: Venue,
        source_currency: Currency,
        target_currency: Currency,
        allow_stale: bool,
    ) -> Option<Decimal> {
        if source_currency == target_currency {
            return Some(Decimal::ONE);
        }

        if let Some(age) = self.config.max_valuation_xrate_age_ns {
            return self.valuation_xrate(
                venue,
                source_currency,
                target_currency,
                age.get(),
                allow_stale,
            );
        }

        // Undated marks cannot establish when a MOEX conversion became observable.
        if venue.as_str() == "MOEX" {
            return self.valuation_xrate(
                venue,
                source_currency,
                target_currency,
                u64::MAX,
                allow_stale,
            );
        }

        let cache = self.cache.borrow();
        let mark_xrate = if self.config.use_mark_xrates {
            cache
                .get_mark_xrate(source_currency, target_currency)
                .and_then(|xrate| Decimal::try_from(xrate).ok())
        } else {
            None
        };
        let current = mark_xrate
            .filter(|xrate| *xrate > Decimal::ZERO)
            .or_else(|| {
                cache
                    .get_xrate(venue, source_currency, target_currency, PriceType::Mid)
                    .filter(|xrate| *xrate > Decimal::ZERO)
            });
        drop(cache);

        let key = (venue, source_currency, target_currency);
        let mut inner = self.inner.borrow_mut();
        if let Some(xrate) = current {
            inner.last_xrates.insert(key, (UnixNanos::default(), xrate));
            inner.stale_xrates.remove(&key);
            Some(xrate)
        } else if allow_stale && let Some((_, xrate)) = inner.last_xrates.get(&key).copied() {
            inner.stale_xrates.insert(key);
            Some(xrate)
        } else {
            inner.stale_xrates.remove(&key);
            None
        }
    }

    // Pairs with `calculate_xrate_to_base`, which yields a unit rate when conversion is disabled:
    // the output currency must ignore the account base currency for the same reason, otherwise a
    // native cost-currency amount is labeled with a currency it was never converted into.
    fn conversion_base_currency(&self, account: &AccountAny) -> Option<Currency> {
        if self.config.convert_to_account_base_currency {
            account.base_currency()
        } else {
            None
        }
    }
}

fn checked_add_money(lhs: Money, rhs: Money, context: &str) -> Option<Money> {
    if lhs.currency != rhs.currency {
        log::error!(
            "Cannot calculate {context}: currency mismatch {} vs {}",
            lhs.currency,
            rhs.currency
        );
        return None;
    }

    match lhs.checked_add(rhs) {
        Some(total) => Some(total),
        None => {
            log::error!("Cannot calculate {context}: total exceeds Money bounds");
            None
        }
    }
}

fn checked_add_money_map(
    totals: &mut IndexMap<Currency, Money>,
    money: Money,
    context: &str,
) -> Option<()> {
    let currency = money.currency;
    match totals.get_mut(&currency) {
        Some(total) => *total = checked_add_money(*total, money, context)?,
        None => {
            totals.insert(currency, money);
        }
    }
    Some(())
}

fn checked_add_decimal_map(
    totals: &mut IndexMap<Currency, Decimal>,
    currency: Currency,
    amount: Decimal,
) -> Option<()> {
    let total = totals.entry(currency).or_default();
    *total = total.checked_add(amount).or_else(|| {
        log::error!("Cannot aggregate {currency} values: Decimal overflow");
        None
    })?;

    Some(())
}

fn pnl_currency_is_compatible(
    base_currency: Option<Currency>,
    output_currency: Currency,
    source_currency: Currency,
) -> bool {
    if base_currency.is_none() && source_currency != output_currency {
        log::error!(
            "Cannot calculate realized PnL: records have different cost currencies \
            ({output_currency} vs {source_currency})"
        );
        false
    } else {
        true
    }
}

fn account_reports_cash(account: &AccountAny) -> bool {
    matches!(account, AccountAny::Margin(_))
        && account_reports_marker(account, BALANCES_ARE_CASH_INFO_KEY)
}

fn account_reports_equity(account: &AccountAny) -> bool {
    account_reports_marker(account, BALANCES_ARE_EQUITY_INFO_KEY)
}

// A calculated account updates its balances from fills, so what the venue said of them lapses
fn account_reports_marker(account: &AccountAny, key: &str) -> bool {
    !account.calculated_account_state()
        && account
            .events_ref()
            .last()
            .and_then(|event| event.info.as_ref())
            .and_then(|info| info.get_bool(key))
            == Some(true)
}

// The account of a position on the venue, an open one before a closed one. Among the open ones, an
// account which says what its balances hold goes first, the lowest ID when several do
fn venue_position_account_id(cache: &Cache, venue: Venue) -> Option<AccountId> {
    let open = cache.positions_open(Some(&venue), None, None, None, None);
    open.iter()
        .map(|position| position.account_id)
        .filter(|id| {
            cache.account_ref(id).is_some_and(|account| {
                account_reports_cash(&account) || account_reports_equity(&account)
            })
        })
        .min()
        .or_else(|| open.first().map(|position| position.account_id))
        .or_else(|| {
            cache
                .positions(Some(&venue), None, None, None, None)
                .first()
                .map(|position| position.account_id)
        })
}

// Replaces what `tracked` holds for the venue and account
fn set_missing_prices(
    tracked: &mut MissingPrices,
    venue: Venue,
    account_id: Option<AccountId>,
    unpriced: &AHashSet<InstrumentId>,
) {
    let observations = tracked.entry(venue).or_default();
    if unpriced.is_empty() {
        observations.remove(&account_id);
    } else {
        observations.insert(account_id, unpriced.clone());
    }

    if observations.is_empty() {
        tracked.remove(&venue);
    }
}

// Adds what a cash-reporting account has accrued and not yet received as cash
fn add_accrued_balances(
    account: &AccountAny,
    cache: &Cache,
    values: &mut IndexMap<Currency, Decimal>,
) -> Option<()> {
    if !account_reports_cash(account) {
        return Some(());
    }

    let Some(accrued) = account
        .events_ref()
        .last()
        .and_then(|event| event.info.as_ref())
        .and_then(|info| info.get(BALANCES_ACCRUED_INFO_KEY))
        .and_then(|value| value.as_object())
    else {
        return Some(());
    };

    for (code, amount) in accrued {
        let currency = Currency::try_from_str(code).or_else(|| {
            cache
                .currencies()
                .find(|currency| currency.code.as_str() == code)
                .copied()
        });
        let parsed = currency.zip(
            amount
                .as_str()
                .and_then(|text| text.parse::<Decimal>().ok()),
        );

        let Some((currency, amount)) = parsed else {
            log::error!(
                "Invalid accrued balance for {}: {code} {amount}",
                account.id()
            );
            return None;
        };

        if !values.contains_key(&currency)
            && Money::from_decimal_native(amount, currency).is_ok_and(|money| money.is_zero())
        {
            continue;
        }

        checked_add_decimal_map(values, currency, amount)?;
    }

    Some(())
}

// Cash valuation takes one account on its own: in a sum over several accounts, the whole value of
// a holding would add to another account's balance
fn scope_reports_cash(account_id: Option<&AccountId>, cache: &Cache) -> bool {
    account_id
        .and_then(|id| cache.account_ref(id))
        .is_some_and(|account| account_reports_cash(&account))
}

fn position_is_fiat_pair(position: &Position) -> bool {
    position.is_currency_pair
        && position.quote_currency.currency_type == CurrencyType::Fiat
        && position
            .base_currency
            .is_some_and(|currency| currency.currency_type == CurrencyType::Fiat)
}

// Cash balances already hold a fiat pair in its two currencies, and futures variation as it accrues
fn position_is_in_cash_balance(position: &Position, cache: &Cache) -> bool {
    match position.instrument_class {
        InstrumentClass::Spot => position_is_fiat_pair(position),
        InstrumentClass::Future | InstrumentClass::FuturesSpread => true,
        class => class.is_premium_based() && position_has_futures_style_premium(position, cache),
    }
}

fn position_has_futures_style_premium(position: &Position, cache: &Cache) -> bool {
    cache
        .instrument(&position.instrument_id)
        .is_some_and(|instrument| {
            instrument.premium_style() == Some(OptionPremiumStyle::FuturesStyle)
        })
}

// A holding paid for with cash is missing from a cash balance
fn position_is_paid_with_cash(position: &Position, cache: &Cache) -> bool {
    match position.instrument_class {
        InstrumentClass::Spot => !position_is_fiat_pair(position),
        InstrumentClass::Bond => true,
        class => class.is_premium_based() && !position_has_futures_style_premium(position, cache),
    }
}

// Margin equity adds the mark value of these positions in place of their unrealized PnL
fn position_uses_margin_mark(position: &Position, reports_cash: bool, cache: &Cache) -> bool {
    position_uses_premium_mark(position, cache)
        || reports_cash && position_is_paid_with_cash(position, cache)
}

fn position_uses_premium_mark(position: &Position, cache: &Cache) -> bool {
    position.instrument_class.is_premium_based()
        && !position_uses_option_variation(position, cache)
        && cache
            .account_ref(&position.account_id)
            .is_some_and(|account| account.calculated_account_state())
}

fn position_uses_option_variation(position: &Position, cache: &Cache) -> bool {
    position.instrument_class.is_premium_based()
        && position_has_futures_style_premium(position, cache)
        && cache
            .account_ref(&position.account_id)
            .is_some_and(|account| account.calculated_account_state())
}

// Round only the adjustment and apply the Money bounds after it offsets the exact balance
#[allow(
    clippy::useless_conversion,
    reason = "MoneyRaw is i64 or i128 depending on precision mode"
)]
fn add_amounts(
    equity: &mut IndexMap<Currency, Money>,
    amounts: IndexMap<Currency, Decimal>,
    is_margin: bool,
    exact: &AHashSet<Currency>,
) -> Option<()> {
    for (currency, amount) in amounts {
        let balance = equity
            .entry(currency)
            .or_insert_with(|| Money::zero(currency));

        if !raw_scales_match(balance.currency.precision, currency.precision) {
            log::error!("Cannot calculate equity: incompatible scales for {currency}");
            return None;
        }

        let requires_exact = exact.contains(&currency);
        let precision = if is_margin || requires_exact {
            currency.precision.max(FIXED_PRECISION)
        } else {
            currency.precision
        };

        // Preserve sub-kopeck bond marks and reject any loss at the native scale.
        if requires_exact && amount.normalize().scale() > u32::from(precision) {
            log::error!("Cannot calculate exact {currency} equity at precision {precision}");
            return None;
        }

        let exponent = -i8::try_from(amount.scale()).ok()?;
        let adjustment = mantissa_exponent_to_fixed_i128(amount.mantissa(), exponent, precision)
            .inspect_err(|e| log::error!("Cannot convert {currency} equity adjustment: {e}"))
            .ok()?;
        let total = i128::from(balance.raw())
            .checked_add(adjustment)
            .and_then(|raw| MoneyRaw::try_from(raw).ok())
            .and_then(|raw| Money::from_raw_checked(raw, balance.currency).ok());

        let Some(total) = total else {
            log::error!("Cannot calculate equity: {currency} total exceeds Money bounds");
            return None;
        };

        *balance = total;
    }
    Some(())
}

fn decimal_map_to_money(
    map: IndexMap<Currency, Decimal>,
    amount_to_money: impl Fn(Decimal, Currency) -> CorrectnessResult<Money>,
) -> Option<IndexMap<Currency, Money>> {
    map.into_iter()
        .map(|(currency, amount)| {
            amount_to_money(amount, currency)
                .map(|money| (currency, money))
                .inspect_err(|e| log::error!("Cannot convert {currency} amount to Money: {e}"))
        })
        .collect::<Result<_, _>>()
        .ok()
}

fn update_quote_tick(
    cache: &Rc<RefCell<Cache>>,
    clock: &Rc<RefCell<dyn Clock>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    quote: &QuoteTick,
) {
    update_instrument_id(cache, clock, inner, config, &quote.instrument_id);
}

fn update_bar(
    cache: &Rc<RefCell<Cache>>,
    clock: &Rc<RefCell<dyn Clock>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    bar: &Bar,
) {
    if bar.bar_type.spec().price_type == PriceType::Index {
        return;
    }

    let instrument_id = bar.bar_type.instrument_id();
    inner.borrow_mut().bar_close_prices.insert(
        instrument_id,
        ValuationPrice {
            value: bar.close,
            event: bar.ts_event,
            received: bar.ts_init,
            bar_close: true,
        },
    );
    update_instrument_id(cache, clock, inner, config, &instrument_id);
}

pub(crate) fn resolve_account<'a>(
    cache: &'a Cache,
    venue: Option<&Venue>,
    account_id: Option<&AccountId>,
) -> Option<AccountRef<'a>> {
    match (account_id, venue) {
        (Some(account_id), _) => cache.account(account_id),
        (None, Some(venue)) => cache.account_for_venue(venue),
        (None, None) => None,
    }
}

/// Account for an instrument. For instruments routed through an execution provider, the account
/// uses the provider venue (e.g. `IB`) while the instrument carries the exchange
/// MIC (e.g. `IBIS`); on venue miss, fall back to the position-owning account.
fn resolve_account_for_instrument<'a>(
    cache: &'a Cache,
    instrument_id: &InstrumentId,
    account_id: Option<&AccountId>,
) -> Option<AccountRef<'a>> {
    match account_id {
        Some(id) => cache.account(id),
        None => cache.account_for_venue(&instrument_id.venue).or_else(|| {
            cache
                .positions(None, Some(instrument_id), None, None, None)
                .into_iter()
                .next()
                .and_then(|p| cache.account(&p.account_id))
        }),
    }
}

fn wallet_order_reserves_balance(order: &OrderAny) -> bool {
    order.is_open() || order.is_inflight()
}

fn wallet_reservation_orders<'a>(
    cache: &'a Cache,
    instrument_id: &InstrumentId,
    account_id: AccountId,
) -> Vec<OrderRef<'a>> {
    let mut client_order_ids = BTreeSet::new();
    client_order_ids.extend(cache.iter_client_order_ids_open(
        None,
        Some(instrument_id),
        None,
        Some(&account_id),
    ));
    client_order_ids.extend(cache.iter_client_order_ids_inflight(
        None,
        Some(instrument_id),
        None,
        Some(&account_id),
    ));

    client_order_ids
        .into_iter()
        .filter_map(|client_order_id| cache.order(&client_order_id))
        .filter(|order| wallet_order_reserves_balance(order))
        .collect()
}

// A new per-lot requirement changes both working-order and net-position
// collateral even if no order or position event accompanies the definition.
fn refresh_futures_margin(
    cache: &Rc<RefCell<Cache>>,
    clock: &Rc<RefCell<dyn Clock>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    instrument: &InstrumentAny,
) {
    let id = instrument.id();
    let now = clock.borrow().timestamp_ns();
    let account_ids: IndexSet<_> = {
        let cache = cache.borrow();

        if instrument.ts_init() > now
            || cache.instrument(&id).is_none_or(|current| {
                current.ts_init() != instrument.ts_init() || current.info() != instrument.info()
            })
        {
            return;
        }
        let mut ids = IndexSet::new();

        for order in cache.orders_open(None, Some(&id), None, None, None) {
            if let Some(account_id) = order.account_id() {
                ids.insert(account_id);
            }
        }

        for position in cache.positions_open(None, Some(&id), None, None, None) {
            ids.insert(position.account_id);
        }
        ids
    };

    for account_id in account_ids {
        let state = {
            let cache = cache.borrow();
            let Some(account) = cache.account(&account_id) else {
                continue;
            };
            let AccountAny::Margin(margin) = &*account else {
                continue;
            };

            if !AccountsManager::reserves_futures_position(margin, instrument) {
                continue;
            }
            let orders = cache.orders_open(None, Some(&id), None, Some(&account_id), None);
            let orders: Vec<_> = orders.iter().map(|order| &**order).collect();
            let Some((AccountAny::Margin(updated), state)) = inner
                .borrow()
                .accounts
                .update_orders(&account, instrument, &orders, now)
            else {
                log::error!("Cannot refresh futures collateral for {id} on {account_id}");
                continue;
            };

            if updated.margins.get(&id) == margin.margins.get(&id) {
                continue;
            }
            state
        };
        update_account(clock, cache, inner, config, &state);
    }
}

fn update_instrument_id(
    cache: &Rc<RefCell<Cache>>,
    clock: &Rc<RefCell<dyn Clock>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    instrument_id: &InstrumentId,
) {
    inner
        .borrow_mut()
        .unrealized_pnls
        .shift_remove(instrument_id);

    if inner.borrow().initialized || !inner.borrow().pending_calcs.contains(instrument_id) {
        return;
    }

    let instrument = match cache.borrow().instrument(instrument_id) {
        Some(instrument) => instrument.clone(),
        None => {
            log::error!("Cannot update tick: no instrument found for {instrument_id}");
            return;
        }
    };

    let mut by_account: IndexMap<AccountId, (Vec<OrderAny>, Vec<Position>)> = IndexMap::new();
    {
        let cache_ref = cache.borrow();
        for order in cache_ref
            .orders_open(None, Some(instrument_id), None, None, None)
            .iter()
            .map(|o| (*o).clone())
        {
            if let Some(account_id) = order.account_id() {
                by_account.entry(account_id).or_default().0.push(order);
            }
        }

        for position in cache_ref
            .positions_open(None, Some(instrument_id), None, None, None)
            .iter()
            .map(|p| (*p).clone())
        {
            by_account
                .entry(position.account_id)
                .or_default()
                .1
                .push(position);
        }

        if by_account.is_empty()
            && let Some(account) =
                resolve_account_for_instrument(&cache_ref, instrument_id, None).map(|a| a.cloned())
        {
            by_account.entry(account.id()).or_default();
        }
    }

    if by_account.is_empty() {
        log::error!(
            "Cannot update tick: no account registered for {}",
            instrument_id.venue
        );
        return;
    }

    let ts_event = clock.borrow().timestamp_ns();
    let (ok, has_margin_positions) =
        update_pending_accounts(cache, inner, &instrument, by_account, ts_event);

    let portfolio_clone = Portfolio {
        snapshot_xrates: None,
        clock: Rc::clone(clock),
        cache: Rc::clone(cache),
        inner: Rc::clone(inner),
        config,
    };

    let result_unrealized_pnl: Option<Money> =
        portfolio_clone.calculate_unrealized_pnl(instrument_id, None, None, None);

    if ok && (!has_margin_positions || result_unrealized_pnl.is_some()) {
        let mut inner = inner.borrow_mut();
        inner.pending_calcs.remove(instrument_id);
        inner.initialized = inner.pending_calcs.is_empty();
    }
}

fn update_pending_accounts(
    cache: &Rc<RefCell<Cache>>,
    inner: &Rc<RefCell<PortfolioState>>,
    instrument: &InstrumentAny,
    by_account: IndexMap<AccountId, (Vec<OrderAny>, Vec<Position>)>,
    ts_event: UnixNanos,
) -> (bool, bool) {
    let mut ok = true;
    let mut has_margin_positions = false;

    for (account_id, (orders, positions)) in by_account {
        let Some(mut account) = cache.borrow().account(&account_id).map(|a| a.cloned()) else {
            log::error!("Cannot update tick: no account registered for {account_id}");
            ok = false;
            continue;
        };

        has_margin_positions |= matches!(account, AccountAny::Margin(_) if !positions.is_empty());

        if matches!(account, AccountAny::Cash(_) | AccountAny::Margin(_))
            && !account.calculated_account_state()
        {
            continue;
        }

        let orders = if matches!(account, AccountAny::Wallet(_)) {
            wallet_reservation_orders(&cache.borrow(), &instrument.id(), account_id)
                .into_iter()
                .map(|order| (*order).clone())
                .collect()
        } else {
            orders
        };

        let orders_refs: Vec<&OrderAny> = orders.iter().collect();
        let mut account_updated = inner
            .borrow()
            .accounts
            .update_orders_in_place(&mut account, instrument, &orders_refs, ts_event)
            .is_some();

        if !account_updated {
            ok = false;
        }

        if let AccountAny::Margin(margin_account) = &mut account {
            let positions_updated = inner
                .borrow()
                .accounts
                .update_positions_in_place(
                    margin_account,
                    instrument,
                    positions.iter().collect(),
                    ts_event,
                )
                .is_some();
            account_updated |= positions_updated;
            ok &= positions_updated;
        }

        if account_updated {
            cache.borrow_mut().update_account(&account).unwrap();
        }
    }

    (ok, has_margin_positions)
}

// An emulated stop cancelled before release has no broker wallet transition.
// Bind this exception to the cached terminal event, never to a missing account alone.
fn local_stop_cancellation(cache: &Cache, event: &OrderEventAny) -> bool {
    let OrderEventAny::Canceled(cancel) = event else {
        return false;
    };
    !cancel.reconciliation
        && cancel.account_id.is_none()
        && cancel.venue_order_id.is_none()
        && cache.order(&cancel.client_order_id).is_some_and(|order| {
            order.instrument_id() == cancel.instrument_id
                && order.strategy_id() == cancel.strategy_id
                && order.trader_id() == cancel.trader_id
                && matches!(
                    order.order_type(),
                    OrderType::StopLimit | OrderType::LimitIfTouched
                )
                && order.emulation_trigger().is_some()
                && order.account_id().is_none()
                && order.venue_order_id().is_none()
                && order.is_canceled()
                && order.last_event().event_id() == cancel.event_id
        })
}

fn update_order(
    cache: &Rc<RefCell<Cache>>,
    clock: &Rc<RefCell<dyn Clock>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    event: &OrderEventAny,
    source: OrderUpdateSource,
) {
    if event.account_id().is_some_and(|account| {
        let state = inner.borrow();
        state.owns_bond_positions(account)
            && cache
                .borrow()
                .instrument(&event.instrument_id())
                .is_some_and(|i| i.instrument_class() == InstrumentClass::Bond)
            || state.dated_futures_observation_accounts.get(&account)
                == Some(&event.instrument_id())
            || state
                .dated_mixed_observation_accounts
                .get(&account)
                .is_some_and(|instruments| instruments.contains(&event.instrument_id()))
    }) {
        // The dated owner already applied the wallet and cache transition.
        // Never recalculate margin or book cash from these topic observations.
        return;
    }

    if cache
        .borrow()
        .instrument(&event.instrument_id())
        .is_some_and(|instrument| instrument.instrument_class() == InstrumentClass::Bond)
    {
        if local_stop_cancellation(&cache.borrow(), event) {
            return;
        }
        // Broker-reported cash already includes settlement and fees. The
        // subsequent AccountState supplies the dated basis for PnL queries.
        if event.account_id().is_some_and(|id| {
            cache
                .borrow()
                .account(&id)
                .is_some_and(|account| !account.calculated_account_state())
        }) {
            return;
        }
        log::error!(
            "Ignoring generic bond portfolio order event; dated financial accounting required"
        );
        return;
    }
    let mut mark_pre_position_fill_event = None;

    update_recorded_closes_for_order(cache, inner, config, event);
    if let OrderEventAny::Filled(order_filled) = event {
        match source {
            OrderUpdateSource::Endpoint => {
                mark_pre_position_fill_event = Some(order_filled.event_id);
            }
            OrderUpdateSource::Topic => {
                if inner
                    .borrow_mut()
                    .pre_position_fill_events
                    .remove(&order_filled.event_id)
                {
                    return;
                }
            }
        }
    }

    let account_id = match event.account_id() {
        Some(account_id) => account_id,
        None => {
            return; // No Account Assigned
        }
    };

    // Scoped borrow: must drop before taking the account out of the cache
    let (instrument, calculate_account_state, is_wallet) = {
        let cache_ref = cache.borrow();

        let account = match cache_ref.try_account(&account_id) {
            Ok(account) => account,
            Err(e) => {
                log::error!("Cannot update order: {e}");
                return;
            }
        };

        let (calculate_account_state, is_wallet) = match &*account {
            AccountAny::Margin(margin_account) => {
                (margin_account.base.calculate_account_state, false)
            }
            AccountAny::Cash(cash_account) => (cash_account.base.calculate_account_state, false),
            AccountAny::Betting(betting_account) => {
                (betting_account.base.calculate_account_state, false)
            }
            AccountAny::Wallet(wallet_account) => {
                (wallet_account.base.calculate_account_state, true)
            }
        };

        if !calculate_account_state && !is_wallet {
            return;
        }

        match event {
            OrderEventAny::Submitted(_)
            | OrderEventAny::Accepted(_)
            | OrderEventAny::Canceled(_)
            | OrderEventAny::Expired(_)
            | OrderEventAny::Rejected(_)
            | OrderEventAny::Triggered(_)
            | OrderEventAny::PendingUpdate(_)
            | OrderEventAny::PendingCancel(_)
            | OrderEventAny::ModifyDenied(_)
            | OrderEventAny::ModifyRejected(_)
            | OrderEventAny::CancelDenied(_)
            | OrderEventAny::CancelRejected(_)
            | OrderEventAny::Updated(_)
            | OrderEventAny::Filled(_)
            | OrderEventAny::FillVoided(_) => {}
            _ => {
                return;
            }
        }

        let order = cache_ref.order(&event.client_order_id());
        if order.is_none() && !matches!(event, OrderEventAny::Filled(_)) {
            log::error!(
                "Cannot update order: {} not found in the cache",
                event.client_order_id()
            );
            return; // No Order Found
        }

        if !is_wallet
            && matches!(event, OrderEventAny::Rejected(_))
            && order.is_some_and(|order| {
                !matches!(
                    (order.order_type(), order.ts_accepted()),
                    (OrderType::StopLimit, _)
                        | (
                            OrderType::LimitIfTouched | OrderType::TrailingStopLimit,
                            Some(_)
                        )
                )
            })
        {
            return; // No change to account state
        }

        let instrument = if let Some(instrument) = cache_ref.instrument(&event.instrument_id()) {
            instrument.clone()
        } else {
            log::error!(
                "Cannot update order: no instrument found for {}",
                event.instrument_id()
            );
            return;
        };

        (instrument, calculate_account_state, is_wallet)
    };

    let mut working_account = match take_or_clone_account(cache, account_id) {
        Some(account) => account,
        None => {
            log::error!(
                "Cannot update order: {}",
                AccountLookupError::not_found(account_id)
            );
            return;
        }
    };

    if let OrderEventAny::Filled(order_filled) = event
        && calculate_account_state
    {
        if !instrument.is_spread() {
            let (post_balance, result) =
                inner
                    .borrow()
                    .accounts
                    .update_balances(working_account, &instrument, order_filled);
            working_account = post_balance;

            if let Err(e) = result {
                log::error!("{e}");
                inner
                    .borrow_mut()
                    .balance_error
                    .get_or_insert_with(|| e.to_string());
                cache.borrow_mut().cache_account_owned(working_account);
                inner
                    .borrow_mut()
                    .pre_position_fill_events
                    .extend(mark_pre_position_fill_event);
                return;
            }
        }

        cache.borrow_mut().cache_account_owned(working_account);

        let portfolio_clone = Portfolio {
            snapshot_xrates: None,
            clock: Rc::clone(clock),
            cache: Rc::clone(cache),
            inner: Rc::clone(inner),
            config,
        };

        match portfolio_clone.calculate_unrealized_pnl(
            &order_filled.instrument_id,
            None,
            Some(&account_id),
            None,
        ) {
            Some(unrealized_pnl) => {
                inner
                    .borrow_mut()
                    .unrealized_pnls
                    .insert(event.instrument_id(), unrealized_pnl);
            }
            None => {
                // The callee already logged the cause and marked the instrument pending; the
                // usual cause is a book-only run with no price yet, which is not an error
                log::debug!(
                    "Failed to calculate unrealized PnL for {}, marking as pending",
                    event.instrument_id()
                );
            }
        }

        let Some(restored_account) = take_or_clone_account(cache, account_id) else {
            log::error!(
                "Cannot finish fill account update: account {account_id} could not be restored"
            );
            return;
        };
        working_account = restored_account;
    } else if let OrderEventAny::FillVoided(fill_voided) = event
        && calculate_account_state
    {
        cache.borrow_mut().cache_account_owned(working_account);

        let portfolio = Portfolio {
            snapshot_xrates: None,
            clock: Rc::clone(clock),
            cache: Rc::clone(cache),
            inner: Rc::clone(inner),
            config,
        };
        {
            let cache_ref = cache.borrow();
            let positions =
                cache_ref.positions_open(None, Some(&fill_voided.instrument_id), None, None, None);
            let positions: Vec<&Position> = positions.iter().map(|position| &**position).collect();
            portfolio.update_net_position(&fill_voided.instrument_id, &positions);
        }

        if let Some(pnl) =
            portfolio.calculate_unrealized_pnl(&fill_voided.instrument_id, None, None, None)
        {
            inner
                .borrow_mut()
                .unrealized_pnls
                .insert(fill_voided.instrument_id, pnl);
        } else {
            inner
                .borrow_mut()
                .unrealized_pnls
                .shift_remove(&fill_voided.instrument_id);
        }

        let _ = portfolio.calculate_realized_pnl(&fill_voided.instrument_id, None, None);

        if !is_wallet {
            log::debug!("Updated {event}");
            return;
        }

        let Some(restored_account) = take_or_clone_account(cache, account_id) else {
            log::error!(
                "Cannot recalculate Wallet reservations: account {account_id} was not restored after fill void"
            );
            return;
        };
        working_account = restored_account;
    }

    // AccountsManager only takes shared cache borrows, so orders stay borrowed from the cache
    let account_state = {
        let cache_ref = cache.borrow();

        let orders_open = if is_wallet {
            wallet_reservation_orders(&cache_ref, &event.instrument_id(), account_id)
        } else {
            cache_ref.orders_open(
                None,
                Some(&event.instrument_id()),
                None,
                Some(&account_id),
                None,
            )
        };

        let orders_open_refs: Vec<&OrderAny> = orders_open.iter().map(|order| &**order).collect();

        inner.borrow().accounts.update_orders_in_place(
            &mut working_account,
            &instrument,
            &orders_open_refs,
            clock.borrow().timestamp_ns(),
        )
    };

    let is_fill = matches!(event, OrderEventAny::Filled(_));
    let suppress_margin_fill_account_state =
        is_fill && matches!(working_account, AccountAny::Margin(_));
    let publish_account_state = !matches!(source, OrderUpdateSource::Endpoint) && !is_fill;

    if !publish_account_state
        && !suppress_margin_fill_account_state
        && let Some(account_state) = account_state.as_ref()
        && let Err(e) = working_account.apply(account_state.clone())
    {
        log::error!("Cannot apply generated account state: {e}");
    }

    let updated_account_id = working_account.id();

    if account_state.is_some() || matches!(event, OrderEventAny::Filled(_)) {
        if let Err(e) = cache.borrow_mut().update_account_owned(working_account) {
            log::error!("Cannot persist updated account {updated_account_id}: {e}");
            return;
        }
    } else {
        cache.borrow_mut().cache_account_owned(working_account);
    }

    // Consumed by the matching `events.order.*` topic handler; engine publishes after every endpoint send
    if let Some(event_id) = mark_pre_position_fill_event {
        inner.borrow_mut().pre_position_fill_events.insert(event_id);
    }

    if let Some(account_state) = account_state {
        if publish_account_state {
            update_account(clock, cache, inner, config, &account_state);
        }
    } else {
        log::debug!("Added pending calculation for {}", instrument.id());
        inner.borrow_mut().pending_calcs.insert(instrument.id());
    }

    log::debug!("Updated {event}");
}

fn take_or_clone_account(cache: &Rc<RefCell<Cache>>, account_id: AccountId) -> Option<AccountAny> {
    let account = cache.borrow_mut().take_account(&account_id);

    account.or_else(|| cache.borrow().account_owned(&account_id))
}

fn on_order_event(
    cache: &Rc<RefCell<Cache>>,
    clock: &Rc<RefCell<dyn Clock>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    event: &OrderEventAny,
) {
    if let OrderEventAny::Filled(order_filled) = event {
        inner
            .borrow_mut()
            .pre_position_fill_events
            .remove(&order_filled.event_id);
        return;
    }

    let account_id = match event.account_id() {
        Some(account_id) => account_id,
        None => return,
    };

    let is_wallet = cache
        .borrow()
        .account(&account_id)
        .is_some_and(|account| matches!(&*account, AccountAny::Wallet(_)));

    match event {
        OrderEventAny::Accepted(_)
        | OrderEventAny::Canceled(_)
        | OrderEventAny::Expired(_)
        | OrderEventAny::Rejected(_)
        | OrderEventAny::Updated(_) => {}
        OrderEventAny::Submitted(_)
        | OrderEventAny::Triggered(_)
        | OrderEventAny::PendingUpdate(_)
        | OrderEventAny::PendingCancel(_)
        | OrderEventAny::ModifyDenied(_)
        | OrderEventAny::ModifyRejected(_)
        | OrderEventAny::CancelDenied(_)
        | OrderEventAny::CancelRejected(_)
        | OrderEventAny::FillVoided(_)
            if is_wallet => {}
        _ => return,
    }

    let account_state = cache
        .borrow()
        .account(&account_id)
        .and_then(|account| account.last_event());

    if let Some(account_state) = account_state {
        update_account(clock, cache, inner, config, &account_state);
    }
}

/// Result of peeking at the cached account inside [`update_position`]: only a margin account
/// with `calculate_account_state` set needs the owned recompute path.
enum AccountPeek {
    MarginRecompute,
    LastEvent(Box<Option<AccountState>>),
    Missing,
}

fn update_position(
    cache: &Rc<RefCell<Cache>>,
    clock: &Rc<RefCell<dyn Clock>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    event: &PositionEvent,
) {
    let instrument_id = event.instrument_id();
    let account_id = event.account_id();

    update_snapshot_timer_state(cache, clock, inner, config, account_id);

    let portfolio_clone = Portfolio {
        snapshot_xrates: None,
        clock: Rc::clone(clock),
        cache: Rc::clone(cache),
        inner: Rc::clone(inner),
        config,
    };

    {
        let cache_ref = cache.borrow();
        let refs = cache_ref.positions_open(None, Some(&instrument_id), None, None, None);
        log::debug!("position fresh from cache -> {refs:?}");
        let positions: Vec<&Position> = refs.iter().map(|r| &**r).collect();
        portfolio_clone.update_net_position(&instrument_id, &positions);
    }

    // The quantity event precedes the broker wallet and dated basis. Never
    // publish the previous account cut as a new valuation for this fill or
    // record the quantity mirror's commissions as the entire realized gain.
    if cache
        .borrow()
        .instrument(&instrument_id)
        .is_some_and(|instrument| instrument.instrument_class() == InstrumentClass::Bond)
        && cache
            .borrow()
            .account(&account_id)
            .is_some_and(|account| !account.calculated_account_state())
    {
        let cache = cache.borrow();
        let mut state = inner.borrow_mut();
        state.unrealized_pnls.shift_remove(&instrument_id);

        if let Some(position) = cache.position(&event_position_id(event)) {
            record_reported_bond_trades(
                &cache,
                &mut state,
                &position,
                clock.borrow().timestamp_ns(),
            );
        }
        return;
    }

    record_closed_position_pnl(cache, inner, config, event);

    if let Some(calculated_unrealized_pnl) =
        portfolio_clone.calculate_unrealized_pnl(&instrument_id, None, None, None)
    {
        inner
            .borrow_mut()
            .unrealized_pnls
            .insert(event.instrument_id(), calculated_unrealized_pnl);
    } else {
        log::debug!(
            "Failed to calculate unrealized PnL for {}, marking as pending",
            event.instrument_id()
        );
        inner
            .borrow_mut()
            .pending_calcs
            .insert(event.instrument_id());
    }

    if !has_bounded_realized_pnl(&portfolio_clone, &instrument_id)
        && portfolio_clone
            .calculate_realized_pnl(&instrument_id, None, None)
            .is_none()
    {
        log::warn!(
            "Failed to calculate realized PnL for {}, marking as pending",
            event.instrument_id()
        );
        inner
            .borrow_mut()
            .pending_calcs
            .insert(event.instrument_id());
    }

    // A PnL-only adjustment such as a funding payment leaves margins unchanged, and the balance
    // change arrives as its own account state, so this publishes that state once instead of
    // recomputing a copy of it under a new event id.
    let pnl_only = matches!(
        event,
        PositionEvent::PositionAdjusted(adjustment) if adjustment.quantity_change.is_none()
    );

    // Peek under a borrow: the account event log grows per fill, so a clone here was O(n)
    let peek = {
        let cache_ref = cache.borrow();
        match cache_ref.account(&account_id) {
            Some(account) => match &*account {
                AccountAny::Margin(margin_account)
                    if margin_account.calculate_account_state && !pnl_only =>
                {
                    AccountPeek::MarginRecompute
                }
                account => AccountPeek::LastEvent(Box::new(account.last_event())),
            },
            None => AccountPeek::Missing,
        }
    };
    let account_state_to_publish = match peek {
        AccountPeek::MarginRecompute => {
            recompute_margin_account(cache, clock, inner, account_id, &instrument_id)
        }
        AccountPeek::LastEvent(last_event) => *last_event,
        AccountPeek::Missing => {
            log::error!(
                "Cannot update position: no account registered for {}",
                event.account_id()
            );
            None
        }
    };

    if let Some(account_state) = account_state_to_publish {
        // A settlement adjusts every open position, so later adjustments find the state published
        let already_published = pnl_only
            && inner
                .borrow()
                .last_published_account_states
                .get(&account_id)
                .is_some_and(|event_id| *event_id == account_state.event_id);

        if !already_published {
            update_account(clock, cache, inner, config, &account_state);
        }
    }
}

fn has_bounded_realized_pnl(portfolio: &Portfolio, instrument_id: &InstrumentId) -> bool {
    let cache = portfolio.cache.borrow();

    let Some(account) = cache.account_for_venue(&instrument_id.venue) else {
        return false;
    };

    let currency = portfolio.conversion_base_currency(&account);
    cache.position_realized_pnl_is_bounded(instrument_id, currency)
}

/// Recalculates the margin account for `instrument_id` from the currently open positions.
///
/// Moves the account out of the cache for the recompute instead of cloning it, then moves it
/// back without a database write when the recompute produces no new state.
fn recompute_margin_account(
    cache: &Rc<RefCell<Cache>>,
    clock: &Rc<RefCell<dyn Clock>>,
    inner: &Rc<RefCell<PortfolioState>>,
    account_id: AccountId,
    instrument_id: &InstrumentId,
) -> Option<AccountState> {
    let instrument = { cache.borrow().instrument(instrument_id).cloned() };
    let Some(instrument) = instrument else {
        log::error!("Cannot update position: no instrument found for {instrument_id}");
        let cache_ref = cache.borrow();
        return cache_ref
            .account(&account_id)
            .and_then(|account| account.last_event());
    };

    // Bind the taken account so the mutable cache borrow drops before the recompute
    let taken_account = cache.borrow_mut().take_account(&account_id);
    let mut account = taken_account?;
    let AccountAny::Margin(margin_account) = &mut account else {
        // The caller peeked a margin account, so this only restores an unexpected account type
        return restore_cached_account(cache, account);
    };

    let recomputed = {
        let cache_ref = cache.borrow();
        let refs =
            cache_ref.positions_open(None, Some(instrument_id), None, Some(&account_id), None);
        let positions: Vec<&Position> = refs.iter().map(|r| &**r).collect();
        inner.borrow_mut().accounts.update_positions_in_place(
            margin_account,
            &instrument,
            positions,
            clock.borrow().timestamp_ns(),
        )
    };

    match recomputed {
        Some(account_state) => {
            cache.borrow_mut().update_account_owned(account).unwrap();
            Some(account_state)
        }
        None => restore_cached_account(cache, account),
    }
}

/// Returns the `account` to the cache without a database write and reports its last state event.
fn restore_cached_account(cache: &Rc<RefCell<Cache>>, account: AccountAny) -> Option<AccountState> {
    let last_event = account.last_event();
    cache.borrow_mut().cache_account_owned(account);

    last_event
}

// Inspect only the current netting cycle. A final commission can arrive
// after the order event was persisted and be posted to the position alone.
fn reported_bond_fills_match(cache: &Cache, position: &Position) -> bool {
    let owner = cache.client_id(&position.opening_order_id);
    position.events.iter().all(|settled| {
        let id = settled.client_order_id;
        let Some(order) = cache.order(&id) else {
            return false;
        };

        if settled.commission.is_none()
            || !order.is_closed()
            || order.position_id() != Some(position.id)
            || order.account_id() != Some(position.account_id)
            || order.strategy_id() != position.strategy_id
            || order.trader_id() != position.trader_id
            || order.instrument_id() != position.instrument_id
            || cache.client_id(&id) != owner
        {
            return false;
        }

        order.events_ref().iter().any(|event| {
            let OrderEventAny::Filled(fill) = event else {
                return false;
            };

            if fill.event_id != settled.event_id {
                return false;
            }

            if fill.commission.is_some() {
                return fill == settled;
            }
            let mut original = settled.clone();
            original.commission = None;
            &original == fill
        })
    })
}

// A broker can retain title while redemption is pending. Preserve confirmed
// cost and income, but never extend an open market mark past the issue's life.
fn resolve_reported_bond(
    cache: &Cache,
    event: &AccountState,
    position: &Position,
    now: UnixNanos,
) -> Option<ReportedBondValuation> {
    let mut value = ReportedBondValuation::resolve(event, position, now)?;
    if !value.quantity.is_zero()
        && !matches!(
            cache.instrument(&position.instrument_id),
            Some(InstrumentAny::Bond(bond)) if bond.currency() == value.currency
                && bond.ts_init() <= now
                && bond.activation_ns().is_some_and(|start| start <= value.observed_at)
                && bond.maturity_at().is_none_or(|end| now < end)
        )
    {
        value.dirty_mark = None;
        value.accrued_mark = None;
    }
    Some(value)
}

// A bond position mirrors quantity. Only the broker's reconciled dirty
// consideration can establish the result of a completed trade.
fn record_reported_bond_trades(
    cache: &Cache,
    state: &mut PortfolioState,
    position: &Position,
    now: UnixNanos,
) {
    let Some(account) = cache.account(&position.account_id) else {
        return;
    };

    if account.calculated_account_state() {
        return;
    }
    let Some(trades) = account
        .events_ref()
        .last()
        .and_then(|event| ReportedBondValuation::resolve_trades(event, position, now))
    else {
        return;
    };

    for trade in trades {
        let cycle = ClosedPositionCycle {
            position_id: position.id,
            ts_opened: trade.opened_at,
            last_fill_id: Some(trade.closing_fill_id),
            opening_order_id: None,
        };
        state.recorded_closes.insert(
            cycle,
            RecordedClose {
                receipt: Some(UnixNanos::default()),
                pnl: trade.pnl,
                ts_event: trade.closed_at,
                conversion: None,
                fee_only_account: None,
            },
        );
    }
}

// Restore only identified closes. General aggregate and legacy fee snapshots
// cannot supply a reliable trade identity, and a current quote cannot establish
// the account currency rate at the original close.
fn restore_native_closes(cache: &Cache, state: &mut PortfolioState, position: &Position) {
    let snapshots = cache.position_trade_snapshots(&position.id);
    let current = ClosedPositionCycle::new(position.id, position);
    let mut candidates = IndexMap::new();

    for close in snapshots
        .iter()
        .chain(position.is_closed().then_some(position))
    {
        let cycle = ClosedPositionCycle::new(position.id, close);
        if !close.is_closed()
            || cycle.last_fill_id.is_none()
            || state.invalidated_trade_snapshots.contains(&close.id)
            || state.recorded_closes.contains_key(&cycle)
            || (position.is_closed() && cycle == current && close.id != position.id)
        {
            continue;
        }
        let Some(pnl) = close.realized_pnl else {
            continue;
        };
        let row = RecordedClose {
            receipt: analysis_receipt(close),
            pnl,
            conversion: None,
            ts_event: close.ts_last,
            fee_only_account: close
                .events
                .is_empty()
                .then(|| trade_close_account(close, cycle, &position.replay_events)),
        };
        let entry = candidates.entry(cycle).or_insert(Some(row));
        if entry
            .as_ref()
            .is_some_and(|prior| prior.ts_event != close.ts_last || prior.pnl != pnl)
        {
            *entry = None;
        }
    }

    for (cycle, row) in candidates {
        if let Some(row) = row {
            state.recorded_closes.insert(cycle, row);
        } else {
            log::warn!("Conflicting retained closes for {}", position.id);
        }
    }
}

fn event_position_id(event: &PositionEvent) -> PositionId {
    match event {
        PositionEvent::PositionOpened(event) => event.position_id,
        PositionEvent::PositionChanged(event) => event.position_id,
        PositionEvent::PositionClosed(event) => event.position_id,
        PositionEvent::PositionAdjusted(event) => event.position_id,
    }
}

fn record_closed_position_pnl(
    cache: &Rc<RefCell<Cache>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    event: &PositionEvent,
) {
    let position_id = event_position_id(event);
    let cache_ref = cache.borrow();
    let Some(position) = cache_ref.position(&position_id) else {
        return;
    };

    let mut state = inner.borrow_mut();
    // Deferred execution commissions rebuild the retained fill history without
    // producing a second order fill. Refresh the recorded close even if its
    // cycle identity has not changed.
    if matches!(event, PositionEvent::PositionAdjusted(adjustment)
        if adjustment.adjustment_type == PositionAdjustmentType::Commission
            && adjustment.reason.is_some_and(|reason| matches!(reason.as_str(),
                "execution commission finalized" | "execution financial projection repaired")))
    {
        reconcile_recorded_closes(
            &cache_ref,
            &mut state,
            config,
            &position,
            CloseRevision::Commission,
        );
    }
    update_recorded_close(&cache_ref, &mut state, config, &position);
}

fn update_recorded_closes_for_order(
    cache: &RefCell<Cache>,
    inner: &RefCell<PortfolioState>,
    config: PortfolioConfig,
    event: &OrderEventAny,
) {
    let OrderEventAny::FillVoided(voided) = event else {
        return;
    };

    let cache = cache.borrow();
    let positions = cache.positions(
        None,
        Some(&voided.instrument_id),
        None,
        Some(&voided.account_id),
        None,
    );
    let mut state = inner.borrow_mut();

    for position in positions {
        if position
            .fill_voids
            .last()
            .is_some_and(|correction| correction.event.event_id == voided.event_id)
        {
            update_recorded_close(&cache, &mut state, config, &position);
        }
    }
}

fn update_recorded_close(
    cache: &Cache,
    state: &mut PortfolioState,
    config: PortfolioConfig,
    position: &Position,
) {
    if let Some(voided) = position.fill_voids.last()
        && state.processed_fill_voids.get(&position.id) != Some(&voided.event.event_id)
    {
        reconcile_recorded_closes(cache, state, config, position, CloseRevision::FillVoid);
        state
            .processed_fill_voids
            .insert(position.id, voided.event.event_id);
    }

    if position.is_closed() {
        let cycle = ClosedPositionCycle::new(position.id, position);
        record_close(cache, state, config, position, cycle);
    }
}

fn record_close(
    cache: &Cache,
    state: &mut PortfolioState,
    config: PortfolioConfig,
    position: &Position,
    cycle: ClosedPositionCycle,
) {
    let Some(pnl) = position.realized_pnl else {
        return;
    };

    state.recorded_closes.entry(cycle).or_insert_with(|| {
        let account_id = trade_close_account(position, cycle, &position.replay_events);

        RecordedClose {
            receipt: analysis_receipt(position),
            pnl,
            conversion: realized_pnl_conversion(cache, config, position, account_id, pnl),
            ts_event: position.ts_last,
            fee_only_account: (position.events.is_empty() && cycle.last_fill_id.is_some())
                .then_some(account_id),
        }
    });
}

fn reconcile_recorded_closes(
    cache: &Cache,
    state: &mut PortfolioState,
    config: PortfolioConfig,
    position: &Position,
    revision: CloseRevision,
) {
    let replayed = match position.replay_closed_cycles() {
        Ok(replayed) => replayed,
        Err(e) => {
            log::warn!(
                "Cannot recover replayed trade closes for {}: {e}",
                position.id
            );
            return;
        }
    };

    let replayed_fill_ids: AHashSet<_> = position
        .replay_events
        .iter()
        .filter_map(|event| match event {
            PositionReplayEvent::Filled(fill) => Some(fill.event_id),
            _ => None,
        })
        .collect();

    let snapshots = cache.position_trade_snapshots(&position.id);
    let replayed_by_cycle: AHashMap<_, _> = replayed
        .iter()
        .map(|close| (ClosedPositionCycle::new(position.id, close), close))
        .collect();

    for snapshot in &snapshots {
        let cycle = ClosedPositionCycle::new(position.id, snapshot);
        if cycle
            .last_fill_id
            .is_some_and(|id| replayed_fill_ids.contains(&id))
            && !replayed_by_cycle
                .get(&cycle)
                .is_some_and(|close| same_trade_close(close, snapshot))
        {
            state.invalidated_trade_snapshots.insert(snapshot.id);
        }
    }

    let surviving: AHashMap<_, _> = snapshots
        .iter()
        .filter(|snapshot| !state.invalidated_trade_snapshots.contains(&snapshot.id))
        .chain(&replayed)
        .chain(position.is_closed().then_some(position))
        .map(|snapshot| (ClosedPositionCycle::new(position.id, snapshot), snapshot))
        .collect();

    state.recorded_closes.retain(|cycle, close| {
        cycle.position_id != position.id
            || surviving
                .get(cycle)
                .is_some_and(|snapshot| close.refresh(*cycle, snapshot, revision))
            || cycle
                .last_fill_id
                .is_some_and(|id| !replayed_fill_ids.contains(&id))
    });

    record_replayed_closes(cache, state, config, position.id, &replayed);
}

fn record_replayed_closes(
    cache: &Cache,
    state: &mut PortfolioState,
    config: PortfolioConfig,
    position_id: PositionId,
    replayed: &[Position],
) {
    let snapshots = cache.position_snapshots(Some(&position_id), None);
    let archived: AHashMap<_, _> = snapshots
        .iter()
        .filter(|snapshot| !state.invalidated_trade_snapshots.contains(&snapshot.id))
        .map(|snapshot| (ClosedPositionCycle::new(position_id, snapshot), snapshot))
        .collect();

    for close in replayed {
        let cycle = ClosedPositionCycle::new(position_id, close);

        if archived
            .get(&cycle)
            .is_some_and(|snapshot| same_trade_close(close, snapshot))
        {
            continue;
        }

        record_close(cache, state, config, close, cycle);
    }
}

fn collect_trade_snapshots(
    cache: &Cache,
    state: &PortfolioState,
    position: &Position,
    trades: &mut PortfolioAnalyzer,
    at: UnixNanos,
) -> anyhow::Result<Vec<Position>> {
    let current_cycle = ClosedPositionCycle::new(position.id, position);
    let mut snapshots = cache.position_trade_snapshots(&position.id);
    anyhow::ensure!(
        snapshots
            .iter()
            .all(|snapshot| analysis_receipt(snapshot).is_some_and(|receipt| receipt <= at)),
        "unavailable MOEX snapshot history for {}",
        position.id
    );
    let mut seen = AHashSet::new();
    snapshots.retain(|snapshot| {
        let cycle = ClosedPositionCycle::new(position.id, snapshot);
        !state.invalidated_trade_snapshots.contains(&snapshot.id)
            && !duplicates_trade_close(position, current_cycle, snapshot, cycle)
            && (cycle.last_fill_id.is_none()
                || seen.insert((cycle, snapshot.ts_last, snapshot.realized_pnl)))
    });

    let mut counts = if snapshots
        .iter()
        .any(|snapshot| legacy_fee_close_key(snapshot).is_some())
    {
        fee_close_counts(state, position, &snapshots)
    } else {
        AHashMap::new()
    };

    for snapshot in &snapshots {
        // Legacy frames lack a fill ID and may inherit an unrelated opening order,
        // so an identified close can hide a distinct legacy fee with the same account, time, and PnL.
        if let Some(count) = legacy_fee_close_key(snapshot).and_then(|key| counts.get_mut(&key))
            && *count > 0
        {
            *count -= 1;
        } else {
            let cycle = ClosedPositionCycle::new(position.id, snapshot);
            state.add_unrecorded_trade(trades, snapshot, Some(cycle));
        }
    }

    Ok(snapshots)
}

fn legacy_fee_close_key(snapshot: &Position) -> Option<(AccountId, UnixNanos, Money)> {
    let pnl = snapshot.realized_pnl?;
    (snapshot.fee_only_fill_id.is_none()
        && snapshot.events.is_empty()
        && snapshot.ts_closed == Some(UnixNanos::default())
        && snapshot
            .commissions
            .contains_key(&snapshot.settlement_currency))
    .then_some((snapshot.account_id, snapshot.ts_last, pnl))
}

fn fee_close_counts(
    state: &PortfolioState,
    position: &Position,
    snapshots: &[Position],
) -> AHashMap<(AccountId, UnixNanos, Money), usize> {
    let mut identified = AHashMap::new();

    for close in snapshots
        .iter()
        .chain(position.is_closed().then_some(position))
    {
        if close.events.is_empty()
            && let Some(pnl) = close.realized_pnl
        {
            let cycle = ClosedPositionCycle::new(position.id, close);
            if cycle.last_fill_id.is_some() {
                identified.insert(
                    cycle,
                    (
                        trade_close_account(close, cycle, &position.replay_events),
                        close.ts_last,
                        pnl,
                    ),
                );
            }
        }
    }

    for (cycle, close) in &state.recorded_closes {
        if cycle.position_id == position.id
            && let Some(account_id) = close.fee_only_account
        {
            identified.insert(*cycle, (account_id, close.ts_event, close.pnl));
        }
    }

    let mut counts = AHashMap::new();
    for key in identified.into_values() {
        *counts.entry(key).or_default() += 1;
    }

    counts
}

fn duplicates_trade_close(
    position: &Position,
    current_cycle: ClosedPositionCycle,
    snapshot: &Position,
    snapshot_cycle: ClosedPositionCycle,
) -> bool {
    position.is_closed()
        && current_cycle.last_fill_id.is_some()
        && current_cycle == snapshot_cycle
        && same_trade_close(position, snapshot)
}

fn same_trade_close(position: &Position, snapshot: &Position) -> bool {
    position.realized_pnl == snapshot.realized_pnl && position.ts_last == snapshot.ts_last
}

fn trade_close_account(
    position: &Position,
    cycle: ClosedPositionCycle,
    replay_events: &[PositionReplayEvent],
) -> AccountId {
    let opening = position.events.first().or_else(|| {
        let fill_id = cycle.last_fill_id?;
        replay_events.iter().find_map(|event| match event {
            PositionReplayEvent::Filled(fill) if fill.event_id == fill_id => Some(fill),
            _ => None,
        })
    });

    opening
        .map(|fill| fill.account_id)
        .or_else(|| position.adjustment_pnl_account_id())
        .unwrap_or(position.account_id)
}

fn realized_pnl_conversion(
    cache_ref: &Cache,
    config: PortfolioConfig,
    position: &Position,
    account_id: AccountId,
    realized_pnl: Money,
) -> Option<(Currency, Decimal)> {
    let position_id = position.id;
    let account = cache_ref.account(&account_id)?;
    let base_currency = account.base_currency()?;

    if realized_pnl.currency == base_currency {
        return None;
    }

    let venue = position.instrument_id.venue;
    let xrate = if venue.as_str() == "MOEX" {
        // A replayed close must never acquire a later session's exchange rate.
        let end = position.ts_last;
        cache_ref
            .try_get_xrate_in_window(
                venue,
                realized_pnl.currency,
                base_currency,
                PriceType::Mid,
                UnixNanos::default(),
                end,
            )
            .ok()
            .flatten()
    } else if config.use_mark_xrates {
        cache_ref
            .get_mark_xrate(realized_pnl.currency, base_currency)
            .and_then(|xrate| Decimal::try_from(xrate).ok())
    } else {
        cache_ref.get_xrate(
            position.instrument_id.venue,
            realized_pnl.currency,
            base_currency,
            PriceType::Mid,
        )
    };

    let Some(xrate) = xrate else {
        log::warn!(
            "Cannot record account-currency realized PnL for {position_id}: conversion failed from {} to {base_currency}",
            realized_pnl.currency
        );
        return None;
    };

    Some((base_currency, xrate))
}

fn update_account(
    clock: &Rc<RefCell<dyn Clock>>,
    cache: &Rc<RefCell<Cache>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    event: &AccountState,
) {
    let already_applied = {
        cache
            .borrow()
            .account(&event.account_id)
            .and_then(|account| account.last_event())
            .is_some_and(|last_event| last_event.event_id == event.event_id)
    };

    if !already_applied && let Err(e) = cache.borrow_mut().update_account_state(event) {
        log::error!("Failed to update account state: {e}");
        return;
    }

    // A reconciled account cut can arrive after initialization attempted
    // to value a restored position. No quote tick is required to resolve it.
    if event
        .info
        .as_ref()
        .is_some_and(|info| info.contains_key(ReportedBondValuation::KEY))
    {
        let now = clock.borrow().timestamp_ns();
        let cache = cache.borrow();
        let mut state = inner.borrow_mut();

        for position in cache.positions(None, None, None, Some(&event.account_id), None) {
            if position.instrument_class != InstrumentClass::Bond {
                continue;
            }
            record_reported_bond_trades(&cache, &mut state, &position, now);
            if state.pending_calcs.contains(&position.instrument_id)
                && let Some(value) = resolve_reported_bond(&cache, event, &position, now)
                && value.realized().is_some()
                && value.unrealized().is_some()
                && cache
                    .positions(None, Some(&position.instrument_id), None, None, None)
                    .len()
                    == 1
            {
                state.pending_calcs.remove(&position.instrument_id);
                state.initialized = state.pending_calcs.is_empty();
            }
        }
    }

    // Throttled logging logic
    let mut inner_ref = inner.borrow_mut();
    let should_log = if inner_ref.min_account_state_logging_interval_ns.is_zero() {
        true
    } else {
        let current_ts = event.ts_init;
        let last_ts = inner_ref
            .last_account_state_log_ts
            .get(&event.account_id)
            .copied()
            .unwrap_or_default();

        // Saturating: an out-of-order event carrying an earlier `ts_init` keeps the throttle
        // engaged rather than wrapping into an interval that always logs.
        if last_ts.is_zero()
            || current_ts.saturating_duration_since(last_ts)
                >= inner_ref.min_account_state_logging_interval_ns
        {
            inner_ref
                .last_account_state_log_ts
                .insert(event.account_id, current_ts);
            true
        } else {
            false
        }
    };

    if should_log {
        log::info!("Updated {event}");
    }
    drop(inner_ref);

    register_equity_curve_account(clock, cache, inner, config, event.account_id);
    inner
        .borrow_mut()
        .last_published_account_states
        .insert(event.account_id, event.event_id);
    msgbus::publish_account_state(format!("events.account.{}", event.account_id).into(), event);
}

fn equity_curve_timer_name(account_id: AccountId) -> String {
    format!("{EQUITY_CURVE_TIMER_PREFIX}{account_id}")
}

fn register_equity_curve_account(
    clock: &Rc<RefCell<dyn Clock>>,
    cache: &Rc<RefCell<Cache>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    account_id: AccountId,
) {
    if !config.equity_curve || {
        let state = inner.borrow();
        state.owns_bond_positions(account_id)
            || state.futures_snapshot_accounts.contains(&account_id)
            || state.mixed_snapshot_accounts.contains(&account_id)
    } {
        return;
    }

    let is_new = {
        let mut inner = inner.borrow_mut();
        if inner.equity_curve_finalized {
            return;
        }
        inner.equity_curve_accounts.insert(account_id)
    };

    if !is_new {
        return;
    }

    arm_equity_curve_timer(clock, cache, inner, config, account_id);
    let ts_event = clock.borrow().timestamp_ns();
    emit_snapshot(cache, clock, inner, config, account_id, ts_event, true);
}

fn arm_equity_curve_timer(
    clock: &Rc<RefCell<dyn Clock>>,
    cache: &Rc<RefCell<Cache>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    account_id: AccountId,
) {
    let day = DurationNanos::from_days(1);
    let Some(next_day) = clock.borrow().timestamp_ns().floor(day).checked_add(day) else {
        log::error!("Failed to calculate next equity curve sample for {account_id}");
        return;
    };
    let timer_name = equity_curve_timer_name(account_id);
    let cache_weak = Rc::downgrade(cache);
    let clock_weak = Rc::downgrade(clock);
    let inner_weak = Rc::downgrade(inner);

    let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |event| {
        let Some(cache) = cache_weak.upgrade() else {
            return;
        };
        let Some(clock) = clock_weak.upgrade() else {
            return;
        };
        let Some(inner) = inner_weak.upgrade() else {
            return;
        };

        emit_snapshot(
            &cache,
            &clock,
            &inner,
            config,
            account_id,
            event.ts_event,
            false,
        );
    });

    if let Err(e) = clock.borrow_mut().set_timer_ns(
        &timer_name,
        day,
        Some(next_day),
        None,
        Some(TimeEventCallback::from(callback)),
        Some(false),
        Some(true),
    ) {
        log::error!("Failed to arm portfolio equity curve timer for {account_id}: {e}");
    }
}

fn snapshot_timer_name(account_id: AccountId) -> String {
    format!("{SNAPSHOT_TIMER_PREFIX}{account_id}")
}

/// Returns whether the timer name uses a portfolio snapshot namespace.
///
/// Backtests use this classification so snapshot-only timestamps do not release older
/// latency-deferred commands.
#[doc(hidden)]
#[must_use]
pub fn is_snapshot_timer(name: &str) -> bool {
    name.starts_with(EQUITY_CURVE_TIMER_PREFIX) || name.starts_with(SNAPSHOT_TIMER_PREFIX)
}

fn update_snapshot_timer_state(
    cache: &Rc<RefCell<Cache>>,
    clock: &Rc<RefCell<dyn Clock>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    account_id: AccountId,
) {
    if config.snapshot_interval_ms.is_none() {
        return;
    }

    let current_count = cache
        .borrow()
        .positions_open(None, None, None, Some(&account_id), None)
        .len();

    let prev_count = inner
        .borrow()
        .account_open_positions
        .get(&account_id)
        .copied()
        .unwrap_or(0);

    inner
        .borrow_mut()
        .account_open_positions
        .insert(account_id, current_count);

    if prev_count == 0 && current_count > 0 {
        arm_snapshot_timer(cache, clock, inner, config, account_id);
    } else if prev_count > 0 && current_count == 0 {
        clock
            .borrow_mut()
            .cancel_timer(&snapshot_timer_name(account_id));
    }
}

fn arm_snapshot_timer(
    cache: &Rc<RefCell<Cache>>,
    clock: &Rc<RefCell<dyn Clock>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    account_id: AccountId,
) {
    let interval_ms = match config.snapshot_interval_ms {
        Some(ms) if ms > 0 => ms,
        _ => return,
    };
    let Ok(interval_ns) = DurationNanos::try_from_millis(interval_ms) else {
        log::error!("Failed to calculate portfolio snapshot interval for {account_id}");
        return;
    };
    let timer_name = snapshot_timer_name(account_id);

    let cache_weak = Rc::downgrade(cache);
    let clock_weak = Rc::downgrade(clock);
    let inner_weak = Rc::downgrade(inner);

    let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |event| {
        let cache = match cache_weak.upgrade() {
            Some(c) => c,
            None => return,
        };
        let clock = match clock_weak.upgrade() {
            Some(c) => c,
            None => return,
        };
        let inner = match inner_weak.upgrade() {
            Some(i) => i,
            None => return,
        };

        emit_snapshot(
            &cache,
            &clock,
            &inner,
            config,
            account_id,
            event.ts_event,
            false,
        );
    });

    if let Err(e) = clock.borrow_mut().set_timer_ns(
        &timer_name,
        interval_ns,
        None,
        None,
        Some(TimeEventCallback::from(callback)),
        Some(true),
        Some(false),
    ) {
        log::error!("Failed to arm portfolio snapshot timer for {account_id}: {e}");
    }
}

fn emit_snapshot(
    cache: &Rc<RefCell<Cache>>,
    clock: &Rc<RefCell<dyn Clock>>,
    inner: &Rc<RefCell<PortfolioState>>,
    config: PortfolioConfig,
    account_id: AccountId,
    ts_event: nautilus_core::UnixNanos,
    is_registration: bool,
) {
    let has_dated_snapshot = {
        let state = inner.borrow();
        state.owns_bond_positions(account_id)
            || state.futures_snapshot_accounts.contains(&account_id)
            || state.mixed_snapshot_accounts.contains(&account_id)
    };

    if has_dated_snapshot {
        return;
    }
    let mut portfolio = Portfolio {
        snapshot_xrates: config
            .max_valuation_xrate_age_ns
            .map(|_| SnapshotXrates::new(ts_event)),
        cache: Rc::clone(cache),
        clock: Rc::clone(clock),
        inner: Rc::clone(inner),
        config,
    };

    // Skip the missing-price tracker: no caller refreshes the account scope between
    // scheduled samples. The snapshot still reports its unpriced instruments.
    let mut snapshot = match portfolio.build_snapshot_inner(account_id, false) {
        Some(snapshot) => snapshot,
        None => return,
    };
    // Stamp the snapshot with the timer's scheduled fire time so the cadence
    // is preserved even if the dispatcher batches or runs late. ts_init stays
    // the construction time set by build_snapshot.
    snapshot.ts_event = ts_event;
    snapshot.is_registration = is_registration;

    // A subscriber may immediately inspect the account history or submit an order.
    push_bounded(
        &mut inner.borrow_mut().portfolio_snapshots,
        account_id,
        snapshot.clone(),
        SNAPSHOT_BUFFER_CAP,
    );
    msgbus::publish_portfolio_snapshot(format!("events.portfolio.{account_id}").into(), &snapshot);
}

/// Appends `snapshot` onto the per-account ring, dropping the oldest entry when at `cap`.
fn push_bounded(
    snapshots: &mut AHashMap<AccountId, VecDeque<PortfolioSnapshot>>,
    account_id: AccountId,
    snapshot: PortfolioSnapshot,
    cap: usize,
) {
    let ring = snapshots.entry(account_id).or_default();
    if ring.len() == cap {
        ring.pop_front();
    }
    ring.push_back(snapshot);
}

#[cfg(test)]
mod tests {
    use nautilus_common::clock::VirtualClock;
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::{
        accounts::MarginAccount,
        enums::{AccountType, OmsType, OrderSide},
        events::{OrderFilled, order::spec::OrderFilledSpec},
        identifiers::{AccountId, Symbol, TradeId},
        instruments::stubs::option_contract_appl,
        types::{Quantity, money::MONEY_RAW_MAX},
    };
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn exact_bond_equity_keeps_native_units_without_changing_other_currencies() {
        let rub = Currency::RUB();
        let usd = Currency::USD();
        let exact = AHashSet::from_iter([rub]);
        let unit = Decimal::new(1, u32::from(FIXED_PRECISION));
        let mut equity = IndexMap::new();

        add_amounts(
            &mut equity,
            IndexMap::from([(rub, unit), (usd, unit)]),
            false,
            &exact,
        )
        .unwrap();
        assert_eq!(equity[&rub].raw(), 1);
        assert_eq!(equity[&usd].raw(), 0);

        let fraction = Decimal::new(1, u32::from(FIXED_PRECISION) + 1);
        assert!(
            add_amounts(
                &mut equity,
                IndexMap::from([(rub, fraction)]),
                false,
                &exact
            )
            .is_none()
        );
        assert_eq!(equity[&rub].raw(), 1);
    }

    #[rstest]
    #[case(10, true)]
    #[case(11, false)]
    fn test_moex_realized_xrate_at_last_event(#[case] received: u64, #[case] available: bool) {
        use nautilus_model::{accounts::CashAccount, instruments::stubs::default_fx_ccy};
        use rust_decimal_macros::dec;

        let (bond, fill, _) = reported_bond_with_terms();
        let account = fill.account_id;
        let pair = default_fx_ccy(Symbol::from("USD/RUB"), Some(fill.instrument_id.venue));
        let id = pair.id;
        let usd = pair.base_currency;
        let cash = Money::from("100 USD");
        let event = AccountState::new(
            account,
            AccountType::Cash,
            vec![AccountBalance::new(cash, Money::zero(usd), cash)],
            vec![],
            true,
            UUID4::new(),
            0.into(),
            0.into(),
            Some(usd),
        );
        let position = Position::from_reported_bond_fill(&bond, fill).unwrap();
        let mut cache = Cache::default();
        cache
            .add_account(AccountAny::Cash(CashAccount::new(event, false, false)))
            .unwrap();
        cache
            .add_instrument(InstrumentAny::CurrencyPair(pair))
            .unwrap();
        let price = Price::from("80.00000");
        cache
            .add_quote(QuoteTick::new(
                id,
                price,
                price,
                Quantity::from(1),
                Quantity::from(1),
                2.into(),
                received.into(),
            ))
            .unwrap();
        let rate = realized_pnl_conversion(
            &cache,
            PortfolioConfig {
                max_valuation_xrate_age_ns: std::num::NonZeroU64::new(1),
                ..Default::default()
            },
            &position,
            account,
            Money::from("80 RUB"),
        );
        assert_eq!(rate, available.then_some((usd, dec!(0.0125))));
    }

    #[rstest]
    #[case::late_pair(20, 10)]
    #[case::late_quote(10, 20)]
    fn test_moex_xrate_observation_clock(#[case] definition: u64, #[case] receipt: u64) {
        use nautilus_model::instruments::stubs::default_fx_ccy;
        use rust_decimal_macros::dec;

        let venue = Venue::from("MOEX");
        let mut pair = default_fx_ccy(Symbol::from("USD/RUB"), Some(venue));
        pair.ts_init = definition.into();
        let id = pair.id;
        let usd = pair.base_currency;
        let rub = pair.quote_currency;
        let mut cache = Cache::default();
        cache
            .add_instrument(InstrumentAny::CurrencyPair(pair))
            .unwrap();
        cache.set_mark_xrate(usd, rub, 100.0);
        cache
            .add_quote(QuoteTick::new(
                id,
                Price::from("80.00000"),
                Price::from("82.00000"),
                Quantity::from(1),
                Quantity::from(1),
                10.into(),
                receipt.into(),
            ))
            .unwrap();
        assert_eq!(
            cache.get_xrate(venue, usd, rub, PriceType::Mid),
            Some(dec!(81))
        );
        let cache = Rc::new(RefCell::new(cache));
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let portfolio_clock = Rc::clone(&clock);
        let portfolio = Portfolio::new(
            portfolio_clock,
            cache,
            Some(PortfolioConfig {
                use_mark_xrates: true,
                ..Default::default()
            }),
        );

        for (now, expected) in [(19_u64, None), (20, Some(dec!(81))), (19, None)] {
            clock.borrow().set_time(now.into());
            assert_eq!(portfolio.calculate_xrate(venue, usd, rub, true), expected);
        }
    }

    #[rstest]
    fn moex_contract_rechecks_cached_valuation(
        #[values("quote", "trade", "bar", "mark")] source: &str,
        #[values(PositionSide::Long, PositionSide::Short)] side: PositionSide,
        #[values(false, true)] current_issue: bool,
    ) {
        use nautilus_model::{data::TradeTick, enums::AggressorSide};
        let cache = Rc::new(RefCell::new(Cache::default()));
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow().set_time(30.into());
        let portfolio_clock = Rc::clone(&clock);
        let mut portfolio = Portfolio::new(
            portfolio_clock,
            Rc::clone(&cache),
            Some(PortfolioConfig {
                use_mark_prices: true,
                ..Default::default()
            }),
        );
        let mut option = option_contract_appl();
        option.id = InstrumentId::from("SR280CA7-SPBOPT.MOEX");
        option.activation_ns = if current_issue { 8.into() } else { 10.into() };
        option.expiration_ns = 20.into();
        let id = option.id;
        let price = Price::from("100.00");
        let size = Quantity::from(1);

        match source {
            "quote" => cache
                .borrow_mut()
                .add_quote(QuoteTick::new(
                    id,
                    price,
                    price,
                    size,
                    size,
                    9.into(),
                    30.into(),
                ))
                .unwrap(),
            "trade" => cache
                .borrow_mut()
                .add_trade(TradeTick::new(
                    id,
                    price,
                    size,
                    AggressorSide::Buy,
                    TradeId::from("T-ISSUE"),
                    9.into(),
                    30.into(),
                ))
                .unwrap(),
            "mark" => cache
                .borrow_mut()
                .add_mark_price(MarkPriceUpdate::new(id, price, 9.into(), 30.into()))
                .unwrap(),
            "bar" => portfolio.update_bar(&Bar::new(
                "SR280CA7-SPBOPT.MOEX-1-MINUTE-LAST-EXTERNAL"
                    .parse()
                    .unwrap(),
                price,
                price,
                price,
                price,
                size,
                10.into(),
                30.into(),
            )),
            _ => unreachable!(),
        }

        assert_eq!(portfolio.price_for_side(&id, side), Some(price));
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::OptionContract(option))
            .unwrap();
        clock.borrow().set_time(29.into());
        assert_eq!(portfolio.price_for_side(&id, side), None);
        clock.borrow().set_time(30.into());
        assert_eq!(
            portfolio.price_for_side(&id, side),
            current_issue.then_some(price)
        );
        let fresh = Price::from("101.00");
        cache
            .borrow_mut()
            .add_quote(QuoteTick::new(
                id,
                fresh,
                fresh,
                size,
                size,
                11.into(),
                31.into(),
            ))
            .unwrap();
        assert_eq!(
            portfolio.price_for_side(&id, side),
            current_issue.then_some(price)
        );
        clock.borrow().set_time(31.into());
        let expected = if current_issue && source == "mark" {
            price
        } else {
            fresh
        };
        assert_eq!(portfolio.price_for_side(&id, side), Some(expected));
    }

    #[rstest]
    fn mixed_net_positions_offset_across_accounts_and_survive_native_updates() {
        use nautilus_model::financial::{
            DatedTerms, ExactMoney, FinancialScope, MarginRates, MoneyTerms, PositionTreatment,
            QuoteConvention, VariationFormula,
        };

        let currency = Currency::RUB();
        let instrument = InstrumentId::from("FUT.MOEX");
        let book = TermsBook::new(vec![DatedTerms {
            id: "future".into(),
            instrument,
            effective_from: 1.into(),
            effective_to: None,
            available_at: 1.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                margin: MarginRates::default(),
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
            },
        }])
        .unwrap();
        let money = |amount_nanos| ExactMoney {
            currency,
            amount_nanos,
        };
        let open = |account: AccountId, delta: i64| {
            let scope = FinancialScope {
                dataset: "hedge".into(),
                environment: "backtest".into(),
                account: account.to_string(),
            };
            let mut projection = FinancialProjection::new(
                scope.clone(),
                CashAuthority::Calculated,
                vec![money(1_000_000_000_000)],
            )
            .unwrap();
            projection
                .apply(
                    &book,
                    FinancialEvent {
                        scope,
                        event_id: "open".into(),
                        source_sha256: "a".repeat(64),
                        effective_at: 2.into(),
                        available_at: 2.into(),
                        sequence: 1,
                        expected_revision: 0,
                        action: FinancialAction::Fill {
                            position_id: "future".into(),
                            instrument,
                            terms_id: "future".into(),
                            treatment: PositionTreatment::Futures(
                                VariationFormula::PriceDifferenceCurrentPointValue,
                            ),
                            trade_id: "fill".into(),
                            delta: Decimal::from(delta),
                            price: Decimal::from(100),
                            accrued_per_bond: None,
                            commission: money(0),
                        },
                    },
                )
                .unwrap();
            projection
        };
        let clock = VirtualClock::new();
        clock.set_time(2.into());
        let portfolio = Portfolio::new(
            Rc::new(RefCell::new(clock)),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );
        let long = AccountId::from("MOEX-001");
        let short = AccountId::from("MOEX-002");
        let other = AccountId::from("MOEX-003");

        for (account, delta) in [(long, 2), (short, -2)] {
            portfolio.register_mixed_snapshot_account(account).unwrap();
            let projection = open(account, delta);
            portfolio
                .sync_mixed_positions(account, &projection)
                .unwrap();
            assert!(
                portfolio
                    .sync_mixed_positions(account, &projection)
                    .is_err()
            );
        }
        assert!(portfolio.is_net_flat(&instrument));
        assert!(portfolio.is_completely_net_flat());
        assert!(portfolio.is_completely_net_flat_for_account(None).unwrap());

        for (account, delta) in [(long, 2), (short, -2), (other, 0)] {
            assert_eq!(
                portfolio
                    .net_position_for_account(&instrument, Some(&account))
                    .unwrap(),
                Decimal::from(delta)
            );
            assert_eq!(
                portfolio
                    .is_completely_net_flat_for_account(Some(&account))
                    .unwrap(),
                delta == 0
            );
        }
        portfolio.register_mixed_snapshot_account(other).unwrap();
        portfolio
            .sync_mixed_positions(other, &open(other, 3))
            .unwrap();
        portfolio.update_net_position(&instrument, &[]);
        assert_eq!(portfolio.net_position(&instrument), Decimal::from(3));
        assert_eq!(
            portfolio
                .net_position_for_account(&instrument, None)
                .unwrap(),
            Decimal::from(3)
        );
        assert!(!portfolio.is_completely_net_flat());
    }

    #[rstest]
    fn bond_local_stop_cancellation_requires_the_cached_unreleased_event(
        #[values(OrderType::StopLimit, OrderType::LimitIfTouched)] kind: OrderType,
    ) {
        use nautilus_model::{
            enums::TriggerType,
            events::{OrderCanceled, OrderEmulated},
            orders::OrderTestBuilder,
        };

        let (bond, fill) = reported_bond_fixture();
        let mut cache = Cache::new(None, None);
        cache.add_instrument(bond).unwrap();
        let order = OrderTestBuilder::new(kind)
            .instrument_id(fill.instrument_id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(1))
            .price(Price::from("95.00"))
            .trigger_price(Price::from("94.00"))
            .emulation_trigger(TriggerType::BidAsk)
            .build();
        let emulated = OrderEventAny::Emulated(OrderEmulated::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            UUID4::new(),
            1.into(),
            1.into(),
            None,
        ));
        let cancel = OrderCanceled::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            UUID4::new(),
            2.into(),
            2.into(),
            false,
            None,
            None,
            None,
            None,
        );
        let event = OrderEventAny::Canceled(cancel);
        cache.add_order(order, None, None, false).unwrap();
        cache.update_order(&emulated).unwrap();
        assert!(!local_stop_cancellation(&cache, &event));
        cache.update_order(&event).unwrap();
        assert!(local_stop_cancellation(&cache, &event));

        for other in [
            OrderCanceled {
                account_id: Some(fill.account_id),
                ..cancel
            },
            OrderCanceled {
                venue_order_id: Some(fill.venue_order_id),
                ..cancel
            },
            OrderCanceled {
                reconciliation: true,
                ..cancel
            },
            OrderCanceled {
                event_id: UUID4::new(),
                ..cancel
            },
        ] {
            assert!(!local_stop_cancellation(
                &cache,
                &OrderEventAny::Canceled(other)
            ));
        }
    }

    #[rstest]
    fn bond_clean_price_uses_exchange_age_and_never_switches_source() {
        use nautilus_model::{data::TradeTick, enums::AggressorSide};

        let (bond, fill) = reported_bond_fixture();
        let id = fill.instrument_id;
        let mut cache = Cache::new(None, None);
        cache.add_instrument(bond).unwrap();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(cache));
        let portfolio_clock = Rc::clone(&clock);
        let portfolio = Portfolio::new(portfolio_clock, Rc::clone(&cache), None);
        let read = |source, age| portfolio.bond_clean_price(&id, source, age);
        let bid = Price::from("99.00");
        let ask = Price::from("99.02");
        let size = Quantity::from(1);
        let mut quote = QuoteTick::new(id, bid, ask, size, size, 10.into(), 15.into());
        clock.borrow_mut().set_time(14.into());
        assert_eq!(read(PriceType::Bid, 5), None);
        cache.borrow_mut().add_quote(quote).unwrap();
        assert_eq!(read(PriceType::Ask, 5), None);
        clock.borrow_mut().set_time(15.into());
        assert_eq!(read(PriceType::Bid, 5), Some(bid));
        assert_eq!(read(PriceType::Ask, 5), Some(ask));
        assert_eq!(read(PriceType::Mid, 5), None);
        assert_eq!(read(PriceType::Last, 5), None);
        assert_eq!(read(PriceType::Bid, 4), None);
        let last = Price::from("99.01");
        let trade = TradeTick::new(
            id,
            last,
            size,
            AggressorSide::Buy,
            fill.trade_id,
            16.into(),
            16.into(),
        );
        cache.borrow_mut().add_trade(trade).unwrap();
        assert_eq!(read(PriceType::Last, 5), None);
        clock.borrow_mut().set_time(16.into());
        assert_eq!(read(PriceType::Last, 0), None);
        assert_eq!(read(PriceType::Last, 1), Some(last));
        assert_eq!(read(PriceType::Ask, 5), None);
        quote.ts_init = 16.into();
        quote.ask_price = bid;
        cache.borrow_mut().add_quote(quote).unwrap();
        assert_eq!(read(PriceType::Bid, 100), None);
        clock.borrow_mut().set_time(864_000_000_000_000.into());
        assert_eq!(read(PriceType::Last, u64::MAX), None);
    }

    #[rstest]
    fn bond_close_valuation_checks_account_chronology_and_continuous_terms() {
        use nautilus_model::{accounts::CashAccount, financial::DatedTerms, instruments::Bond};

        let (bond, fill, book) = reported_bond_with_terms();
        let id = fill.instrument_id;
        let account = fill.account_id;
        let cash = Money::from("2000 RUB");
        let event = AccountState::new(
            account,
            AccountType::Cash,
            vec![AccountBalance::new(cash, Money::zero(fill.currency), cash)],
            vec![],
            true,
            UUID4::new(),
            10.into(),
            10.into(),
            Some(fill.currency),
        );
        let position = Position::from_reported_bond_fill(&bond, fill).unwrap();
        // A node can reload the definition after the session but before receiving
        // its closing price. Economic terms still have to cover the session itself.
        let bond = InstrumentAny::Bond(
            Bond::new(
                id,
                Symbol::from("OFZ"),
                1.into(),
                864_000_000_000_000.into(),
                13.into(),
                14.into(),
                2,
                &book,
            )
            .unwrap(),
        );
        let mut cache = Cache::new(None, None);
        cache.add_instrument(bond).unwrap();
        cache
            .add_account(AccountAny::Cash(CashAccount::new(event, false, false)))
            .unwrap();
        cache.add_position(&position, OmsType::Netting).unwrap();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(cache));
        let portfolio_clock = Rc::clone(&clock);
        let portfolio = Portfolio::new(portfolio_clock, Rc::clone(&cache), None);
        let close = InstrumentClose::new(
            id,
            Price::from("99.00"),
            InstrumentCloseType::EndOfSession,
            12.into(),
            15.into(),
        );
        let quote = PublishedBondQuote {
            instrument: id,
            terms_id: "bond".into(),
            trade_at: 20.into(),
            settlement_at: 30.into(),
            available_at: 18.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(198, 2),
        };
        let read = |age| portfolio.bond_session_close(&id, age);
        let value = |book: &TermsBook, quote: &PublishedBondQuote| {
            portfolio.bond_close_valuation(&account, book, quote, 8)
        };
        clock.borrow_mut().set_time(14.into());
        assert_eq!(read(8), None);
        cache.borrow_mut().add_instrument_close(close).unwrap();
        assert_eq!(read(8), None);
        clock.borrow_mut().set_time(15.into());
        assert_eq!(read(3), Some(close));
        assert!(value(&book, &quote).is_err());
        clock.borrow_mut().set_time(20.into());
        assert_eq!(read(0), None);
        assert_eq!(read(7), None);
        assert_eq!(read(8), Some(close));
        assert_eq!(portfolio.bond_clean_price(&id, PriceType::Last, 8), None);
        let result = value(&book, &quote).unwrap();
        assert_eq!(result.clean.amount_nanos, 2_376_000_000_000);
        assert_eq!(result.accrued.amount_nanos, 5_940_000_000);
        assert_eq!(result.dirty().unwrap().amount_nanos, 2_381_940_000_000);
        assert!(
            portfolio
                .bond_close_valuation(&AccountId::from("MOEX-002"), &book, &quote, 8)
                .is_err()
        );

        for invalid in [
            PublishedBondQuote {
                clean_percent: Decimal::from(98),
                ..quote.clone()
            },
            PublishedBondQuote {
                available_at: 14.into(),
                trade_at: 14.into(),
                ..quote.clone()
            },
            PublishedBondQuote {
                available_at: 14.into(),
                ..quote.clone()
            },
            PublishedBondQuote {
                available_at: 21.into(),
                ..quote.clone()
            },
        ] {
            assert!(value(&book, &invalid).is_err());
        }

        let mut late = book.ordered_versions();
        late[0].available_at = 13.into();
        assert!(value(&TermsBook::new(late).unwrap(), &quote).is_err());

        for start in [13_u64, 25, 30] {
            let mut versions = book.ordered_versions();
            let temporary = DatedTerms {
                id: "temporary".into(),
                effective_from: start.into(),
                effective_to: Some((start + 1).into()),
                available_at: 19.into(),
                supersedes: Some("bond".into()),
                ..versions[0].clone()
            };
            versions.push(temporary);
            let revised = TermsBook::new(versions).unwrap();
            assert!(value(&revised, &quote).is_err());
        }

        for invalid in [
            InstrumentClose {
                ts_init: 13.into(),
                ..close
            },
            InstrumentClose {
                close_type: InstrumentCloseType::ContractExpired,
                ..close
            },
            InstrumentClose {
                close_price: Price::from("99.0"),
                ..close
            },
            InstrumentClose {
                ts_event: 16.into(),
                ..close
            },
        ] {
            cache.borrow_mut().add_instrument_close(invalid).unwrap();
            assert_eq!(read(8), None);
        }
        cache.borrow_mut().add_instrument_close(close).unwrap();
        clock.borrow_mut().set_time(21.into());
        assert!(value(&book, &quote).is_err());
        clock.borrow_mut().set_time(864_000_000_000_000.into());
        assert_eq!(read(u64::MAX), None);
    }

    fn reported_bond_fixture() -> (InstrumentAny, OrderFilled) {
        let (bond, fill, _) = reported_bond_with_terms();
        (bond, fill)
    }

    fn reported_bond_with_terms() -> (InstrumentAny, OrderFilled, TermsBook) {
        use nautilus_model::{
            financial::{DatedTerms, MarginRates, MoneyTerms, QuoteConvention},
            instruments::Bond,
        };

        let currency = Currency::RUB();
        let account_id = AccountId::from("MOEX-001");
        let start = UnixNanos::from(1);
        let day = 86_400_000_000_000_u64;
        let instrument = InstrumentId::from("OFZ.MOEX");
        let book = TermsBook::new(vec![DatedTerms {
            id: "bond".into(),
            instrument,
            effective_from: start,
            effective_to: None,
            available_at: start,
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800),
                    nominal_currency: currency,
                    nominal_fx: None,
                },
            },
        }])
        .unwrap();
        let bond = Bond::new(
            instrument,
            Symbol::from("OFZ"),
            start,
            (10 * day).into(),
            start,
            start,
            2,
            &book,
        )
        .unwrap();
        let fill = OrderFilledSpec::builder()
            .account_id(account_id)
            .instrument_id(instrument)
            .position_id(PositionId::from("OFZ-001"))
            .last_qty(Quantity::from(3))
            .last_px(Price::from("99.00"))
            .currency(currency)
            .ts_event(10.into())
            .build();
        let bond = InstrumentAny::Bond(bond);
        (bond, fill, book)
    }

    #[rstest::rstest]
    fn reported_bond_with_collateral_requires_matching_wallet_statement() {
        use nautilus_core::Params;
        use nautilus_model::financial::ReportedCashTransfers;

        let (bond, fill) = reported_bond_fixture();
        let cash = Money::from("2000 RUB");
        let valuation = ReportedBondValuation {
            account: fill.account_id,
            instrument: fill.instrument_id,
            currency: fill.currency,
            quantity: Decimal::from(3),
            last_trade: fill.trade_id,
            last_fill_at: fill.ts_event,
            observed_at: 20.into(),
            valid_until: 30.into(),
            remaining_dirty_basis: 2_382_000_000_000,
            realized_net: -748_830_000,
            dirty_mark: Some(2_381_940_000_000),
            accrued_mark: Some(5_940_000_000),
        };
        let mut event = AccountState::new(
            fill.account_id,
            AccountType::Margin,
            vec![AccountBalance::new(
                cash,
                Money::from("200 RUB"),
                Money::from("1800 RUB"),
            )],
            vec![],
            true,
            UUID4::new(),
            20.into(),
            20.into(),
            Some(cash.currency),
        );
        let position = Position::from_reported_bond_fill(&bond, fill).unwrap();
        let mut info =
            IndexMap::from([(ReportedBondValuation::KEY.to_owned(), valuation.to_value())]);
        event.info = Some(Params::new(info.clone()));
        assert!(ReportedBondValuation::resolve(&event, &position, 20.into()).is_none());
        let transfers = ReportedCashTransfers::encode(&event, 5_000_000_000_000).unwrap();
        info.insert(ReportedCashTransfers::KEY.to_owned(), transfers);
        event.info = Some(Params::new(info));
        let result = ReportedBondValuation::resolve(&event, &position, 20.into()).unwrap();
        assert_eq!(result.dirty_mark, valuation.dirty_mark);
        let expired = ReportedBondValuation::resolve(&event, &position, 31.into()).unwrap();
        assert_eq!(expired.dirty_mark, None);
        assert_eq!(expired.accrued_mark, None);
        assert_eq!(
            expired.remaining_dirty_basis,
            valuation.remaining_dirty_basis
        );
        assert_eq!(expired.realized_net, valuation.realized_net);
    }

    #[rstest]
    #[case::broker_expiry(30, 30)]
    #[case::maturity(u64::MAX, 864_000_000_000_000 - 1)]
    fn reported_bond_uses_dirty_mark_and_reconciled_net_result(
        #[case] valid_until: u64,
        #[case] last_visible: u64,
    ) {
        use nautilus_core::Params;
        use nautilus_model::accounts::CashAccount;

        let (bond, fill) = reported_bond_fixture();
        let currency = fill.currency;
        let instrument = fill.instrument_id;
        let account_id = fill.account_id;
        let valuation = ReportedBondValuation {
            account: account_id,
            instrument,
            currency,
            quantity: Decimal::from(3),
            last_trade: fill.trade_id,
            last_fill_at: fill.ts_event,
            observed_at: 20.into(),
            valid_until: valid_until.into(),
            remaining_dirty_basis: 2_382_000_000_000,
            realized_net: -748_830_000,
            dirty_mark: Some(2_381_940_000_000),
            accrued_mark: Some(5_940_000_000),
        };
        let cash = Money::from("2000 RUB");
        let event = AccountState::new(
            account_id,
            AccountType::Cash,
            vec![AccountBalance::new(cash, Money::zero(currency), cash)],
            vec![],
            true,
            UUID4::new(),
            20.into(),
            20.into(),
            Some(currency),
        )
        .with_info(Some(Params::new(IndexMap::from([(
            ReportedBondValuation::KEY.to_owned(),
            valuation.to_value(),
        )]))));
        let position = Position::from_reported_bond_fill(&bond, fill).unwrap();

        for wrong in [
            ReportedBondValuation {
                quantity: Decimal::ONE,
                ..valuation
            },
            ReportedBondValuation {
                last_fill_at: 9.into(),
                ..valuation
            },
            ReportedBondValuation {
                account: AccountId::from("MOEX-002"),
                ..valuation
            },
            ReportedBondValuation {
                observed_at: 19.into(),
                ..valuation
            },
            ReportedBondValuation {
                remaining_dirty_basis: 0,
                ..valuation
            },
            ReportedBondValuation {
                dirty_mark: Some(0),
                ..valuation
            },
        ] {
            let other = event.clone().with_info(Some(Params::new(IndexMap::from([(
                ReportedBondValuation::KEY.to_owned(),
                wrong.to_value(),
            )]))));
            assert!(ReportedBondValuation::resolve(&other, &position, 20.into()).is_none());
        }
        let mut cache = Cache::new(None, None);
        cache.add_instrument(bond).unwrap();
        cache
            .add_account(AccountAny::Cash(CashAccount::new(
                event.clone(),
                false,
                false,
            )))
            .unwrap();
        cache.add_position(&position, OmsType::Netting).unwrap();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let portfolio_clock = Rc::clone(&clock);
        let mut portfolio = Portfolio::new(portfolio_clock, Rc::new(RefCell::new(cache)), None);
        clock.borrow_mut().set_time(19.into());
        assert!(portfolio.total_pnl(&instrument).is_none());
        portfolio.initialize_positions();
        assert!(!portfolio.is_initialized());
        clock.borrow_mut().set_time(last_visible.into());
        portfolio.update_account(&event);
        assert!(portfolio.is_initialized());
        assert_eq!(
            portfolio.realized_pnl(&instrument).unwrap().as_decimal(),
            Decimal::new(-74883, 5)
        );
        assert_eq!(
            portfolio.unrealized_pnl(&instrument),
            Some(Money::from("-0.06 RUB"))
        );
        assert_eq!(
            portfolio.total_pnl(&instrument).unwrap().as_decimal(),
            Decimal::new(-80883, 5)
        );
        assert_eq!(
            portfolio.net_exposure(&instrument, None, Some(&account_id), None),
            Some(Money::from("2381.94 RUB"))
        );
        assert!(
            portfolio
                .unrealized_pnl_for_account(
                    &instrument,
                    Some(Price::from("99.00")),
                    Some(&account_id),
                    None
                )
                .is_none()
        );
        assert!(
            portfolio
                .realized_pnl_for_account(&instrument, Some(&account_id), Some(Currency::USD()))
                .is_none()
        );
        assert_eq!(
            portfolio.bond_mark_values(&account_id),
            Some((Money::from("2376 RUB"), Money::from("5.94 RUB")))
        );
        assert_eq!(
            portfolio.bond_mark_values_for_instrument(&account_id, &instrument),
            portfolio.bond_mark_values(&account_id)
        );
        clock.borrow_mut().set_time((last_visible + 1).into());
        assert_eq!(portfolio.bond_mark_values(&account_id), None);
        assert!(
            portfolio
                .bond_mark_values_for_instrument(&account_id, &instrument)
                .is_none()
        );
        assert!(portfolio.unrealized_pnl(&instrument).is_none());
        assert!(
            portfolio
                .net_exposure(&instrument, None, None, None)
                .is_none()
        );
        assert_eq!(
            portfolio.realized_pnl(&instrument).unwrap().as_decimal(),
            Decimal::new(-74883, 5)
        );
    }

    #[rstest]
    fn reported_bond_records_only_reconciled_trades_on_update_and_restart() {
        use nautilus_core::Params;
        use nautilus_model::{accounts::CashAccount, financial::ReportedBondHistory};

        let (bond, fill) = reported_bond_fixture();
        let currency = fill.currency;
        let account_id = fill.account_id;
        let mut sale = fill.clone();
        sale.order_side = OrderSide::Sell;
        sale.event_id = UUID4::new();
        sale.trade_id = TradeId::from("BOND-SELL");
        sale.client_order_id = ClientOrderId::from("BOND-SELL");
        sale.ts_event = 15.into();
        sale.commission = Some(Money::from("0.50 RUB"));
        let mut position = Position::from_reported_bond_fill(&bond, fill).unwrap();
        position.apply(&sale);
        assert!(position.is_closed());

        let balance = Money::from("2000 RUB");
        let account = AccountState::new(
            account_id,
            AccountType::Cash,
            vec![AccountBalance::new(balance, Money::zero(currency), balance)],
            vec![],
            true,
            UUID4::new(),
            16.into(),
            16.into(),
            Some(currency),
        );
        let mut cache = Cache::new(None, None);
        cache.add_instrument(bond).unwrap();
        cache
            .add_account(AccountAny::Cash(CashAccount::new(account, false, false)))
            .unwrap();
        cache.add_position(&position, OmsType::Netting).unwrap();
        let clock = VirtualClock::new();
        clock.set_time(50.into());
        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(clock)),
            Rc::new(RefCell::new(cache)),
            None,
        );
        portfolio.initialize_positions();
        assert!(portfolio.recorded_realized_pnl_amounts(currency).is_empty());
        assert!(
            portfolio
                .analyzer()
                .trade_pnl_records(Some(&currency))
                .is_none()
        );

        let valuation = ReportedBondValuation {
            account: account_id,
            instrument: position.instrument_id,
            currency,
            quantity: Decimal::ZERO,
            last_trade: sale.trade_id,
            last_fill_at: sale.ts_event,
            observed_at: 20.into(),
            valid_until: 30.into(),
            remaining_dirty_basis: 0,
            realized_net: 12_345_670_000,
            accrued_mark: Some(0),
            dirty_mark: Some(0),
        };
        let history = ReportedBondHistory {
            income: 10_000_000_000,
            open: 0,
            closed: vec![(
                vec![position.events[0].trade_id, sale.trade_id],
                sale.ts_event,
                2_345_670_000,
            )],
        };
        let mut event = portfolio
            .cache()
            .borrow()
            .account(&account_id)
            .unwrap()
            .last_event()
            .unwrap();
        event.event_id = UUID4::new();
        event.ts_event = valuation.observed_at;
        event.ts_init = valuation.observed_at;
        event.info = Some(Params::new(IndexMap::from([(
            ReportedBondValuation::KEY.to_owned(),
            valuation.to_value_with_trades(&history),
        )])));
        assert_eq!(
            ReportedBondValuation::resolve_trades(&event, &position, 50.into())
                .unwrap()
                .len(),
            1
        );
        let mut wrong_sum = history.clone();
        wrong_sum.income += 1;
        let mut wrong_trade = history.clone();
        wrong_trade.closed[0].0.reverse();
        let mut wrong_time = history.clone();
        wrong_time.closed[0].1 = 14.into();
        let mut duplicate = history.clone();
        duplicate.closed.push(history.closed[0].clone());
        duplicate.income -= history.closed[0].2;
        for invalid in [wrong_sum, wrong_trade, wrong_time, duplicate] {
            let other = event.clone().with_info(Some(Params::new(IndexMap::from([(
                ReportedBondValuation::KEY.to_owned(),
                valuation.to_value_with_trades(&invalid),
            )]))));
            assert!(ReportedBondValuation::resolve_trades(&other, &position, 50.into()).is_none());
        }
        portfolio.update_account(&event);
        let expected = Money::from_str_exact("2.34567 RUB").unwrap();

        for _ in 0..2 {
            assert_eq!(
                portfolio.realized_pnl(&position.instrument_id),
                Some(Money::from_str_exact("12.34567 RUB").unwrap())
            );
            assert_eq!(
                portfolio.recorded_realized_pnl_amounts(currency),
                vec![(position.id, sale.ts_event, expected)]
            );
            assert_eq!(
                portfolio
                    .analyzer()
                    .trade_pnl_records(Some(&currency))
                    .unwrap()
                    .len(),
                1
            );
            portfolio = Portfolio::new(
                Rc::clone(&portfolio.clock),
                Rc::clone(portfolio.cache()),
                None,
            );
            portfolio.initialize_positions();
        }
    }

    #[rstest::rstest]
    fn test_bond_snapshot_transfer_reconciliation_and_returns() {
        use nautilus_model::{
            accounts::CashAccount,
            financial::{ExactMoney, FinancialEvent, FinancialScope},
        };

        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(Cache::new(None, None)));
        let portfolio = Portfolio::new(
            Rc::<RefCell<VirtualClock>>::clone(&clock),
            Rc::clone(&cache),
            None,
        );
        let currency = Currency::RUB();
        let id = AccountId::from("MOEX-001");
        let day = 86_400_000_000_000_u64;
        let wallet = |at, amount: &str| {
            let cash = Money::from(amount);
            AccountState::new(
                id,
                AccountType::Cash,
                vec![AccountBalance::new(cash, Money::zero(currency), cash)],
                vec![],
                true,
                UUID4::new(),
                at,
                at,
                Some(currency),
            )
        };
        let open = UnixNanos::from(day + 1);
        clock.borrow_mut().set_time(open);
        let mut account = AccountAny::Cash(CashAccount::new(wallet(open, "1000 RUB"), true, false));
        cache.borrow_mut().add_account(account.clone()).unwrap();
        portfolio.register_bond_snapshot_account(id).unwrap();
        let scope = FinancialScope {
            dataset: "bond".into(),
            environment: "backtest".into(),
            account: id.to_string(),
        };
        let money = |nanos| ExactMoney {
            currency,
            amount_nanos: nanos,
        };
        let mut projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![money(1_000_000_000_000)],
        )
        .unwrap();
        let book = TermsBook::new(vec![]).unwrap();
        let sample = |projection: &FinancialProjection| {
            portfolio.record_bond_snapshot(id, projection, &book, &[], 0)
        };
        sample(&projection).unwrap();
        let deposit_at = UnixNanos::from(2 * day + 1);
        let deposit = FinancialEvent {
            scope,
            event_id: "deposit".into(),
            source_sha256: "a".repeat(64),
            effective_at: deposit_at,
            available_at: deposit_at,
            sequence: 1,
            expected_revision: 0,
            action: FinancialAction::ExternalCash {
                reason: CashReason::Transfer,
                money: money(200_000_000_000),
            },
        };
        let mut unpublished = projection.clone();
        let mut late = deposit.clone();
        late.available_at = UnixNanos::from(2 * day + 2);
        unpublished.apply(&book, late).unwrap();
        let mut changed = projection.clone();
        let mut other = deposit.clone();
        other.event_id = "changed".into();
        changed.apply(&book, other).unwrap();
        projection.apply(&book, deposit.clone()).unwrap();
        clock.borrow_mut().set_time(deposit_at);
        assert!(sample(&projection).is_err());
        assert_eq!(portfolio.snapshots(&id).len(), 1);
        account.apply(wallet(deposit_at, "1200 RUB")).unwrap();
        cache.borrow_mut().update_account(&account).unwrap();
        assert!(sample(&unpublished).is_err());
        assert_eq!(portfolio.snapshots(&id).len(), 1);
        sample(&projection).unwrap();
        let at = UnixNanos::from(3 * day + 1);
        clock.borrow_mut().set_time(at);
        assert!(sample(&changed).is_err());
        assert_eq!(portfolio.snapshots(&id).len(), 2);

        for (sequence, reason, amount_nanos) in [
            (2, CashReason::Transfer, -50_000_000_000),
            (3, CashReason::Tax, -12_000_000_000),
        ] {
            projection
                .apply(
                    &book,
                    FinancialEvent {
                        event_id: format!("cash-{sequence}"),
                        sequence,
                        expected_revision: sequence - 1,
                        effective_at: at,
                        available_at: at,
                        action: FinancialAction::ExternalCash {
                            reason,
                            money: money(amount_nanos),
                        },
                        ..deposit.clone()
                    },
                )
                .unwrap();
        }
        account.apply(wallet(at, "1138 RUB")).unwrap();
        cache.borrow_mut().update_account(&account).unwrap();
        sample(&projection).unwrap();
        let analyzer = portfolio.try_analyzer().unwrap();
        assert_eq!(analyzer.account_balances[&currency], Money::from("988 RUB"));
        assert_eq!(
            account.balance(Some(currency)).unwrap().total,
            Money::from("1138 RUB")
        );
        let returns = analyzer.portfolio_returns();
        assert!(returns.values().any(|r| (*r + 0.01).abs() < 1e-12));
        assert!(
            returns
                .values()
                .all(|r| r.abs() < 1e-12 || (*r + 0.01).abs() < 1e-12)
        );
        assert_eq!(
            portfolio.try_analyzer().unwrap().account_balances,
            analyzer.account_balances
        );
    }

    #[rstest::rstest]
    fn everdeep_bond_portfolio_native_samples_drive_checked_analyzer() {
        use nautilus_model::{
            accounts::CashAccount,
            financial::{
                CashAuthority, DatedTerms, ExactMoney, FinancialAction, FinancialEvent,
                FinancialProjection, FinancialScope, MarginRates, MoneyTerms, PublishedBondQuote,
                QuoteConvention, TermsBook,
            },
            instruments::Bond,
        };

        use crate::bond::BondMark;
        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );
        let currency: Currency = "RUB".parse().unwrap();
        let account_id = AccountId::from("MOEX-001");
        let cash = Money::from("2000 RUB");
        let day = 86_400_000_000_000_u64;
        let start = UnixNanos::from(day + 1);
        let final_at = UnixNanos::from(2 * day + 1);
        let set_time = |portfolio: &Portfolio, at: UnixNanos| {
            portfolio
                .clock
                .borrow_mut()
                .as_any_mut()
                .downcast_mut::<VirtualClock>()
                .unwrap()
                .set_time(at);
        };
        set_time(&portfolio, start);
        let account = CashAccount::new(
            AccountState::new(
                account_id,
                AccountType::Cash,
                vec![AccountBalance::new(cash, Money::zero(currency), cash)],
                vec![],
                true,
                UUID4::new(),
                start,
                start,
                Some(currency),
            ),
            true,
            false,
        );
        portfolio
            .cache
            .borrow_mut()
            .add_account(AccountAny::Cash(account))
            .unwrap();
        portfolio
            .register_bond_snapshot_account(account_id)
            .unwrap();
        assert!(portfolio.try_analyzer().is_err());
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "backtest".into(),
            account: account_id.to_string(),
        };
        let mut projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 2_000_000_000_000,
            }],
        )
        .unwrap();
        let instrument = InstrumentId::from("OFZ.MOEX");
        let book = TermsBook::new(vec![DatedTerms {
            id: "bond".into(),
            instrument,
            effective_from: start,
            effective_to: None,
            available_at: start,
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800),
                    nominal_currency: currency,
                    nominal_fx: None,
                },
            },
        }])
        .unwrap();
        let bond = Bond::new(
            instrument,
            Symbol::from("OFZ"),
            start,
            (10 * day).into(),
            start,
            start,
            2,
            &book,
        )
        .unwrap();
        portfolio
            .record_bond_snapshot(account_id, &projection, &book, &[], 0)
            .unwrap();
        let trade = UnixNanos::from(day + 2);
        let quote = PublishedBondQuote {
            instrument,
            terms_id: "bond".into(),
            trade_at: trade,
            settlement_at: (3 * day).into(),
            available_at: trade,
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let fee = ExactMoney {
            currency,
            amount_nanos: 1_000_000_000,
        };
        projection
            .apply(
                &book,
                FinancialEvent {
                    scope,
                    event_id: "trade".into(),
                    source_sha256: "c".repeat(64),
                    effective_at: trade,
                    available_at: trade,
                    sequence: 1,
                    expected_revision: 0,
                    action: FinancialAction::ReserveBondFill {
                        position_id: "p".into(),
                        trade_id: "trade".into(),
                        quote: quote.clone(),
                        delta: Decimal::from(2),
                        commission: fee,
                    },
                },
            )
            .unwrap();
        set_time(&portfolio, final_at);
        assert!(portfolio.build_snapshot(&account_id).is_none());
        assert!(portfolio.try_analyzer().is_err());
        // A separate broker account can own this issue while the simulated
        // account is still waiting for settlement, in either update order.
        for native_first in [true, false] {
            let (definition, mut fill) = reported_bond_fixture();
            let broker = AccountId::from("MOEX-002");
            fill.account_id = broker;
            let position = Position::from_reported_bond_fill(&definition, fill).unwrap();
            let combined = Portfolio::new(
                Rc::clone(&portfolio.clock),
                Rc::new(RefCell::new(Cache::new(None, None))),
                None,
            );
            combined.register_bond_position_account(account_id).unwrap();
            let publish = || {
                combined
                    .cache
                    .borrow_mut()
                    .add_instrument(definition.clone())
                    .unwrap();
                combined
                    .cache
                    .borrow_mut()
                    .add_position(&position, OmsType::Netting)
                    .unwrap();
                combined.update_net_position(&instrument, &[&position]);
            };

            if native_first {
                publish();
            }
            combined
                .sync_mixed_positions(account_id, &projection)
                .unwrap();

            if !native_first {
                publish();
            }
            assert_eq!(combined.net_position(&instrument), Decimal::from(5));
            for (id, expected) in [(None, 5), (Some(&broker), 3), (Some(&account_id), 2)] {
                assert_eq!(
                    combined.net_position_for_account(&instrument, id).unwrap(),
                    Decimal::from(expected)
                );
                assert!(!combined.is_completely_net_flat_for_account(id).unwrap());
            }
            assert!(combined.register_bond_position_account(broker).is_err());
        }

        let mut mark = BondMark {
            bond,
            quote: PublishedBondQuote {
                trade_at: final_at,
                settlement_at: final_at,
                available_at: final_at,
                clean_percent: Decimal::from(100),
                accrued_per_bond: Decimal::from(15),
                ..quote
            },
        };
        let snapshot = portfolio
            .record_bond_snapshot(
                account_id,
                &projection,
                &book,
                std::slice::from_ref(&mark),
                0,
            )
            .unwrap();
        assert_eq!(snapshot.equity_nanos, 2_020_320_000_000);
        assert_eq!(
            portfolio.bond_mark_values(&account_id),
            Some((Money::from("1600 RUB"), Money::from("30 RUB")))
        );
        assert_eq!(
            portfolio.bond_mark_values_for_instrument(&account_id, &instrument),
            portfolio.bond_mark_values(&account_id)
        );
        let venue = account_id.get_issuer();
        let account = Some(&account_id);
        let dirty = Money::from("1630 RUB");
        let profit = Money::from("20.32 RUB");
        assert_eq!(
            portfolio.equity(&venue, account)[&currency],
            Money::from("2020.32 RUB")
        );
        assert_eq!(portfolio.mark_values(&venue, None)[&currency], dirty);
        assert_eq!(
            portfolio.net_exposures(&venue, account, None).unwrap()[&currency],
            dirty
        );
        assert_eq!(
            portfolio.net_exposure(&instrument, None, account, None),
            Some(dirty)
        );
        assert_eq!(
            portfolio.net_exposure(&instrument, Some(Price::from("100")), account, None),
            None
        );
        assert_eq!(
            portfolio.net_exposure(&instrument, None, account, Some(Currency::USD())),
            None
        );
        assert_eq!(
            portfolio.total_pnl_for_account(&instrument, None, account, None),
            Some(profit)
        );
        assert_eq!(
            portfolio.total_pnls(&venue, None, None).unwrap()[&currency],
            profit
        );
        assert_eq!(portfolio.unrealized_pnl(&instrument), Some(profit));
        assert_eq!(portfolio.snapshots(&account_id).len(), 2);
        assert_eq!(
            portfolio.build_snapshot(&account_id).unwrap().total_equity,
            vec![Money::from("2020.32 RUB")]
        );
        let analyzer = portfolio.try_analyzer().unwrap();
        assert!((analyzer.total_pnl(Some(&currency), None).unwrap() - 20.32).abs() < 1e-8);
        assert!(!analyzer.portfolio_returns().is_empty());
        assert_eq!(
            portfolio
                .cache
                .borrow()
                .account(&account_id)
                .unwrap()
                .balance(Some(currency))
                .unwrap()
                .total,
            cash
        );

        // An external deposit between the trade and settlement must not
        // change the earned return, including accrued interest and fees.
        let funded_at = UnixNanos::from(2 * day + 2);
        set_time(&portfolio, funded_at);
        assert!(portfolio.equity(&venue, account).is_empty());
        assert!(portfolio.mark_values(&venue, None).is_empty());
        assert!(
            portfolio
                .net_exposure(&instrument, None, account, None)
                .is_none()
        );
        assert!(portfolio.total_pnls(&venue, None, None).is_none());

        projection
            .apply(
                &book,
                FinancialEvent {
                    scope: projection.scope().clone(),
                    event_id: "deposit-after-trade".into(),
                    source_sha256: "d".repeat(64),
                    effective_at: funded_at,
                    available_at: funded_at,
                    sequence: 2,
                    expected_revision: 1,
                    action: FinancialAction::ExternalCash {
                        reason: CashReason::Transfer,
                        money: ExactMoney {
                            currency,
                            amount_nanos: 100_000_000_000,
                        },
                    },
                },
            )
            .unwrap();
        let funded = Money::from("2100 RUB");
        portfolio.update_account(&AccountState::new(
            account_id,
            AccountType::Cash,
            vec![AccountBalance::new(funded, Money::zero(currency), funded)],
            vec![],
            false,
            UUID4::new(),
            funded_at,
            funded_at,
            Some(currency),
        ));
        mark.quote.trade_at = funded_at;
        mark.quote.settlement_at = funded_at;
        mark.quote.available_at = funded_at;
        let snapshot = portfolio
            .record_bond_snapshot(account_id, &projection, &book, &[mark], 0)
            .unwrap();
        assert_eq!(snapshot.equity_nanos, 2_120_320_000_000);
        let adjusted = portfolio.try_analyzer().unwrap();
        assert_eq!(adjusted.account_balances, analyzer.account_balances);
        assert!((adjusted.total_pnl(Some(&currency), None).unwrap() - 20.32).abs() < 1e-8);
        for (day, value) in analyzer.portfolio_returns() {
            assert!((adjusted.portfolio_returns()[day] - value).abs() < 1e-12);
        }
        portfolio.reset();
        assert!(portfolio.snapshots(&account_id).is_empty());
        assert!(portfolio.try_analyzer().is_err());
    }

    #[rstest]
    fn test_recorded_close_conversion_overflow_preserves_native_pnl() {
        let close = RecordedClose {
            receipt: Some(UnixNanos::default()),
            pnl: Money::from("10.00 USD"),
            conversion: Some((Currency::RUB(), Decimal::MAX)),
            ts_event: UnixNanos::default(),
            fee_only_account: None,
        };
        assert_eq!(close.converted_pnl(PositionId::new("P-OVERFLOW")), None);
        assert_eq!(close.pnl, Money::from("10.00 USD"));
    }

    #[rstest]
    fn test_decimal_map_to_money_rejects_partial_currency_buckets() {
        let usd = Currency::USD();
        let amount = Money::from_raw(MONEY_RAW_MAX / 4 * 3, usd).as_decimal();
        let values = IndexMap::from([(Currency::EUR(), Decimal::ONE), (usd, amount + amount)]);

        assert_eq!(decimal_map_to_money(values, Money::from_decimal), None);
    }

    #[rstest]
    fn test_equity_values_hedged_option_positions_on_both_quote_sides(
        #[values(false, true)] other_owner: bool,
    ) {
        let usd = Currency::USD();
        let venue = Venue::from("SIM");

        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );

        let account_id = AccountId::from("SIM-001");
        let cash = Money::from("100 USD");

        let state = AccountState::new(
            account_id,
            AccountType::Margin,
            vec![AccountBalance::new(cash, Money::zero(usd), cash)],
            vec![],
            true,
            UUID4::new(),
            0.into(),
            0.into(),
            Some(usd),
        );

        let mut account = MarginAccount::new(state.clone(), true);
        account.initialize_option_variations();

        let mut option = option_contract_appl();
        option.id = InstrumentId::from("OPTION.SIM");
        option.premium_style = Some(OptionPremiumStyle::FuturesStyle);
        let instrument = option.into_any();

        {
            let mut cache = portfolio.cache.borrow_mut();
            cache.add_instrument(instrument.clone()).unwrap();

            for (side, price, id) in [
                (OrderSide::Buy, "110.00", "LONG"),
                (OrderSide::Sell, "90.00", "SHORT"),
            ] {
                let fill = OrderFilledSpec::builder()
                    .instrument_id(instrument.id())
                    .account_id(account_id)
                    .order_side(side)
                    .last_qty(Quantity::from(1))
                    .last_px(Price::from(price))
                    .currency(usd)
                    .position_id(PositionId::new(id))
                    .build();
                account
                    .record_option_variation_fill(&instrument, &fill)
                    .unwrap();
                let position = Position::new(&instrument, fill);
                cache.add_position(&position, OmsType::Hedging).unwrap();
            }

            let qty = Quantity::from(1);

            let quote = QuoteTick::new(
                instrument.id(),
                Price::from("90.00"),
                Price::from("110.00"),
                qty,
                qty,
                1.into(),
                1.into(),
            );

            cache.add_quote(quote).unwrap();
            cache.cache_account_owned(AccountAny::Margin(account));

            if other_owner {
                let mut state = state;
                state.account_id = AccountId::from("OTHER-001");
                let mut other = MarginAccount::new(state, true);
                other.initialize_option_variations();
                let fill = OrderFilledSpec::builder()
                    .instrument_id(instrument.id())
                    .account_id(other.id())
                    .order_side(OrderSide::Buy)
                    .last_qty(Quantity::from(1))
                    .last_px(Price::from("105.00"))
                    .currency(usd)
                    .position_id(PositionId::new("OTHER-LONG"))
                    .build();
                other
                    .record_option_variation_fill(&instrument, &fill)
                    .unwrap();
                let position = Position::new(&instrument, fill);
                cache.add_position(&position, OmsType::Hedging).unwrap();
                cache.cache_account_owned(AccountAny::Margin(other));
            }
        }

        assert_eq!(
            portfolio.equity(&venue, Some(&account_id))[&usd],
            Money::from("60 USD")
        );
        let snapshot = portfolio.build_snapshot(&account_id).unwrap();
        assert_eq!(snapshot.total_equity, vec![Money::from("60 USD")]);
        assert!(!snapshot.is_stale);

        let venue_equity = if other_owner { "45 USD" } else { "60 USD" };
        assert_eq!(
            portfolio.equity(&venue, None)[&usd],
            Money::from(venue_equity)
        );
    }

    #[rstest]
    fn test_snapshot_flags_overflowing_flat_option_variation() {
        let usd = Currency::USD();

        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );

        let account_id = AccountId::from("SIM-001");
        let cash = Money::from("100 USD");

        let state = AccountState::new(
            account_id,
            AccountType::Margin,
            vec![AccountBalance::new(cash, Money::zero(usd), cash)],
            vec![],
            true,
            UUID4::new(),
            0.into(),
            0.into(),
            Some(usd),
        );

        let mut account = MarginAccount::new(state, true);
        account.initialize_option_variations();
        let mut option = option_contract_appl();
        option.id = InstrumentId::from("OPTION.SIM");
        option.premium_style = Some(OptionPremiumStyle::FuturesStyle);
        let instrument = option.into_any();
        let amount = Money::from_raw(MONEY_RAW_MAX / 2, usd)
            .as_decimal()
            .round_dp(2);
        let price = Price::from_decimal(amount).unwrap();
        for (side, price) in [(OrderSide::Buy, price), (OrderSide::Sell, Price::zero(2))] {
            let fill = OrderFilledSpec::builder()
                .instrument_id(instrument.id())
                .account_id(account_id)
                .order_side(side)
                .last_qty(Quantity::from(3))
                .last_px(price)
                .currency(usd)
                .build();
            account
                .record_option_variation_fill(&instrument, &fill)
                .unwrap();
        }

        {
            let mut cache = portfolio.cache.borrow_mut();
            cache.add_instrument(instrument.clone()).unwrap();
            cache.cache_account_owned(AccountAny::Margin(account));
        }

        let snapshot = portfolio.build_snapshot(&account_id).unwrap();
        assert_eq!(snapshot.total_equity, vec![cash]);
        assert_eq!(snapshot.unpriced_instruments, vec![instrument.id()]);
        assert!(snapshot.is_stale);
    }

    #[rstest]
    #[case::positive_cash(true)]
    #[case::negative_cash(false)]
    fn test_reported_snapshot_nets_venue_pnl_before_cash(#[case] positive_cash: bool) {
        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );
        let account_id = AccountId::new("BROKER-001");
        let cash_value = Money::from_raw(MONEY_RAW_MAX / 4 * 3, Currency::USD())
            .as_decimal()
            .round_dp(2);

        let cash = Money::from_decimal(
            if positive_cash {
                cash_value
            } else {
                -cash_value
            },
            Currency::USD(),
        )
        .unwrap();

        portfolio.update_account(&AccountState::new(
            account_id,
            AccountType::Margin,
            vec![AccountBalance::new(
                cash,
                Money::zero(Currency::USD()),
                cash,
            )],
            vec![],
            true,
            UUID4::new(),
            0.into(),
            0.into(),
            Some(Currency::USD()),
        ));
        let pnl = Money::from_raw(MONEY_RAW_MAX / 3, Currency::USD())
            .as_decimal()
            .round_dp(2);
        let mark = Price::from_decimal(pnl + Decimal::ONE).unwrap();
        let venues = AHashSet::from_iter([Venue::new("VENUE1"), Venue::new("VENUE2")]);

        // Put the overflowing PnL first regardless of the hash iteration order
        for (index, venue) in venues.iter().enumerate() {
            let mut option = option_contract_appl();
            option.id = InstrumentId::new(Symbol::new("OPTION"), *venue);
            let instrument = InstrumentAny::OptionContract(option);

            let side = if (index == 0) == positive_cash {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };

            let fill = OrderFilledSpec::builder()
                .instrument_id(instrument.id())
                .account_id(account_id)
                .order_side(side)
                .last_qty(Quantity::from("1"))
                .last_px(Price::from("1.00"))
                .currency(Currency::USD())
                .position_id(PositionId::new(format!("P-{venue}")))
                .build();
            let position = Position::new(&instrument, fill);
            let mut cache = portfolio.cache.borrow_mut();
            cache.add_instrument(instrument.clone()).unwrap();
            cache.add_position(&position, OmsType::Hedging).unwrap();
            cache
                .add_mark_price(MarkPriceUpdate::new(
                    instrument.id(),
                    mark,
                    0.into(),
                    0.into(),
                ))
                .unwrap();
        }

        let account = portfolio
            .cache
            .borrow()
            .account_ref(&account_id)
            .unwrap()
            .clone_without_events();
        let mut unpriced = AHashMap::new();
        let unrealized = IndexMap::from([(Currency::USD(), Money::zero(Currency::USD()))]);
        let equity =
            portfolio.calculate_snapshot_equity(&account, &venues, &unrealized, &mut unpriced);
        let snapshot = portfolio.build_snapshot(&account_id).unwrap();

        assert_eq!(equity, Some(IndexMap::from([(Currency::USD(), cash)])));
        assert_eq!(snapshot.unrealized_pnls, vec![Money::zero(Currency::USD())]);
        assert_eq!(snapshot.total_equity, vec![cash]);
        assert_eq!(unpriced, AHashMap::new());
        assert_eq!(snapshot.unpriced_instruments, Vec::<InstrumentId>::new());
        assert!(!snapshot.is_stale);
    }

    #[rstest]
    #[case::equity_curve(equity_curve_timer_name(AccountId::new("SIM-001")), true)]
    #[case::snapshot(snapshot_timer_name(AccountId::new("SIM-001")), true)]
    #[case::strategy("settlement".to_string(), false)]
    #[case::similar_name("portfolio_snapshot_strategy".to_string(), false)]
    fn test_is_snapshot_timer(#[case] name: String, #[case] expected: bool) {
        assert_eq!(is_snapshot_timer(&name), expected);
    }

    fn mk_snapshot(seq: u64) -> PortfolioSnapshot {
        PortfolioSnapshot::new(
            AccountId::new("SIM-001"),
            AccountType::Cash,
            None,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            None,
            false,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            UUID4::new(),
            UnixNanos::from(seq),
            UnixNanos::from(seq),
        )
    }

    #[rstest]
    fn mixed_fill_invalidates_same_timestamp_valuation_without_erasing_history() {
        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );
        let mut event = mk_snapshot(0);
        let id = AccountId::from("MOEX-001");
        let instrument = InstrumentId::from("OFZ.MOEX");
        event.account_id = id;
        event.account_type = AccountType::Margin;
        event.total_equity = vec![Money::from("100 RUB")];
        {
            let mut state = portfolio.inner.borrow_mut();
            state.mixed_snapshot_accounts.insert(id);
            state.dated_bond_values.insert(
                id,
                (
                    Currency::RUB(),
                    crate::mixed::MixedBondValues {
                        settled_clean_nanos: 80_000_000_000,
                        settled_accrued_nanos: 2_000_000_000,
                        pending_clean_nanos: -40_000_000_000,
                        pending_accrued_nanos: -1_000_000_000,
                    },
                ),
            );
            state.dated_snapshot_revisions.insert(id, 1);
            state
                .mixed_position_revisions
                .insert(id, ("dataset".into(), 1));
            push_bounded(&mut state.portfolio_snapshots, id, event, 2);
        }
        assert_eq!(
            portfolio.bond_mark_values(&id),
            Some((Money::from("40 RUB"), Money::from("1 RUB")))
        );
        assert!(
            portfolio
                .bond_mark_values_for_instrument(&id, &instrument)
                .is_none()
        );
        {
            let mut state = portfolio.inner.borrow_mut();
            let values = state.dated_bond_values[&id].1;
            state.dated_instrument_values.entry(id).or_default().insert(
                instrument,
                MixedInstrumentValue {
                    signed_notional_nanos: 41_000_000_000,
                    bond_values: Some(values),
                    ..Default::default()
                },
            );
        }
        assert_eq!(
            portfolio.bond_mark_values_for_instrument(&id, &instrument),
            portfolio.bond_mark_values(&id)
        );
        assert!(portfolio.build_snapshot(&id).is_some());
        assert_eq!(
            portfolio.equity(&id.get_issuer(), None)[&Currency::RUB()],
            Money::from("100 RUB")
        );
        portfolio
            .inner
            .borrow_mut()
            .mixed_position_revisions
            .insert(id, ("dataset".into(), 2));
        assert_eq!(portfolio.bond_mark_values(&id), None);
        assert!(
            portfolio
                .bond_mark_values_for_instrument(&id, &instrument)
                .is_none()
        );
        assert!(portfolio.build_snapshot(&id).is_none());
        assert!(portfolio.equity(&id.get_issuer(), None).is_empty());
        assert_eq!(portfolio.snapshots(&id).len(), 1);
    }

    #[rstest]
    fn push_bounded_drops_oldest_when_at_cap() {
        let account_id = AccountId::new("SIM-001");
        let mut snapshots: AHashMap<AccountId, VecDeque<PortfolioSnapshot>> = AHashMap::new();

        for seq in 0..5 {
            push_bounded(&mut snapshots, account_id, mk_snapshot(seq), 3);
        }

        let ring = snapshots.get(&account_id).expect("ring exists");
        assert_eq!(ring.len(), 3);
        assert_eq!(ring.front().unwrap().ts_event, UnixNanos::from(2));
        assert_eq!(ring.back().unwrap().ts_event, UnixNanos::from(4));
    }
}

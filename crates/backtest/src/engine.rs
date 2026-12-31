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

//! The core `BacktestEngine` for backtesting on historical data.
//!
//! Streaming backtests settle worker-backed catalog reads before dispatching the next data
//! command or advancing simulated time. The backtest runner sets one wall-clock deadline per
//! command and waits for worker replies on synchronous channels. The data engine processes each
//! reply synchronously and defers paging until the runner checks the deadline.

#[cfg(feature = "streaming")]
use std::time::{Duration, Instant};
use std::{
    any::Any,
    cell::{Cell, OnceCell, RefCell},
    collections::BTreeSet,
    fmt::{Debug, Display},
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    rc::{Rc, Weak},
    sync::Arc,
};

use ahash::{AHashMap, AHashSet};
use indexmap::IndexMap;
use nautilus_analysis::{PortfolioStatistics, analyzer::PortfolioAnalyzer};
#[cfg(feature = "streaming")]
use nautilus_common::runner::drain_data_cmd_queue_with;
use nautilus_common::{
    actor::{self, CallbackDispatchError, DataActor, DataActorNative, QueuedCallbackScope},
    cache::{Cache, MixedOrderMirrorCheckpoint},
    clients::ExecutionClient,
    clock::{Clock, VirtualClock},
    component::{Component, component_state, stop_component},
    enums::{ComponentState, LogColor},
    log_info,
    logging::{
        logging_clock_set_realtime_mode, logging_clock_set_static_mode,
        logging_clock_set_static_time,
    },
    messages::execution::{
        CancelOrder, SubmitOrder, bond::BondCommandLane, futures::FuturesCommandLane,
    },
    msgbus::{self, MessagingSwitchboard},
    runner::{
        SyncDataCommandSender, SyncTradingCommandSender, clear_command_queues,
        data_cmd_queue_is_empty, drain_data_cmd_queue, drain_trading_cmd_queue,
        replace_data_cmd_sender, replace_exec_cmd_sender, trading_cmd_queue_is_empty,
    },
    timer::{TimeEvent, TimeEventCallback, TimeEventHandler},
};
use nautilus_core::{
    DurationNanos, UUID4, UnixNanos, datetime::unix_nanos_to_iso8601,
    string::formatting::Separable, time::nanos_since_unix_epoch,
};
use nautilus_data::client::DataClientAdapter;
use nautilus_execution::{matching_engine::ExpirationIssue, models::fill::FillModelHandle};
use nautilus_model::{
    accounts::{Account, AccountAny},
    data::{
        Bar, Data, DataBatch, DataRef, HasTsInit, InstrumentClose, InstrumentStatus,
        OrderBookDelta, OrderBookDeltas, OrderBookDepth, QuoteTick, TradeTick, order::BookOrder,
    },
    enums::{
        AccountType, AggregationSource, BarIntervalType, BookType, InstrumentCloseType, OmsType,
        PriceType,
    },
    financial::{ExactMoney, VariationFormula},
    identifiers::{AccountId, ClientId, ComponentId, InstrumentId, StrategyId, TraderId, Venue},
    instruments::{Bond, FuturesContract, Instrument, InstrumentAny},
    orderbook::OrderBook,
    orders::{Order, OrderAny},
    position::Position,
    types::Price,
};
#[cfg(feature = "streaming")]
use nautilus_persistence::catalog::worker::CatalogReadTimeout;
use nautilus_portfolio::portfolio::is_snapshot_timer;
use nautilus_risk::engine::{MixedSubmissionsRoute, RiskEngine};
use nautilus_system::{
    config::NautilusKernelConfig,
    event_store::EventStoreFactory,
    kernel::NautilusKernel,
    trader::{BacktestOrderCounts, Trader},
};
use nautilus_trading::{
    ExecutionAlgorithm, ExecutionAlgorithmNative,
    strategy::{MarketExitStopErrors, Strategy, StrategyNative},
};

use crate::{
    accumulator::{TimeEventAccumulator, compare_time_handlers},
    config::{BacktestEngineConfig, SimulatedVenueConfig},
    data_client::BacktestDataClient,
    data_iterator::BacktestDataIterator,
    exchange::{SettlementScope, SimulatedExchange},
    execution_client::BacktestExecutionClient,
    modules::dated_mixed::MixedRuntimeInstruction,
    result::{
        BacktestResult, CanonicalBacktestResult, CanonicalBacktestState, CanonicalDiagnostic,
        CanonicalDiagnosticCode, CanonicalRunOutcome,
    },
};

const CALLBACK_DRAIN_BUDGET: usize = 1024;
const SKIPPED_PRECISION_MISMATCH: &str = "execution.skipped_precision_mismatch";
const SHUTDOWN_REASON: &str = "shutdown.reason";
#[cfg(feature = "streaming")]
const CATALOG_READ_TIMEOUT: Duration = Duration::from_secs(120);

type FuturesRouteEvidence =
    Rc<dyn Fn(&SubmitOrder, UnixNanos) -> anyhow::Result<(VariationFormula, ExactMoney)>>;
type MixedStrategyMemory = Vec<(StrategyId, IndexMap<String, Vec<u8>>)>;

type MixedRecoveryState = (
    MixedStrategyMemory,
    Option<Vec<BacktestOrderCounts>>,
    Option<MixedFeedCheckpoint>,
);

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MixedLocalTrigger {
    mirror: MixedOrderMirrorCheckpoint,
    // Activation is cached separately from the native order event history.
    activation: Option<Price>,
}

impl MixedLocalTrigger {
    fn replay(
        &self,
        at: UnixNanos,
        lane: &FuturesCommandLane,
        risk: &RiskEngine,
        cache: &Cache,
    ) -> anyhow::Result<OrderAny> {
        use nautilus_model::{
            enums::{OrderStatus, OrderType, TimeInForce, TriggerType},
            events::OrderEventAny,
        };

        let mut order = OrderAny::from_events(self.mirror.events.clone())?;
        let id = order.instrument_id();
        let valid_tif = match order.time_in_force() {
            TimeInForce::Day | TimeInForce::Gtd => true,
            tif @ (TimeInForce::Ioc | TimeInForce::Fok) => {
                matches!(
                    order.order_type(),
                    OrderType::StopLimit | OrderType::LimitIfTouched
                ) && order.emulation_trigger() == Some(TriggerType::BidAsk)
                    && order.expire_time().is_none()
                    && matches!(cache.instrument(&id), Some(InstrumentAny::Bond(_)))
                    && cache.supports_calculated_bond_tif(id, lane.strategy_id, lane.client_id, tif)
            }
            _ => false,
        };
        anyhow::ensure!(
            order.status() == OrderStatus::Emulated
                && order.trader_id() == lane.trader_id
                && order.strategy_id() == lane.strategy_id
                && self.mirror.client_id == lane.client_id
                && risk.has_mixed_submit_route(id)
                && order
                    .trigger_instrument_id()
                    .is_none_or(|trigger| trigger == id)
                && matches!(
                    order.emulation_trigger(),
                    Some(TriggerType::BidAsk | TriggerType::Default)
                )
                && matches!(
                    order.order_type(),
                    OrderType::StopLimit | OrderType::LimitIfTouched | OrderType::TrailingStopLimit
                )
                && valid_tif
                && order.expire_time().is_none_or(|expiry| expiry > at)
                && order.order_list_id().is_none()
                && order.parent_order_id().is_none()
                && order.linked_order_ids().is_none_or(<[_]>::is_empty)
                && order.exec_algorithm_id().is_none()
                && order.account_id().is_none()
                && order.venue_order_id().is_none()
                && order.ts_init() <= at
                && order.ts_last() <= at
                && self.mirror.events.iter().skip(1).all(|event| matches!(
                    event,
                    OrderEventAny::Emulated(_) | OrderEventAny::Updated(_)
                ) && event.client_order_id()
                    == order.client_order_id()
                    && event.instrument_id() == id
                    && event.trader_id() == lane.trader_id
                    && event.strategy_id() == lane.strategy_id
                    && event.ts_event() <= at
                    && event.account_id().is_none()
                    && event.venue_order_id().is_none()),
            "unsupported or inconsistent mixed local trigger"
        );

        if let Some(price) = self.activation {
            let OrderAny::TrailingStopLimit(inner) = &mut order else {
                anyhow::bail!("unexpected mixed trigger activation");
            };
            anyhow::ensure!(
                inner.activation_price.is_none_or(|value| value == price),
                "mixed activation price mismatch"
            );
            inner.activation_price = Some(price);
            inner.set_activated();
        }
        Ok(order)
    }
}

// Keep the event boundaries and cross-stream tie order of the native feed.
#[derive(serde::Serialize, serde::Deserialize)]
enum MixedFeedRow {
    Depth(Box<OrderBookDepth>),
    Status(InstrumentStatus),
    Close(InstrumentClose),
    Trade(TradeTick),
    Bar(Bar),
    Quote(QuoteTick),
    Delta(OrderBookDelta),
    Deltas(OrderBookDeltas),
}

impl MixedFeedRow {
    fn check_scope(data: DataRef<'_>, risk: &RiskEngine) -> anyhow::Result<()> {
        anyhow::ensure!(
            (observation_time(data).is_some()
                || matches!(data, DataRef::BookDelta(_) | DataRef::BookDeltas(_)))
                && risk.has_mixed_submit_route(data.instrument_id()),
            "mixed checkpoints require scheduled observations or L3 deltas for a routed instrument"
        );
        Ok(())
    }

    fn from_row(data: DataRef<'_>) -> anyhow::Result<Self> {
        match data {
            DataRef::BookDepth(row) => Ok(Self::Depth(Box::new(row.clone()))),
            DataRef::InstrumentStatus(row) => Ok(Self::Status(*row)),
            DataRef::InstrumentClose(row) => Ok(Self::Close(*row)),
            DataRef::Trade(row) => Ok(Self::Trade(*row)),
            DataRef::Bar(row) => Ok(Self::Bar(*row)),
            DataRef::Quote(row) => Ok(Self::Quote(*row)),
            DataRef::BookDelta(row) => Ok(Self::Delta(*row)),
            DataRef::BookDeltas(rows) => Ok(Self::Deltas(rows.clone())),
            _ => anyhow::bail!("unsupported mixed checkpoint data type"),
        }
    }

    fn data(&self) -> DataRef<'_> {
        match self {
            Self::Depth(row) => DataRef::BookDepth(row),
            Self::Status(row) => DataRef::InstrumentStatus(row),
            Self::Close(row) => DataRef::InstrumentClose(row),
            Self::Trade(row) => DataRef::Trade(row),
            Self::Bar(row) => DataRef::Bar(row),
            Self::Quote(row) => DataRef::Quote(row),
            Self::Delta(row) => DataRef::BookDelta(row),
            Self::Deltas(rows) => DataRef::BookDeltas(rows),
        }
    }

    fn into_data(self) -> Data {
        match self {
            Self::Depth(row) => Data::BookDepth(row),
            Self::Status(row) => Data::InstrumentStatus(row),
            Self::Close(row) => Data::InstrumentClose(row),
            Self::Trade(row) => Data::Trade(row),
            Self::Bar(row) => Data::Bar(row),
            Self::Quote(row) => Data::Quote(row),
            Self::Delta(row) => Data::BookDelta(row),
            Self::Deltas(rows) => Data::BookDeltas(Box::new(rows)),
        }
    }
}

// The strategy sees the original public book. Its FIFO and sizes can differ
// from the financial module's separately checkpointed executable depth.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MixedPublicBook {
    id: InstrumentId,
    #[serde(default = "MixedPublicBook::legacy_book_type")]
    book_type: BookType,
    orders: Vec<BookOrder>,
    sequence: u64,
    ts_last: UnixNanos,
    update_count: u64,
}

impl MixedPublicBook {
    // Versions 4 through 6 stored only managed L3 books.
    fn legacy_book_type() -> BookType {
        BookType::L3_MBO
    }

    fn check_route(
        &self,
        catalog: &BTreeSet<InstrumentId>,
        risk: &RiskEngine,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            risk.has_mixed_submit_route(self.id)
                && match self.book_type {
                    BookType::L2_MBP => true,
                    BookType::L3_MBO => catalog.contains(&self.id),
                    BookType::L1_MBP => false,
                },
            "unexpected mixed public order book"
        );
        Ok(())
    }

    fn capture(book: &OrderBook) -> Self {
        Self {
            id: book.instrument_id,
            book_type: book.book_type,
            orders: book
                .bids(None)
                .chain(book.asks(None))
                .flat_map(|level| level.iter().copied())
                .collect(),
            sequence: book.sequence,
            ts_last: book.ts_last,
            update_count: book.update_count,
        }
    }

    fn restore(self, at: UnixNanos) -> anyhow::Result<OrderBook> {
        anyhow::ensure!(
            self.ts_last <= at && self.orders.len() <= 1_000_000 && self.update_count < u64::MAX,
            "invalid mixed public book boundary"
        );
        let mut book = OrderBook::new(self.id, self.book_type);
        let mut levels = AHashSet::new();
        let mut ids = AHashSet::new();

        for order in self.orders {
            anyhow::ensure!(
                order.side.is_some()
                    && order.price.is_positive()
                    && order.size.is_positive()
                    && match self.book_type {
                        BookType::L2_MBP => levels.insert((order.side, order.price)),
                        BookType::L3_MBO => order.order_id != 0 && ids.insert(order.order_id),
                        BookType::L1_MBP => false,
                    },
                "invalid mixed public order"
            );
            // L2 IDs derive from price and are rebuilt by the native book.
            book.add(order, 0, self.sequence, self.ts_last);
        }
        book.sequence = self.sequence;
        book.ts_last = self.ts_last;
        book.update_count = self.update_count;
        Ok(book)
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MixedFeedCheckpoint {
    // Restore cache contents without publishing past rows to subscribers.
    history: Vec<QuoteTick>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    statuses: Vec<InstrumentStatus>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    closes: Vec<InstrumentClose>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    trades: Vec<TradeTick>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    bars: Vec<Bar>,
    // Version 3 stored just the remaining quote rows.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending: Vec<QuoteTick>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    feed: Vec<MixedFeedRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    books: Vec<MixedPublicBook>,
    held: Vec<MixedLocalTrigger>,
}

impl MixedFeedCheckpoint {
    fn supports_version(&self, version: u32) -> bool {
        (version == 3 || self.pending.is_empty())
            && (version >= 4 || self.books.is_empty())
            && (version >= 5 || (self.trades.is_empty() && self.bars.is_empty()))
            && (version >= 6 || (self.statuses.is_empty() && self.closes.is_empty()))
            && (version >= 7
                || self
                    .books
                    .iter()
                    .all(|book| book.book_type == BookType::L3_MBO))
            && self.feed.iter().all(|row| match row {
                MixedFeedRow::Depth(_) => version >= 7,
                MixedFeedRow::Quote(_) | MixedFeedRow::Delta(_) | MixedFeedRow::Deltas(_) => {
                    version >= 4
                }
                MixedFeedRow::Trade(_) | MixedFeedRow::Bar(_) => version >= 5,
                MixedFeedRow::Status(_) | MixedFeedRow::Close(_) => version >= 6,
            })
    }

    fn validate(&self, at: UnixNanos, risk: &RiskEngine, cache: &Cache) -> anyhow::Result<()> {
        anyhow::ensure!(
            (self.pending.is_empty() || self.feed.is_empty())
                && self.feed.iter().all(|row| row.data().ts_init() > at
                    && risk.has_mixed_submit_route(row.data().instrument_id()))
                && self
                    .feed
                    .windows(2)
                    .all(|pair| pair[0].data().ts_init() <= pair[1].data().ts_init()),
            "invalid mixed continuation feed"
        );

        for row in &self.feed {
            if let Some(event) = observation_time(row.data()) {
                validate_scheduled_observation(row.data(), event)?;
            }

            if let MixedFeedRow::Deltas(rows) = row {
                anyhow::ensure!(
                    rows.deltas
                        .iter()
                        .all(|delta| delta.instrument_id == rows.instrument_id)
                        && rows.deltas.last().is_some_and(|last| (
                            last.flags,
                            last.sequence,
                            last.ts_event,
                            last.ts_init
                        ) == (
                            rows.flags,
                            rows.sequence,
                            rows.ts_event,
                            rows.ts_init
                        )),
                    "invalid mixed L3 batch"
                );
            }
        }

        anyhow::ensure!(
            self.statuses
                .windows(2)
                .all(|pair| pair[0].instrument_id <= pair[1].instrument_id)
                && self
                    .statuses
                    .chunk_by(|a, b| a.instrument_id == b.instrument_id)
                    .all(|rows| rows.len() <= cache.config().data_capacity
                        && risk.has_mixed_submit_route(rows[0].instrument_id)
                        && rows.iter().all(|row| row.ts_init <= at)),
            "invalid mixed status history"
        );
        anyhow::ensure!(
            self.closes
                .windows(2)
                .all(|pair| pair[0].instrument_id < pair[1].instrument_id)
                && self
                    .closes
                    .iter()
                    .all(|row| row.ts_init <= at && risk.has_mixed_submit_route(row.instrument_id)),
            "invalid mixed close history"
        );

        for close in &self.closes {
            validate_scheduled_observation(DataRef::InstrumentClose(close), close.ts_event)?;
        }

        for rows in self
            .trades
            .chunk_by(|a, b| a.instrument_id == b.instrument_id)
        {
            anyhow::ensure!(
                rows.len() <= cache.config().data_capacity
                    && risk.has_mixed_submit_route(rows[0].instrument_id)
                    && rows.iter().all(|trade| trade.ts_event <= trade.ts_init
                        && trade.ts_init <= at
                        && trade.size.is_positive()),
                "invalid mixed trade history"
            );
        }
        anyhow::ensure!(
            self.trades.windows(2).all(|pair| {
                (pair[0].instrument_id, pair[0].ts_init) <= (pair[1].instrument_id, pair[1].ts_init)
            }),
            "out-of-order mixed trade history"
        );

        for rows in self.bars.chunk_by(|a, b| a.bar_type == b.bar_type) {
            let kind = rows[0].bar_type;
            anyhow::ensure!(
                kind.is_externally_aggregated()
                    && kind.is_standard()
                    && risk.has_mixed_submit_route(kind.instrument_id())
                    && rows.len() <= cache.config().bar_capacity
                    && rows
                        .iter()
                        .all(|bar| bar.ts_event <= bar.ts_init && bar.ts_init <= at)
                    && rows
                        .windows(2)
                        .all(|pair| pair[0].ts_init <= pair[1].ts_init
                            && (pair[0].ts_event < pair[1].ts_event
                                || (pair[0].ts_event == pair[1].ts_event
                                    && !kind.spec().is_time_aggregated()))),
                "invalid mixed bar history"
            );
        }
        anyhow::ensure!(
            self.bars
                .windows(2)
                .all(|pair| pair[0].bar_type <= pair[1].bar_type),
            "out-of-order mixed bar types"
        );
        let mut counts = AHashMap::new();
        anyhow::ensure!(
            self.history.windows(2).all(|pair| {
                (pair[0].instrument_id, pair[0].ts_init) <= (pair[1].instrument_id, pair[1].ts_init)
            }),
            "out-of-order mixed quote history"
        );

        for row in &self.history {
            let count = counts.entry(row.instrument_id).or_insert(0_usize);
            *count += 1;
            anyhow::ensure!(
                row.ts_init <= at && *count <= cache.config().data_capacity,
                "mixed quote history exceeds boundary or cache capacity"
            );
        }
        anyhow::ensure!(
            self.pending.iter().all(|row| row.ts_init > at)
                && self
                    .pending
                    .windows(2)
                    .all(|pair| pair[0].ts_init <= pair[1].ts_init),
            "mixed pending quotes must follow the checkpoint in time order"
        );

        for row in self.history.iter().chain(&self.pending) {
            anyhow::ensure!(
                risk.has_mixed_submit_route(row.instrument_id)
                    && row.ts_event <= row.ts_init
                    && row.bid_price.precision == row.ask_price.precision
                    && row.bid_size.precision == row.ask_size.precision,
                "invalid mixed checkpoint quote"
            );
        }
        Ok(())
    }
}

/// Runtime and explicit user-owned strategy memory at one checkpoint boundary.
/// Subscriptions and timers must be recreated by recovery-aware startup code.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MixedStrategyCheckpoint {
    version: u32,
    at: UnixNanos,
    revision: u64,
    runtime: Vec<u8>,
    runtime_digest: String,
    strategies: MixedStrategyMemory,
    #[serde(default)]
    order_counts: Option<Vec<BacktestOrderCounts>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    quotes: Option<MixedFeedCheckpoint>,
}

impl MixedStrategyCheckpoint {
    fn encode(&self) -> anyhow::Result<(Vec<u8>, String)> {
        let bytes = serde_json::to_vec(self)?;
        anyhow::ensure!(
            bytes.len() <= 1536 * 1024 * 1024,
            "mixed strategy checkpoint too large"
        );
        let digest = blake3::hash(&bytes).to_hex().to_string();
        Ok((bytes, digest))
    }

    fn validate(&self, at: UnixNanos, revision: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            matches!(
                (self.version, &self.order_counts, &self.quotes),
                (1, None, None) | (2, Some(_), None) | (3..=7, Some(_), Some(_))
            ) && self
                .quotes
                .as_ref()
                .is_none_or(|feed| feed.supports_version(self.version))
                && self.at == at
                && self.revision == revision,
            "mixed strategy checkpoint metadata mismatch"
        );
        Ok(())
    }
}

/// Explicit strategy-side handle for an isolated dated futures venue.
/// The normal generic order cache is deliberately not mutated by this API.
/// Call from strategy or timer callbacks on the simulation thread.
#[derive(Clone)]
pub struct FuturesRuntimeCommands {
    module: Rc<crate::modules::dated_futures_clearing::DatedFuturesClearingModule>,
    exchange: Weak<RefCell<SimulatedExchange>>,
    risk: Weak<RefCell<RiskEngine>>,
    clock: Weak<RefCell<dyn Clock>>,
    lane: FuturesCommandLane,
}

impl Debug for FuturesRuntimeCommands {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(FuturesRuntimeCommands))
            .field("lane", &self.lane)
            .finish_non_exhaustive()
    }
}

impl FuturesRuntimeCommands {
    /// Submit a standard explicit-position limit command with sourced terms
    /// and a fee bound. Success means collateral is committed, not filled.
    ///
    /// # Errors
    /// Returns an error if it encounters unsupported commands, risk limits, unavailable state or
    /// wallet drift.
    pub fn submit(
        &self,
        command: &SubmitOrder,
        formula: VariationFormula,
        fee_bound: ExactMoney,
    ) -> anyhow::Result<()> {
        let clock = self
            .clock
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("futures clock dropped"))?;
        let now = clock.try_borrow()?.timestamp_ns();
        let risk = self
            .risk
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("futures risk engine dropped"))?;
        let exchange = self
            .exchange
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("futures exchange dropped"))?;
        // Obtain the exchange before staging so a reentrant command cannot
        // leave a pending transaction that was never offered to the wallet.
        let venue = exchange.try_borrow_mut()?;
        venue.check_callback_error()?;
        venue.set_clock_time(now);
        let update = {
            let mut risk = risk.try_borrow_mut()?;
            self.module
                .stage_runtime_submit(&mut risk, &self.lane, command, formula, fee_bound, now)?
        };
        Self::commit(&self.module, &venue, &update)?;
        drop(venue);
        self.module.publish_committed_notifications()
    }

    // RiskEngine already holds its own mutable borrow on standard dispatch.
    // Never reborrow it or publish strategy events until the command drain.
    fn submit_from_risk(
        &self,
        risk: &mut RiskEngine,
        command: &SubmitOrder,
        formula: VariationFormula,
        fee_bound: ExactMoney,
    ) -> anyhow::Result<()> {
        let now = risk.clock().try_borrow()?.timestamp_ns();
        let exchange = self
            .exchange
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("futures exchange dropped"))?;
        let venue = exchange.try_borrow_mut()?;
        venue.check_callback_error()?;
        venue.set_clock_time(now);
        let update = self
            .module
            .stage_runtime_submit(risk, &self.lane, command, formula, fee_bound, now)?;
        Self::commit(&self.module, &venue, &update)
    }

    fn cancel_from_execution(&self, command: &CancelOrder) -> anyhow::Result<()> {
        let clock = self
            .clock
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("futures clock dropped"))?;
        let now = clock.try_borrow()?.timestamp_ns();
        let exchange = self
            .exchange
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("futures exchange dropped"))?;
        let venue = exchange.try_borrow_mut()?;
        venue.check_callback_error()?;
        venue.set_clock_time(now);
        let update = self.module.stage_runtime_cancel(&self.lane, command, now)?;
        Self::commit(&self.module, &venue, &update)
    }

    /// Cancel an outstanding reservation, synchronizing released collateral.
    /// # Errors
    /// Returns an error if it encounters unknown ownership, expired command or wallet drift.
    pub fn cancel(&self, command: &CancelOrder) -> anyhow::Result<()> {
        let clock = self
            .clock
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("futures clock dropped"))?;
        let now = clock.try_borrow()?.timestamp_ns();
        let exchange = self
            .exchange
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("futures exchange dropped"))?;
        let venue = exchange.try_borrow_mut()?;
        venue.check_callback_error()?;
        venue.set_clock_time(now);
        let update = self.module.stage_runtime_cancel(&self.lane, command, now)?;
        Self::commit(&self.module, &venue, &update)?;
        drop(venue);
        self.module.publish_committed_notifications()
    }

    fn commit(
        module: &crate::modules::dated_futures_clearing::DatedFuturesClearingModule,
        venue: &SimulatedExchange,
        update: &crate::modules::IsolatedFuturesWalletUpdate,
    ) -> anyhow::Result<()> {
        use crate::modules::{AccountAdjustmentError, AccountAdjustmentOutcome, SimulationModule};
        let result = venue.apply_isolated_futures_wallet(update);
        let outcome = match &result {
            Ok(()) => AccountAdjustmentOutcome::Applied,
            Err(e) => AccountAdjustmentOutcome::Failed(
                AccountAdjustmentError::AccountStateGeneration(e.to_string()),
            ),
        };
        let ack = module.acknowledge(&[outcome]);
        result.and(ack)
    }
}

/// Explicit callback-side mixed runtime handle. It deliberately does not
/// route generic native order events or create generic native positions.
#[derive(Clone)]
pub struct MixedRuntimeCommands {
    module: Rc<crate::modules::dated_mixed::DatedMixedModule>,
    exchange: Weak<RefCell<SimulatedExchange>>,
    risk: Weak<RefCell<RiskEngine>>,
    clock: Weak<RefCell<dyn Clock>>,
    lane: FuturesCommandLane,
}

impl Debug for MixedRuntimeCommands {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(MixedRuntimeCommands))
            .field("lane", &self.lane)
            .finish_non_exhaustive()
    }
}

impl MixedRuntimeCommands {
    /// Reserve a standard native DAY or GTD limit instruction from a strategy callback.
    /// The next eligible market observation may generate a simulated fill.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid command, inactive runtime, risk or wallet
    /// mismatch.
    pub fn submit(
        &self,
        command: &SubmitOrder,
        treatment: crate::modules::dated_mixed::MixedRuntimeTreatment,
        fee_bound: ExactMoney,
    ) -> anyhow::Result<()> {
        let clock = self
            .clock
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("mixed clock dropped"))?;
        let now = clock.try_borrow()?.timestamp_ns();
        let risk = self
            .risk
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("mixed risk engine dropped"))?;
        let exchange = self
            .exchange
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("mixed exchange dropped"))?;
        let venue = exchange.try_borrow_mut()?;
        venue.check_callback_error()?;
        venue.set_clock_time(now);
        let update = {
            let mut risk = risk.try_borrow_mut()?;
            self.module.stage_runtime_instructions(
                &mut risk,
                &self.lane,
                &[MixedRuntimeInstruction {
                    command: command.clone(),
                    modification: None,
                    evidence: (treatment, fee_bound),
                }],
                now,
            )?
        };
        self.commit(&venue, &update)
    }

    // Risk already holds its mutable borrow during normal strategy dispatch.
    fn submit_from_risk(
        &self,
        risk: &mut RiskEngine,
        instructions: &[MixedRuntimeInstruction<'_>],
    ) -> anyhow::Result<()> {
        let now = risk.clock().try_borrow()?.timestamp_ns();
        let exchange = self
            .exchange
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("mixed exchange dropped"))?;
        let venue = exchange.try_borrow_mut()?;
        venue.check_callback_error()?;
        venue.set_clock_time(now);
        let update = self
            .module
            .stage_runtime_instructions(risk, &self.lane, instructions, now)?;
        self.commit(&venue, &update)
    }

    /// Cancel an outstanding owned reservation.
    ///
    /// # Errors
    /// Returns an error if it encounters wrong owner, unavailable state or wallet mismatch.
    pub fn cancel(&self, command: &CancelOrder) -> anyhow::Result<()> {
        let clock = self
            .clock
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("mixed clock dropped"))?;
        let now = clock.try_borrow()?.timestamp_ns();
        let exchange = self
            .exchange
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("mixed exchange dropped"))?;
        let venue = exchange.try_borrow_mut()?;
        venue.check_callback_error()?;
        venue.set_clock_time(now);
        let update = self.module.stage_runtime_cancel(&self.lane, command, now)?;
        self.commit(&venue, &update)
    }

    /// Export an acknowledged native mixed runtime boundary. The caller must
    /// retain the digest independently and capture strategy state separately.
    ///
    /// # Errors
    /// Returns an error if it encounters dropped runtime, queued venue commands or incomplete
    /// boundaries.
    pub fn capture_checkpoint(&self) -> anyhow::Result<(Vec<u8>, String)> {
        let clock = self
            .clock
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("mixed clock dropped"))?;
        let at = clock.try_borrow()?.timestamp_ns();
        let exchange = self
            .exchange
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("mixed exchange dropped"))?;
        let venue = exchange.try_borrow()?;
        venue.check_callback_error()?;
        anyhow::ensure!(
            !venue.has_pending_commands(at),
            "mixed checkpoint has pending venue commands"
        );
        self.module.capture_runtime_checkpoint(at)
    }

    /// Validate a recovery package against this runtime's configuration
    /// without changing the native account, clock or cache.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid packages and incompatible financial or mirror
    /// state.
    pub fn verify_checkpoint(
        &self,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        self.module
            .verify_runtime_checkpoint(bytes, digest, revision, at)
    }

    fn commit(
        &self,
        venue: &SimulatedExchange,
        update: &crate::modules::IsolatedFuturesWalletUpdate,
    ) -> anyhow::Result<()> {
        use crate::modules::{AccountAdjustmentError, AccountAdjustmentOutcome, SimulationModule};
        let result = venue.apply_isolated_futures_wallet(update);
        let outcome = match &result {
            Ok(()) => AccountAdjustmentOutcome::Applied,
            Err(e) => AccountAdjustmentOutcome::Failed(
                AccountAdjustmentError::AccountStateGeneration(e.to_string()),
            ),
        };
        let ack = self.module.acknowledge(&[outcome]);
        result.and(ack)
    }
}

/// Core backtesting engine for running event-driven strategy backtests on historical data.
///
/// The `BacktestEngine` provides a high-fidelity simulation environment that processes
/// historical market data chronologically through an event-driven architecture. It maintains
/// simulated exchanges with realistic order matching and execution, allowing strategies
/// to be tested exactly as they would run in live trading:
///
/// - Event-driven data replay with configurable latency models.
/// - Multi-venue and multi-asset support.
/// - Realistic order matching and execution simulation.
/// - Strategy and portfolio performance analysis.
/// - Transition from backtesting to live trading.
pub struct BacktestEngine {
    kernel: NautilusKernel,
    instance_id: UUID4,
    config: BacktestEngineConfig,
    accumulator: TimeEventAccumulator,
    run_config_id: Option<String>,
    run_id: Option<UUID4>,
    event_store_run_id: Option<String>,
    #[cfg(feature = "streaming")]
    replay_mode: ReplayMode,
    venues: IndexMap<Venue, Rc<RefCell<SimulatedExchange>>>,
    exec_clients: Vec<BacktestExecutionClient>,
    initial_instruments: Option<AHashMap<InstrumentId, InitialInstrument>>,
    pending_depth: AHashMap<InstrumentId, PendingDepth>,
    has_book_processed: AHashSet<InstrumentId>,
    data_iterator: BacktestDataIterator,
    pub(crate) contract_windows: crate::contract::ContractWindows,
    replay_metadata: ReplayDataMetadata,
    replay_observer: Option<Box<dyn FnMut()>>,
    iteration: usize,
    force_stop: bool,
    panicked: bool,
    mixed_recovery_failed: bool,
    mixed_strategy_runtime: Option<MixedRuntimeCommands>,
    mixed_checkpoint_at: Option<UnixNanos>,
    mixed_captured_checkpoint: Option<(Vec<u8>, String)>,
    mixed_pending_checkpoint: Option<MixedStrategyCheckpoint>,
    last_ns: UnixNanos,
    last_module_ns: Option<UnixNanos>,
    dynamic_module_timers: AHashMap<Venue, UnixNanos>,
    last_liquidation_ns: Option<UnixNanos>,
    end_ns: UnixNanos,
    run_started: Option<UnixNanos>,
    run_finished: Option<UnixNanos>,
    backtest_start: Option<UnixNanos>,
    backtest_end: Option<UnixNanos>,
    precision_skip_warned: Cell<bool>,
    funding_error: Option<String>,
    terminal_error: Option<TerminalRunError>,
}

impl Debug for BacktestEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(BacktestEngine))
            .field("instance_id", &self.instance_id)
            .field("run_config_id", &self.run_config_id)
            .field("run_id", &self.run_id)
            .finish_non_exhaustive()
    }
}

impl BacktestEngine {
    /// Create a new [`BacktestEngine`] instance.
    ///
    /// # Errors
    ///
    /// Returns an error if the core `NautilusKernel` fails to initialize.
    pub fn new(mut config: BacktestEngineConfig) -> anyhow::Result<Self> {
        // The engine does not replay `add_instrument` on reset, so reruns rely
        // on the cache retaining instruments regardless of the caller's config.
        let mut cache_config = config.cache.unwrap_or_default();
        cache_config.drop_instruments_on_reset = false;
        config.cache = Some(cache_config);

        let factory: Option<EventStoreFactory> = if let Some(store) = config.event_store.clone() {
            anyhow::ensure!(
                config.instance_id.is_some(),
                "event_store requires a stable instance_id"
            );
            anyhow::ensure!(
                !store.base_dir.as_os_str().is_empty(),
                "event_store requires a base_dir"
            );
            anyhow::ensure!(
                store.replay_from_run_id.is_none() || config.load_state,
                "Event-store replay requires load_state=true"
            );
            Some(Box::new(move |instance_id, clock| {
                Ok(Box::new(
                    nautilus_event_store::EventStoreLifecycle::boot_for_backtest(
                        store,
                        instance_id,
                        clock,
                    )?,
                ))
            }))
        } else {
            None
        };
        let kernel =
            NautilusKernel::new_with("BacktestEngine".to_string(), config.clone(), None, factory)?;
        let instance_id = kernel.instance_id;

        #[cfg(feature = "python")]
        if let Some(controller) = config.controller.as_ref() {
            Trader::add_controller_from_importable_config(&kernel.trader, controller)?;
        }
        #[cfg(not(feature = "python"))]
        if let Some(controller) = config.controller.as_ref() {
            anyhow::bail!(
                "BacktestEngineConfig.controller for importable controller '{}' requires the python feature",
                controller.controller_path
            );
        }

        Ok(Self {
            kernel,
            instance_id,
            config,
            accumulator: TimeEventAccumulator::new(),
            run_config_id: None,
            run_id: None,
            event_store_run_id: None,
            #[cfg(feature = "streaming")]
            replay_mode: ReplayMode::OneShot,
            venues: IndexMap::new(),
            exec_clients: Vec::new(),
            initial_instruments: None,
            pending_depth: AHashMap::new(),
            has_book_processed: AHashSet::new(),
            data_iterator: BacktestDataIterator::new(),
            contract_windows: crate::contract::ContractWindows::default(),
            replay_metadata: ReplayDataMetadata::default(),
            replay_observer: None,
            iteration: 0,
            force_stop: false,
            panicked: false,
            mixed_recovery_failed: false,
            mixed_strategy_runtime: None,
            mixed_checkpoint_at: None,
            mixed_captured_checkpoint: None,
            mixed_pending_checkpoint: None,
            last_ns: UnixNanos::default(),
            last_module_ns: None,
            dynamic_module_timers: AHashMap::new(),
            last_liquidation_ns: None,
            end_ns: UnixNanos::default(),
            run_started: None,
            run_finished: None,
            backtest_start: None,
            backtest_end: None,
            precision_skip_warned: Cell::new(false),
            funding_error: None,
            terminal_error: None,
        })
    }

    /// Returns a reference to the underlying kernel.
    #[must_use]
    pub const fn kernel(&self) -> &NautilusKernel {
        &self.kernel
    }

    /// Returns a mutable reference to the underlying kernel.
    pub fn kernel_mut(&mut self) -> &mut NautilusKernel {
        &mut self.kernel
    }

    /// Returns the trader ID for this engine.
    #[must_use]
    pub fn trader_id(&self) -> TraderId {
        self.kernel.trader_id()
    }

    /// Returns the machine ID for this engine.
    #[must_use]
    pub fn machine_id(&self) -> &str {
        self.kernel.machine_id()
    }

    /// Returns the unique instance ID for this engine.
    #[must_use]
    pub fn instance_id(&self) -> UUID4 {
        self.instance_id
    }

    /// Returns the current iteration count.
    #[must_use]
    pub fn iteration(&self) -> usize {
        self.iteration
    }

    /// Returns the last run config ID, if any.
    #[must_use]
    pub fn run_config_id(&self) -> Option<&str> {
        self.run_config_id.as_deref()
    }

    /// Returns the last run ID, if any.
    #[must_use]
    pub const fn run_id(&self) -> Option<UUID4> {
        self.run_id
    }

    /// Returns the current or most recently sealed journal run ID.
    #[must_use]
    pub fn event_store_run_id(&self) -> Option<&str> {
        self.event_store_run_id.as_deref()
    }

    /// Returns when the last run started, if any.
    #[must_use]
    pub const fn run_started(&self) -> Option<UnixNanos> {
        self.run_started
    }

    /// Returns when the last run finished, if any.
    #[must_use]
    pub const fn run_finished(&self) -> Option<UnixNanos> {
        self.run_finished
    }

    pub(crate) const fn catalog_read_timed_out(&self) -> bool {
        matches!(
            self.terminal_error,
            Some(TerminalRunError::CatalogRead(_) | TerminalRunError::CatalogOutputSeal(_))
        )
    }

    /// Returns the last backtest range start, if any.
    #[must_use]
    pub const fn backtest_start(&self) -> Option<UnixNanos> {
        self.backtest_start
    }

    /// Returns the last backtest range end, if any.
    #[must_use]
    pub const fn backtest_end(&self) -> Option<UnixNanos> {
        self.backtest_end
    }

    pub(crate) const fn has_replay_data(&self) -> bool {
        self.replay_metadata.len > 0
    }

    pub(crate) fn replay_start(&self, start: Option<UnixNanos>) -> UnixNanos {
        start.unwrap_or_else(|| self.replay_metadata.ts_first.unwrap_or_default())
    }

    /// Sets a callback to run after each processed replay row.
    ///
    /// The callback runs after the data engine and cache borrows are released.
    /// [`Self::reset`] retains it for subsequent runs. [`Self::dispose`] drops it.
    /// Pass `None` to remove it earlier.
    pub fn set_replay_observer(&mut self, observer: Option<Box<dyn FnMut()>>) {
        self.replay_observer = observer;
    }

    /// Returns the list of registered venue identifiers.
    #[must_use]
    pub fn list_venues(&self) -> Vec<Venue> {
        self.venues.keys().copied().collect()
    }

    /// Configure an isolated historical futures venue from authenticated
    /// dated terms, confirmed fills and clearing publications.
    ///
    /// No generic execution or inferred fee is used: the fee model is a
    /// placeholder for the native exchange, and every fill has explicit fees.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid configuration, a previously started run or
    /// duplicate venue.
    pub fn add_historical_futures_replay(
        &mut self,
        config: crate::modules::dated_futures_clearing::HistoricalFuturesReplayConfig,
    ) -> anyhow::Result<()> {
        use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};

        use crate::modules::SimulationModuleHandle;
        anyhow::ensure!(
            self.run_id.is_none(),
            "configure historical futures replay before running"
        );
        let venue = config.venue;
        let (module, _) = config.build()?;
        let balances = module.starting_balances()?;
        let config = SimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(balances)
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .modules(vec![SimulationModuleHandle::from_rc(Rc::new(module))])
            .build()?;
        self.add_venue(config)
    }

    /// Configure an exclusive RUB wallet for confirmed mixed financial replay.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid configuration, a previously started run or
    /// duplicate venue.
    pub fn add_historical_mixed_replay(
        &mut self,
        config: crate::modules::dated_mixed::MixedReplayConfig,
    ) -> anyhow::Result<()> {
        self.install_mixed_replay(config).map(|_| ())
    }

    /// Install a historical mixed venue with automatic durable financial checkpoints.
    /// The directory must exist and must not contain a previous recovery head.
    /// This is checkpoint export, not native engine resume.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid configuration, existing checkpoint state or
    /// venue conflicts.
    #[cfg(unix)]
    pub fn add_checkpointed_historical_mixed_replay(
        &mut self,
        config: crate::modules::dated_mixed::MixedReplayConfig,
        directory: std::path::PathBuf,
    ) -> anyhow::Result<()> {
        use crate::modules::dated_mixed::DatedMixedModule;
        let venue = config.venue;
        anyhow::ensure!(
            self.run_id.is_none() && !self.venues.contains_key(&venue),
            "configure checkpointed mixed replay before running on a fresh venue"
        );
        let module = Rc::new(DatedMixedModule::new(config)?);
        module.enable_financial_checkpoints(directory)?;
        self.install_mixed_module(venue, module).map(|_| ())
    }

    /// Verify and advance an isolated historical checkpoint using the supplied
    /// configuration without mutating a `BacktestEngine` or native cache.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid configuration, checkpoint or nonconsecutive
    /// boundaries.
    pub fn advance_historical_mixed_checkpoint(
        config: crate::modules::dated_mixed::MixedReplayConfig,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
        next_at: UnixNanos,
    ) -> anyhow::Result<(Vec<u8>, String)> {
        let module = crate::modules::dated_mixed::DatedMixedModule::new(config)?;
        module.advance_core_checkpoint(bytes, digest, revision, at, next_at)
    }

    /// Resume a durable historical mixed core and return the last committed
    /// head and accumulated report. This does not resume a native strategy.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid configuration, stale generations and failed
    /// replay steps.
    #[cfg(unix)]
    pub fn resume_historical_mixed_checkpoint(
        config: crate::modules::dated_mixed::MixedReplayConfig,
        directory: &std::path::Path,
        minimum_generation: u64,
        max_steps: usize,
    ) -> anyhow::Result<(
        crate::modules::dated_mixed::MixedCoreHead,
        crate::modules::dated_mixed::MixedRunReport,
    )> {
        let module = crate::modules::dated_mixed::DatedMixedModule::new(config)?;
        module.resume_latest_core(directory, minimum_generation, max_steps)
    }

    /// JSON interface to bounded historical recovery, using the existing exact
    /// report schema and decimal-string checkpoint counters.
    #[cfg(unix)]
    /// # Errors
    /// Returns an error if the operation encounters invalid checkpoint data, mismatched source
    /// lineage, or failed replay.
    pub fn resume_historical_mixed_checkpoint_json(
        config_json: &str,
        directory: &std::path::Path,
        minimum_generation: u64,
        max_steps: usize,
    ) -> anyhow::Result<String> {
        use crate::modules::dated_mixed::HistoricalMixedReplayConfig;
        anyhow::ensure!(
            config_json.len() <= 128 * 1024 * 1024,
            "historical mixed configuration size limit exceeded"
        );
        let wire: HistoricalMixedReplayConfig = serde_json::from_str(config_json)?;
        let (head, report) = Self::resume_historical_mixed_checkpoint(
            wire.into_config()?,
            directory,
            minimum_generation,
            max_steps,
        )?;
        Ok(serde_json::to_string(&serde_json::json!({
            "schema": "nautilus-mixed-recovery/v1",
            "head": {
                "generation": head.generation.to_string(),
                "revision": head.revision.to_string(),
                "at_ns": head.at.as_u64().to_string(),
                "digest": head.digest,
                "config_digest": head.config_digest,
            },
            "report": crate::result::mixed_reports_json(&[report])?,
        }))?)
    }

    /// Configure an explicit mixed strategy callback lane. Generic Strategy
    /// `submit_order` routing remains disabled until order mirrors are installed.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid owner, duplicate venue or incompatible replay
    /// configuration.
    pub fn add_mixed_runtime_replay(
        &mut self,
        config: crate::modules::dated_mixed::MixedReplayConfig,
        lane: FuturesCommandLane,
    ) -> anyhow::Result<MixedRuntimeCommands> {
        anyhow::ensure!(
            lane.trader_id == self.config.trader_id(),
            "mixed runtime trader mismatch"
        );
        let venue = config.venue;
        let module = self.install_mixed_replay(config)?;
        self.bind_mixed_runtime(venue, module, lane)
    }

    fn bind_mixed_runtime(
        &self,
        venue: Venue,
        module: Rc<crate::modules::dated_mixed::DatedMixedModule>,
        lane: FuturesCommandLane,
    ) -> anyhow::Result<MixedRuntimeCommands> {
        let exchange = self
            .venues
            .get(&venue)
            .ok_or_else(|| anyhow::anyhow!("missing installed mixed venue"))?;
        Ok(MixedRuntimeCommands {
            module,
            exchange: Rc::downgrade(exchange),
            risk: Rc::downgrade(&self.kernel.risk_engine),
            clock: Rc::downgrade(&self.kernel.clock),
            lane,
        })
    }

    /// Attach native order mirrors to an installed explicit mixed runtime.
    /// Definitions are cached without creating generic matching engines.
    ///
    /// # Errors
    /// Returns an error if it encounters incompatible definitions, cache ownership or running
    /// engine.
    pub fn register_mixed_runtime_cache(
        &mut self,
        runtime: &MixedRuntimeCommands,
        definitions: Vec<InstrumentAny>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.run_id.is_none(),
            "register mixed mirrors before running"
        );
        let venue = runtime
            .exchange
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("mixed exchange dropped"))?;
        anyhow::ensure!(
            self.venues
                .values()
                .any(|exchange| Rc::ptr_eq(exchange, &venue)),
            "mixed runtime belongs to a different engine"
        );
        let handle: Rc<dyn crate::modules::SimulationModule> = runtime.module.clone();
        anyhow::ensure!(
            venue.borrow().contains_module(&handle),
            "mixed runtime module not installed"
        );
        let ids = runtime.module.attach_runtime_cache(
            self.kernel.cache.clone(),
            Rc::downgrade(&self.kernel.risk_engine),
            definitions,
        )?;
        self.kernel
            .portfolio
            .borrow()
            .register_dated_mixed_observations(runtime.module.account_id(), &ids)?;
        Ok(())
    }

    /// Restore a native mixed runtime and finish its remaining scheduled replay.
    /// This initial recovery lane is intentionally restricted to a single
    /// dedicated venue, no external replay rows and no actor/strategy memory.
    /// The historical native order mirrors remain observable but are never
    /// resubmitted to a generic matching engine.
    ///
    /// # Errors
    /// Returns an error if it encounters nonfresh engines, unsupported runtime owners or invalid
    /// recovery. If owner initialization has begun and recovery fails, reset is required.
    #[expect(
        clippy::too_many_arguments,
        reason = "the existing runtime continuation takes explicit recovery, clock, and run controls"
    )]
    pub fn run_recovered_mixed_runtime(
        &mut self,
        runtime: &MixedRuntimeCommands,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
        end: UnixNanos,
        run_config_id: Option<String>,
    ) -> anyhow::Result<()> {
        self.run_recovered_mixed_runtime_inner(
            runtime,
            bytes,
            digest,
            revision,
            at,
            end,
            run_config_id,
            None,
        )
    }

    fn capture_mixed_feed(
        &self,
        at: UnixNanos,
        runtime: &MixedRuntimeCommands,
    ) -> anyhow::Result<Option<MixedFeedCheckpoint>> {
        let cache = self.kernel.cache.try_borrow()?;
        let mut local = cache.orders_active_local(None, None, None, None, None);
        let mut commands = self
            .kernel
            .order_emulator
            .get_emulator()
            .get_submit_order_commands();

        let depth = runtime.module.catalog_depth();
        if depth.is_empty() && !self.has_replay_data() && local.is_empty() && commands.is_empty() {
            return Ok(None);
        }
        local.sort_unstable_by_key(|order| order.client_order_id());
        let mut held = Vec::new();

        for order in local {
            let id = order.client_order_id();
            let command = commands
                .remove(&id)
                .ok_or_else(|| anyhow::anyhow!("missing mixed emulator command"))?;
            let mirror = MixedOrderMirrorCheckpoint {
                events: order.events_ref().to_vec(),
                position_id: cache.position_id(&id).copied(),
                client_id: cache.client_id(&id).copied(),
            };
            anyhow::ensure!(
                command.position_id == mirror.position_id
                    && command.client_id == mirror.client_id
                    && command.params.is_none(),
                "mixed emulator command routing mismatch"
            );
            let activation = match &*order {
                OrderAny::TrailingStopLimit(inner) if inner.is_activated => Some(
                    inner
                        .activation_price
                        .ok_or_else(|| anyhow::anyhow!("missing trailing activation"))?,
                ),
                _ => None,
            };
            let trigger = MixedLocalTrigger { mirror, activation };
            let replayed =
                trigger.replay(at, &runtime.lane, &self.kernel.risk_engine.borrow(), &cache)?;
            anyhow::ensure!(
                replayed.price() == order.price()
                    && replayed.trigger_price() == order.trigger_price()
                    && replayed.quantity() == order.quantity(),
                "mixed local trigger history mismatch"
            );
            held.push(trigger);
        }
        anyhow::ensure!(commands.is_empty(), "unmatched mixed emulator command");
        anyhow::ensure!(
            depth.is_empty() || !self.kernel.data_engine.borrow().config().buffer_deltas,
            "mixed checkpoint requires complete L3 frames"
        );
        let mut ids = BTreeSet::new();
        let mut feed = Vec::new();
        self.data_iterator.visit_static_rows(|data, consumed| {
            anyhow::ensure!(
                consumed == (data.ts_init() <= at),
                "mixed feed cursor disagrees with checkpoint"
            );
            ids.insert(data.instrument_id());
            if !consumed {
                feed.push(MixedFeedRow::from_row(data)?);
            }
            Ok(())
        })?;
        // Stable sorting preserves stream priority and within-stream ties.
        feed.sort_by_key(|row| row.data().ts_init());
        ids.extend(
            cache
                .instrument_ids(None)
                .into_iter()
                .copied()
                .filter(|id| self.kernel.risk_engine.borrow().has_mixed_submit_route(*id)),
        );
        let books = ids
            .iter()
            .filter_map(|id| cache.order_book(id))
            .map(|book| {
                let snapshot = MixedPublicBook::capture(book);
                snapshot.check_route(depth, &self.kernel.risk_engine.borrow())?;
                Ok(snapshot)
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let mut history = Vec::new();
        let mut statuses = Vec::new();
        let mut closes = Vec::new();
        let mut trades = Vec::new();
        let mut bars = Vec::new();
        let mut kinds = cache.bar_types(None, None, AggregationSource::External);
        kinds.sort_unstable();

        for kind in kinds {
            if ids.contains(&kind.instrument_id())
                && let Some(rows) = cache.bars(kind)
            {
                bars.extend(rows.into_iter().rev());
            }
        }

        for id in ids {
            if let Some(rows) = cache.instrument_statuses(&id) {
                statuses.extend(rows.into_iter().rev());
            }

            if let Some(close) = cache.instrument_close(&id) {
                closes.push(*close);
            }

            if let Some(rows) = cache.trades(&id) {
                trades.extend(rows.into_iter().rev());
            }

            if let Some(rows) = cache.quotes(&id) {
                history.extend(rows.into_iter().rev());
            }
        }
        runtime.module.check_status_history(&statuses)?;
        let quotes = MixedFeedCheckpoint {
            history,
            statuses,
            closes,
            trades,
            bars,
            pending: Vec::new(),
            feed,
            books,
            held,
        };
        quotes.validate(at, &self.kernel.risk_engine.borrow(), &cache)?;
        Ok(Some(quotes))
    }

    /// Capture strategy-owned memory with the native runtime at a caller-established
    /// quiescent boundary. Save callbacks must be side-effect free. Strategy startup
    /// must recreate subscriptions and timers and must not duplicate historical orders.
    ///
    /// # Errors
    /// Returns an error if the operation encounters an active or inconsistent runtime checkpoint or
    /// a failed strategy state callback.
    pub fn capture_mixed_strategy_checkpoint(
        &self,
        runtime: &MixedRuntimeCommands,
        revision: u64,
    ) -> anyhow::Result<(Vec<u8>, String)> {
        self.mixed_strategy_package(runtime, revision)?.encode()
    }

    fn mixed_strategy_package(
        &self,
        runtime: &MixedRuntimeCommands,
        revision: u64,
    ) -> anyhow::Result<MixedStrategyCheckpoint> {
        anyhow::ensure!(
            self.run_id.is_some()
                && self.run_finished.is_none()
                && !self.mixed_recovery_failed
                && self.venues.len() == 1
                && data_cmd_queue_is_empty()
                && trading_cmd_queue_is_empty(),
            "mixed strategy checkpoint requires an active quiescent scheduled engine"
        );
        let exchange = runtime
            .exchange
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("mixed exchange dropped"))?;
        anyhow::ensure!(
            self.venues
                .values()
                .any(|venue| Rc::ptr_eq(venue, &exchange)),
            "mixed runtime does not belong to this engine"
        );
        let at = self.kernel.clock.try_borrow()?.timestamp_ns();
        let (bytes, digest) = runtime.capture_checkpoint()?;
        runtime.verify_checkpoint(&bytes, &digest, revision, at)?;
        let counts = self.kernel.trader.try_borrow()?.backtest_order_counts()?;
        let strategies = Trader::capture_backtest_strategy_state(&self.kernel.trader)?;
        anyhow::ensure!(
            self.kernel.trader.try_borrow()?.backtest_order_counts()? == counts,
            "strategy save callback changed order factory counters"
        );
        anyhow::ensure!(
            data_cmd_queue_is_empty() && trading_cmd_queue_is_empty(),
            "strategy save callback queued commands"
        );
        let (after, after_digest) = runtime.capture_checkpoint()?;
        anyhow::ensure!(
            after == bytes && after_digest == digest,
            "strategy save callback changed mixed runtime"
        );
        let quotes = self.capture_mixed_feed(at, runtime)?;
        let package = MixedStrategyCheckpoint {
            version: if quotes.is_some() { 7 } else { 2 },
            quotes,
            order_counts: Some(counts),
            at,
            revision,
            runtime: bytes,
            runtime_digest: digest,
            strategies,
        };
        Ok(package)
    }

    /// Resume a checkpoint with explicitly recovery-aware strategies. Strategy
    /// load callbacks run before `on_start`; `on_start` must recreate future-only
    /// subscriptions and timers. Arbitrary callback or timer images are not supported.
    ///
    /// # Errors
    /// Returns an error if the operation encounters an incompatible checkpoint, strategy state, or
    /// execution continuation.
    #[expect(
        clippy::too_many_arguments,
        reason = "the existing restart API keeps recovery identity and run controls explicit"
    )]
    pub fn run_recovered_mixed_strategy(
        &mut self,
        runtime: &MixedRuntimeCommands,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
        end: UnixNanos,
        run_config_id: Option<String>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            bytes.len() <= 1536 * 1024 * 1024 && blake3::hash(bytes).to_hex().as_str() == digest,
            "mixed strategy checkpoint size or digest mismatch"
        );
        let package: MixedStrategyCheckpoint = serde_json::from_slice(bytes)?;
        package.validate(at, revision)?;
        self.run_recovered_mixed_runtime_inner(
            runtime,
            &package.runtime,
            &package.runtime_digest,
            revision,
            at,
            end,
            run_config_id,
            Some((package.strategies, package.order_counts, package.quotes)),
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "shares the live continuation controls with the public restart entry points"
    )]
    fn run_recovered_mixed_runtime_inner(
        &mut self,
        runtime: &MixedRuntimeCommands,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
        end: UnixNanos,
        run_config_id: Option<String>,
        strategy_memory: Option<MixedRecoveryState>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.run_id.is_none()
                && !self.mixed_recovery_failed
                && self.venues.len() == 1
                && !self.has_replay_data()
                && at < end
                && !self.kernel.is_event_store_replay_configured(),
            "mixed runtime recovery requires a fresh dedicated scheduled engine"
        );
        {
            let trader = self.kernel.trader.borrow();
            anyhow::ensure!(
                trader.actor_ids().is_empty() && trader.exec_algorithm_ids().is_empty(),
                "actor/algorithm recovery requires an explicit state protocol"
            );
            let ids = trader.strategy_ids();
            anyhow::ensure!(
                match &strategy_memory {
                    Some((states, _, _)) => ids.iter().eq(states.iter().map(|(id, _)| id)),
                    None => ids.is_empty(),
                },
                "mixed strategy recovery registration mismatch"
            );
        }
        anyhow::ensure!(
            runtime.module.catalog_depth().is_empty()
                || (matches!(&strategy_memory, Some((_, _, Some(_))))
                    && !self.kernel.data_engine.borrow().config().buffer_deltas),
            "mixed catalog recovery requires a strategy checkpoint and complete L3 frames"
        );
        let exchange = runtime
            .exchange
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("mixed exchange dropped"))?;
        let handle: Rc<dyn crate::modules::SimulationModule> = runtime.module.clone();
        anyhow::ensure!(
            self.venues
                .values()
                .any(|venue| Rc::ptr_eq(venue, &exchange))
                && exchange.borrow().contains_module(&handle),
            "mixed runtime does not belong to this engine"
        );
        let (update, statement, option_cash) = runtime
            .module
            .runtime_recovery_statement(bytes, digest, revision, at)?;
        self.with_queued_callbacks(|engine, stop_errors| {
            let result = (|| -> anyhow::Result<()> {
                let clocks = engine.collect_all_clocks();
                Self::set_all_clocks_time(&clocks, at);
                // Account and kernel owners must exist before reconciliation;
                // schedule registration must wait for the restored cursors.
                engine
                    .kernel
                    .portfolio
                    .borrow()
                    .register_mixed_snapshot_account(runtime.module.account_id())?;
                engine.initialize_run_owners(at, run_config_id, &clocks)?;
                anyhow::ensure!(
                    !engine.kernel.is_event_store_replay(),
                    "event-store recovery is not supported by mixed runtime"
                );
                {
                    let venue = exchange.try_borrow_mut()?;
                    venue.set_clock_time(at);
                    venue.apply_wallet_with_statement(
                        &update,
                        Some(statement),
                        Some(option_cash),
                    )?;
                }
                runtime
                    .module
                    .install_runtime_checkpoint(bytes, digest, revision, at)?;
                {
                    let portfolio = engine.kernel.portfolio.borrow().clone_shallow();
                    let venue = exchange.try_borrow()?;
                    venue.prepare_module_portfolios(&portfolio, at, end, false)?;
                    venue.open_module_portfolios(&portfolio, at)?;
                }
                engine.set_scheduled_module_timers(at)?;

                if let Some((states, counts, quotes)) = strategy_memory {
                    if let Some(quotes) = quotes {
                        {
                            let mut cache = engine.kernel.cache.try_borrow_mut()?;
                            quotes.validate(at, &engine.kernel.risk_engine.borrow(), &cache)?;
                            anyhow::ensure!(
                                quotes
                                    .history
                                    .iter()
                                    .chain(&quotes.pending)
                                    .all(|row| !cache.has_quotes(&row.instrument_id)),
                                "mixed recovery requires an empty quote cache"
                            );

                            anyhow::ensure!(
                                quotes
                                    .trades
                                    .iter()
                                    .all(|trade| !cache.has_trades(&trade.instrument_id))
                                    && quotes.bars.iter().all(|bar| !cache.has_bars(&bar.bar_type)),
                                "mixed recovery requires an empty trade and bar cache"
                            );

                            runtime.module.check_status_history(&quotes.statuses)?;
                            anyhow::ensure!(
                                quotes.statuses.iter().all(|row| cache
                                    .instrument_status(&row.instrument_id)
                                    .is_none())
                                    && quotes.closes.iter().all(|row| cache
                                        .instrument_close(&row.instrument_id)
                                        .is_none()),
                                "mixed recovery requires an empty status and close cache"
                            );

                            for status in quotes.statuses {
                                cache.add_instrument_status(status)?;
                            }

                            for close in quotes.closes {
                                cache.cache_instrument_close(close);
                            }

                            for book in quotes.books {
                                book.check_route(
                                    runtime.module.catalog_depth(),
                                    &engine.kernel.risk_engine.borrow(),
                                )?;
                                anyhow::ensure!(
                                    !cache.has_order_book(&book.id),
                                    "duplicate mixed public order book"
                                );
                                cache.add_order_book(book.restore(at)?)?;
                            }

                            for trigger in quotes.held {
                                let order = trigger.replay(
                                    at,
                                    &runtime.lane,
                                    &engine.kernel.risk_engine.borrow(),
                                    &cache,
                                )?;
                                anyhow::ensure!(
                                    cache.order(&order.client_order_id()).is_none(),
                                    "duplicate mixed local trigger"
                                );
                                cache.add_order(
                                    order,
                                    trigger.mirror.position_id,
                                    trigger.mirror.client_id,
                                    false,
                                )?;
                            }

                            for trade in quotes.trades {
                                cache.add_trade(trade)?;
                            }

                            for bar in quotes.bars {
                                cache.add_bar(bar)?;
                            }

                            for quote in quotes.history {
                                cache.add_quote(quote)?;
                            }
                        }

                        if !quotes.feed.is_empty() {
                            engine.add_data(
                                quotes
                                    .feed
                                    .into_iter()
                                    .map(MixedFeedRow::into_data)
                                    .collect(),
                                None,
                                true,
                                true,
                            )?;
                        }

                        if !quotes.pending.is_empty() {
                            engine.add_data(
                                quotes.pending.into_iter().map(Data::Quote).collect(),
                                None,
                                true,
                                true,
                            )?;
                        }
                    }

                    if let Some(counts) = counts {
                        engine
                            .kernel
                            .trader
                            .try_borrow()?
                            .restore_backtest_order_counts(&counts)?;
                    }
                    Trader::restore_backtest_strategy_state(&engine.kernel.trader, states)?;
                    anyhow::ensure!(
                        data_cmd_queue_is_empty() && trading_cmd_queue_is_empty(),
                        "strategy load callback queued commands before startup"
                    );
                }
                engine.start_trader()?;
                engine.run_batch(Some(at), Some(end), None, false, stop_errors)
            })();

            if result.is_err() {
                engine.mixed_recovery_failed = true;
                engine.abort_run();
            }
            result
        })
    }

    /// Register standard Strategy submit/modify/cancel dispatch for all instruments
    /// in an explicit mixed runtime. Evidence supplies dated treatment and fee
    /// bounds; native order events are delivered only after acknowledgement.
    ///
    /// # Errors
    /// Returns an error if it encounters a running engine, foreign runtime, duplicate route or
    /// incompatible definitions.
    #[expect(clippy::type_complexity)]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "keeps the existing shared evidence handle in the public route API"
    )]
    pub fn register_mixed_strategy_routes(
        &mut self,
        runtime: &MixedRuntimeCommands,
        definitions: Vec<InstrumentAny>,
        evidence: Rc<
            dyn Fn(
                &SubmitOrder,
                UnixNanos,
            ) -> anyhow::Result<(
                crate::modules::dated_mixed::MixedRuntimeTreatment,
                ExactMoney,
            )>,
        >,
    ) -> anyhow::Result<()> {
        let ids: Vec<_> = definitions
            .iter()
            .map(|definition| {
                (
                    definition.id(),
                    matches!(definition, InstrumentAny::Bond(_)),
                )
            })
            .collect();
        {
            let risk = self.kernel.risk_engine.borrow();
            let execution = self.kernel.exec_engine.borrow();
            anyhow::ensure!(
                ids.iter().all(|(id, _)| !risk.has_mixed_submit_route(*id)
                    && !risk.has_futures_submit_route(*id)
                    && !risk.has_bond_submit_route(*id)
                    && !execution.has_mixed_cancel_route(*id)
                    && !execution.has_futures_cancel_route(*id)
                    && !execution.has_bond_cancel_route(*id)),
                "conflicting mixed strategy route"
            );
        }
        self.register_mixed_runtime_cache(runtime, definitions)?;
        let submit = runtime.clone();
        let source = evidence.clone();
        let admission: MixedSubmissionsRoute = Rc::new(move |risk, commands| {
            let at = risk.clock().try_borrow()?.timestamp_ns();
            let mut instructions = Vec::with_capacity(commands.len());

            for command in commands {
                instructions.push(MixedRuntimeInstruction {
                    command: command.clone(),
                    modification: None,
                    evidence: source(command, at)?,
                });
            }
            submit.submit_from_risk(risk, &instructions)
        });

        for (id, is_bond) in ids {
            self.kernel
                .risk_engine
                .borrow_mut()
                .register_mixed_submissions_route(id, Rc::clone(&admission))?;
            let modify = runtime.clone();
            let source = evidence.clone();
            self.kernel
                .risk_engine
                .borrow_mut()
                .register_mixed_modifications_route(
                    id,
                    Rc::new(move |risk, changes| {
                        let at = risk.clock().try_borrow()?.timestamp_ns();
                        let mut instructions = Vec::with_capacity(changes.len());

                        for change in changes {
                            let command = modify.module.project_modification(change)?;
                            let evidence = source(&command, at)?;
                            instructions.push(MixedRuntimeInstruction {
                                command,
                                modification: Some(change),
                                evidence,
                            });
                        }
                        modify.submit_from_risk(risk, &instructions)
                    }),
                )?;
            let cancel = runtime.clone();
            self.kernel
                .exec_engine
                .borrow_mut()
                .register_mixed_cancel_route(id, Rc::new(move |cmd| cancel.cancel(cmd)))?;

            if is_bond {
                let mut cache = self.kernel.cache.borrow_mut();
                let strategy = runtime.lane.strategy_id;
                let client = runtime.lane.client_id;
                cache.bind_immediate_bond_route(id, strategy, client);
                cache.bind_fok_bond_route(id, strategy, client);
                if runtime.module.has_day_sessions(id) {
                    cache.bind_scheduled_bond_route(id, strategy, client);
                } else {
                    cache.bind_calculated_bond_route(id, strategy, client);
                }
            }
            self.add_market_data_client_if_not_exists(id.venue);
        }
        Ok(())
    }

    fn install_mixed_replay(
        &mut self,
        config: crate::modules::dated_mixed::MixedReplayConfig,
    ) -> anyhow::Result<Rc<crate::modules::dated_mixed::DatedMixedModule>> {
        use crate::modules::dated_mixed::DatedMixedModule;
        anyhow::ensure!(
            self.run_id.is_none(),
            "configure mixed replay before running"
        );
        let venue = config.venue;
        let module = Rc::new(DatedMixedModule::new(config)?);
        self.install_mixed_module(venue, module)
    }

    fn install_mixed_module(
        &mut self,
        venue: Venue,
        module: Rc<crate::modules::dated_mixed::DatedMixedModule>,
    ) -> anyhow::Result<Rc<crate::modules::dated_mixed::DatedMixedModule>> {
        use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};

        use crate::modules::SimulationModuleHandle;
        let balances = module.starting_balances()?;
        let config = SimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(balances)
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
            .build()?;
        self.add_venue(config)?;
        Ok(module)
    }

    /// Configure one standard mixed strategy from explicit native definitions,
    /// historical L3 and data-only fee/settlement policies.
    /// Single orders without a position ID use the strategy's NETTING ID.
    /// Independent list legs retain separate position IDs.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid configuration, conflicting routes or unsupported
    /// definitions.
    pub fn add_mixed_strategy_replay(
        &mut self,
        config: crate::modules::dated_mixed::MixedStrategyReplayConfig,
        definitions: Vec<InstrumentAny>,
    ) -> anyhow::Result<()> {
        let runtime = self.install_mixed_strategy_replay(config, definitions)?;
        self.mixed_strategy_runtime = Some(runtime);
        Ok(())
    }

    fn install_mixed_strategy_replay(
        &mut self,
        config: crate::modules::dated_mixed::MixedStrategyReplayConfig,
        definitions: Vec<InstrumentAny>,
    ) -> anyhow::Result<MixedRuntimeCommands> {
        use crate::modules::dated_mixed::DatedMixedModule;
        let lane = FuturesCommandLane {
            trader_id: self.config.trader_id(),
            strategy_id: config.strategy_id,
            client_id: config.client_id,
        };
        let (historical, evidence) = config.build(&definitions)?;
        anyhow::ensure!(
            self.run_id.is_none() && !self.venues.contains_key(&historical.venue),
            "configure a new mixed strategy venue before running"
        );
        {
            let risk = self.kernel.risk_engine.borrow();
            let execution = self.kernel.exec_engine.borrow();
            let cache = self.kernel.cache.borrow();
            anyhow::ensure!(
                definitions.iter().all(|definition| {
                    let id = definition.id();
                    cache.instrument(&id).is_none()
                        && !risk.has_mixed_submit_route(id)
                        && !risk.has_bond_submit_route(id)
                        && !risk.has_futures_submit_route(id)
                        && !execution.has_mixed_cancel_route(id)
                        && !execution.has_bond_cancel_route(id)
                        && !execution.has_futures_cancel_route(id)
                }),
                "mixed strategy requires fresh instrument and route ownership"
            );
        }
        let venue = historical.venue;
        let module = Rc::new(DatedMixedModule::build(historical, true)?);
        let module = self.install_mixed_module(venue, module)?;
        let account = module.account_id();
        let strategy = lane.strategy_id;
        let runtime = self.bind_mixed_runtime(venue, Rc::clone(&module), lane)?;
        let bonds: Vec<_> = definitions
            .iter()
            .filter(|item| matches!(item, InstrumentAny::Bond(_)))
            .map(Instrument::id)
            .collect();
        let source = Rc::new(crate::modules::dated_mixed::MixedStrategySource { module, evidence });
        let preview = Rc::clone(&source);
        self.register_mixed_strategy_routes(
            &runtime,
            definitions,
            Rc::new(move |command, at| source.evidence.submission(command, at)),
        )?;

        for id in bonds {
            self.kernel.portfolio().bind_bond_limit_pricing(
                account,
                id,
                strategy,
                &preview,
                crate::modules::dated_mixed::MixedStrategySource::limit_terms,
            );
        }
        Ok(runtime)
    }

    /// Configure the same data-only strategy routes and resume a previously
    /// captured strategy checkpoint. Strategies must already be registered.
    /// This is a one-shot recovery engine; failed installation requires disposal.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid JSON, definitions, checkpoint or recovery
    /// lifecycle.
    #[expect(
        clippy::too_many_arguments,
        reason = "the existing JSON restart API keeps paths, identity, and run controls explicit"
    )]
    pub fn run_recovered_mixed_strategy_json(
        &mut self,
        config_json: &str,
        definitions: Vec<InstrumentAny>,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
        end: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            config_json.len() <= 128 * 1024 * 1024
                && bytes.len() <= 1536 * 1024 * 1024
                && blake3::hash(bytes).to_hex().as_str() == digest,
            "mixed recovery input size or digest mismatch"
        );
        let package: MixedStrategyCheckpoint = serde_json::from_slice(bytes)?;
        package.validate(at, revision)?;
        anyhow::ensure!(
            self.run_id.is_none()
                && self.venues.is_empty()
                && !self.has_replay_data()
                && !self.mixed_recovery_failed
                && at < end
                && !self.kernel.is_event_store_replay_configured(),
            "mixed JSON recovery requires a fresh scheduled engine"
        );
        {
            let trader = self.kernel.trader.borrow();
            anyhow::ensure!(
                trader.actor_ids().is_empty()
                    && trader.exec_algorithm_ids().is_empty()
                    && trader
                        .strategy_ids()
                        .iter()
                        .eq(package.strategies.iter().map(|(id, _)| id)),
                "mixed strategy recovery registration mismatch"
            );
        }
        let config: crate::modules::dated_mixed::MixedStrategyReplayConfig =
            serde_json::from_str(config_json)?;
        let result = (|| {
            let runtime = self.install_mixed_strategy_replay(config, definitions)?;
            self.mixed_strategy_runtime = Some(runtime.clone());
            self.run_recovered_mixed_runtime_inner(
                &runtime,
                &package.runtime,
                &package.runtime_digest,
                revision,
                at,
                end,
                None,
                Some((package.strategies, package.order_counts, package.quotes)),
            )
        })();

        if result.is_err() {
            self.mixed_recovery_failed = true;
        }
        result
    }

    #[cfg(feature = "streaming")]
    pub(crate) fn resume_configured_mixed_strategy(
        &mut self,
        resume: &crate::config::MixedStrategyResume,
        at: UnixNanos,
        end: UnixNanos,
        run_config_id: String,
    ) -> anyhow::Result<()> {
        let runtime = self
            .mixed_strategy_runtime
            .clone()
            .ok_or_else(|| anyhow::anyhow!("missing configured mixed strategy runtime"))?;
        self.run_recovered_mixed_strategy(
            &runtime,
            &resume.checkpoint,
            &resume.digest,
            resume.revision,
            at,
            end,
            Some(run_config_id),
        )
    }

    /// Request an in-memory strategy checkpoint at an exact scheduled replay
    /// boundary. Capture occurs after settlement, samples and notification delivery.
    /// A timestamp that is never reached produces no checkpoint.
    /// Scheduled observations, including L2 snapshots, and L3 deltas retain their remaining rows.
    /// Unsupported local triggers and other external feeds prevent capture.
    ///
    /// # Errors
    /// Returns an error if the operation encounters an invalid clock, duplicate request, or an
    /// unregistered mixed runtime.
    pub fn request_mixed_strategy_checkpoint(&mut self, at: UnixNanos) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.run_id.is_none()
                && self.mixed_strategy_runtime.is_some()
                && self.venues.len() == 1
                && !at.is_zero()
                && self.mixed_checkpoint_at.is_none()
                && self.mixed_captured_checkpoint.is_none(),
            "mixed checkpoint requires a fresh configured scheduled engine"
        );
        let risk = self.kernel.risk_engine.borrow();
        self.data_iterator
            .visit_static_rows(|data, _| MixedFeedRow::check_scope(data, &risk))?;
        self.mixed_checkpoint_at = Some(at);
        Ok(())
    }

    pub(crate) fn discard_mixed_checkpoint(&mut self) {
        self.mixed_pending_checkpoint = None;
        self.mixed_checkpoint_at = None;
    }

    /// Take the requested checkpoint after the run has supplied all remaining rows.
    pub fn take_mixed_strategy_checkpoint(&mut self) -> Option<(Vec<u8>, String)> {
        self.mixed_captured_checkpoint.take()
    }

    /// Parse the versioned data-only mixed strategy configuration.
    ///
    /// # Errors
    /// Returns an error if it encounters oversized/invalid JSON and incompatible native
    /// definitions.
    pub fn add_mixed_strategy_replay_json(
        &mut self,
        config_json: &str,
        definitions: Vec<InstrumentAny>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            config_json.len() <= 128 * 1024 * 1024,
            "mixed strategy configuration size limit exceeded"
        );
        self.add_mixed_strategy_replay(serde_json::from_str(config_json)?, definitions)
    }

    /// Decode a versioned historical mixed configuration before registering a venue.
    ///
    /// # Errors
    /// Returns an error if it encounters oversized or malformed JSON, unsupported versions and
    /// invalid replay configuration.
    pub fn add_historical_mixed_replay_json(&mut self, config_json: &str) -> anyhow::Result<()> {
        use crate::modules::dated_mixed::HistoricalMixedReplayConfig;
        anyhow::ensure!(
            config_json.len() <= 128 * 1024 * 1024,
            "historical mixed configuration size limit exceeded"
        );
        let wire: HistoricalMixedReplayConfig = serde_json::from_str(config_json)?;
        self.add_historical_mixed_replay(wire.into_config()?)
    }

    /// Dedicated exact mixed reports. Generic native position-based
    /// statistics do not describe the separate financial ledger.
    #[must_use]
    pub fn mixed_run_reports(&self) -> Vec<crate::modules::dated_mixed::MixedRunReport> {
        let mut reports: Vec<_> = self
            .venues
            .values()
            .flat_map(|exchange| exchange.borrow().mixed_run_reports())
            .collect();
        reports.sort_by_key(|report| report.account.to_string());
        reports
    }

    /// Serialize exact mixed samples and completed economic performance.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid performance input and serialization errors.
    pub fn mixed_run_reports_json(&self) -> anyhow::Result<String> {
        Ok(serde_json::to_string(&crate::result::mixed_reports_json(
            &self.mixed_run_reports(),
        )?)?)
    }

    /// Parse the versioned historical replay configuration from JSON.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid JSON, oversized configuration or invalid
    /// financial inputs.
    pub fn add_historical_futures_replay_json(&mut self, config_json: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            config_json.len() <= 128 * 1024 * 1024,
            "historical futures configuration size limit exceeded"
        );
        self.add_historical_futures_replay(serde_json::from_str(config_json)?)
    }

    /// # Errors
    ///
    /// Returns an error if the venue is already registered, initializing the simulated exchange
    /// fails, or registering its execution client fails.
    pub fn add_venue(&mut self, config: SimulatedVenueConfig) -> anyhow::Result<()> {
        // `routing` and `frozen_account` flow to the exec client, so capture
        // them before the config is consumed by the exchange constructor.
        let venue = config.venue;
        if self.venues.contains_key(&venue) {
            anyhow::bail!("Venue {venue} is already registered");
        }

        let routing = Some(config.routing);
        let frozen_account = Some(config.frozen_account);
        let use_message_queue = config.use_message_queue;

        let cash_fees = if config.account_type == AccountType::Cash && !config.frozen_account {
            config.fee_model.maker_taker_model()
        } else {
            None
        };

        let mut exchange =
            SimulatedExchange::new(config, self.kernel.cache.clone(), self.kernel.clock.clone())?;
        exchange.settle_on_command_arrival = self.config.settle_on_command_arrival;
        let exchange = Rc::new(RefCell::new(exchange));

        let account_id = AccountId::from(format!("{venue}-001").as_str());

        let exec_client = BacktestExecutionClient::new(
            self.config.trader_id(),
            account_id,
            &exchange,
            self.kernel.cache.clone(),
            self.kernel.clock.clone(),
            routing,
            frozen_account,
        );

        if !use_message_queue {
            exchange
                .borrow_mut()
                .set_event_handler(exec_client.order_event_handler());
        }

        exchange
            .borrow_mut()
            .register_client(Rc::new(exec_client.clone()));

        {
            let mut exec_engine = self.kernel.exec_engine.borrow_mut();
            let client_id = exec_client.client_id();
            exec_engine.register_client(Box::new(exec_client.clone()))?;
            if let Err(e) = exec_engine.register_venue_routing(client_id, venue) {
                exec_engine.deregister_client(client_id)?;
                return Err(e);
            }
        }

        if let Some(model) = cash_fees {
            self.kernel
                .risk_engine
                .borrow_mut()
                .set_cash_fee_model(venue, model);
        }
        SimulatedExchange::register_spread_quote_endpoint(&exchange);
        self.venues.insert(venue, exchange);
        self.exec_clients.push(exec_client);

        log::info!("Adding exchange {venue} to engine");

        Ok(())
    }

    /// Configure an isolated cash venue with point-in-time bond economics.
    ///
    /// # Errors
    /// Returns an error if the route, opening balance or published economics are invalid.
    pub fn add_bond_strategy_replay(
        &mut self,
        config: crate::modules::bond_strategy_route::BondStrategyReplayConfig,
        bond: Bond,
    ) -> anyhow::Result<()> {
        use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
        use nautilus_model::financial::FinancialScope;
        use nautilus_portfolio::bond::BondMark;

        use crate::modules::{
            SimulationModuleHandle,
            dated_bond_settlement::{DynamicBondSettlementModule, native_money},
        };

        let id = bond.id();
        let venue = id.venue;
        let account = AccountId::from(format!("{venue}-001").as_str());
        anyhow::ensure!(
            self.run_id.is_none()
                && !self.venues.contains_key(&venue)
                && self
                    .kernel
                    .cache
                    .borrow()
                    .is_isolated_bond_account(&account)
                && self.kernel.cache.borrow().instrument(&id).is_none()
                && !self.kernel.risk_engine.borrow().has_bond_submit_route(id)
                && !self.kernel.exec_engine.borrow().has_bond_cancel_route(id),
            "bond strategy replay requires a fresh cash venue"
        );
        let evidence = config.evidence(&bond)?;
        let lane = BondCommandLane {
            scope: FinancialScope {
                dataset: config.dataset.clone(),
                environment: "backtest".into(),
                account: account.to_string(),
            },
            trader_id: self.config.trader_id(),
            strategy_id: config.strategy_id,
            client_id: config.client_id,
        };
        let mut module = DynamicBondSettlementModule::new(
            venue,
            account,
            config.dataset,
            config.opening,
            config.terms,
            self.kernel.clock.clone(),
        )?;

        if let Some(sampling) = config.equity_sampling {
            let marks = sampling
                .marks
                .into_iter()
                .map(|quote| BondMark {
                    bond: bond.clone(),
                    quote,
                })
                .collect();
            module = module.with_equity_sampling(marks, sampling.max_age_ns)?;
        }
        let module = Rc::new(module);
        self.add_venue(
            SimulatedVenueConfig::builder()
                .venue(venue)
                .oms_type(OmsType::Netting)
                .account_type(AccountType::Cash)
                .book_type(config.book_type)
                .starting_balances(vec![native_money(config.opening)?])
                .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
                .build()?,
        )?;
        self.register_bond_strategy_route(module, lane, bond, Rc::new(evidence))
    }

    /// # Errors
    /// Returns an error if the configuration is oversized, malformed or incompatible.
    pub fn add_bond_strategy_replay_json(
        &mut self,
        config_json: &str,
        bond: Bond,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            config_json.len() <= 128 * 1024 * 1024,
            "bond replay configuration size limit exceeded"
        );
        self.add_bond_strategy_replay(serde_json::from_str(config_json)?, bond)
    }

    /// Register a single scoped bond strategy route before a fresh run.
    /// Orders without a position ID use the strategy's NETTING ID. Each
    /// bond cycle permits one active reservation at a time.
    /// Automatic matching uses L3 orders or L1 quotes with explicit execution
    /// evidence. L1 routes require an evidence provider that opts into matching.
    ///
    /// # Errors
    /// Returns an error if it encounters a missing venue/module, wrong trader/scope, incompatible
    /// cache or duplicate routes. The caller supplies point-in-time quote/fee evidence.
    pub fn register_bond_strategy_route(
        &mut self,
        module: Rc<crate::modules::dated_bond_settlement::DynamicBondSettlementModule>,
        lane: BondCommandLane,
        bond: Bond,
        evidence: Rc<dyn crate::modules::bond_strategy_route::BondStrategyEvidence>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.run_id.is_none() && lane.trader_id == self.config.trader_id(),
            "register bond route before running the owning trader"
        );
        let id = bond.id();
        anyhow::ensure!(
            evidence.day_schedule().is_none_or(|s| s.instrument() == id),
            "bond DAY schedule belongs to another instrument"
        );
        let exchange = self
            .venues
            .get(&id.venue)
            .ok_or_else(|| anyhow::anyhow!("missing bond venue"))?;
        let handle: Rc<dyn crate::modules::SimulationModule> = module.clone();
        anyhow::ensure!(
            exchange.borrow().contains_module(&handle),
            "bond module is not attached to venue"
        );
        anyhow::ensure!(
            !self.kernel.risk_engine.borrow().has_bond_submit_route(id)
                && !self.kernel.exec_engine.borrow().has_bond_cancel_route(id),
            "duplicate bond strategy route"
        );
        let account = module.attach_native_order_cache(&lane, &bond, self.kernel.cache.clone())?;
        let kind = exchange.borrow().book_type();
        if kind == BookType::L3_MBO
            || (kind == BookType::L1_MBP && evidence.automatic_execution_enabled())
        {
            module.enable_registered_replay(
                &bond,
                kind == BookType::L1_MBP,
                lane.clone(),
                evidence.clone(),
            );
            exchange
                .borrow_mut()
                .register_bond_replay_route(id, module.clone());
        }
        self.add_market_data_client_if_not_exists(id.venue);
        let submit_module = module.clone();
        let submit_lane = lane.clone();
        let submit_evidence = evidence.clone();
        self.kernel
            .risk_engine
            .borrow_mut()
            .register_bond_submit_route(
                id,
                Rc::new(move |risk, cmd| {
                    let now = risk.clock().borrow().timestamp_ns();
                    let input = submit_evidence.submission(cmd, now)?;
                    submit_module.submit_scheduled_order(
                        risk,
                        &submit_lane,
                        cmd,
                        &bond,
                        &input.quote,
                        input.fee_bound,
                        input.source_sha256,
                        submit_evidence.day_schedule(),
                    )?;
                    Ok(())
                }),
            )?;
        let list_module = Rc::clone(&module);
        let list_lane = lane.clone();
        let list_evidence = Rc::clone(&evidence);
        self.kernel
            .risk_engine
            .borrow_mut()
            .register_bond_list_route(
                id,
                Rc::new(move |risk, cmd| {
                    list_module.submit_native_list(risk, &list_lane, list_evidence.as_ref(), cmd)
                }),
            )?;
        let modify_module = Rc::clone(&module);
        let modify_lane = lane.clone();
        let modify_evidence = Rc::clone(&evidence);
        self.kernel
            .risk_engine
            .borrow_mut()
            .register_bond_modifications_route(
                id,
                Rc::new(move |risk, changes| {
                    modify_module.modify_native_orders(
                        risk,
                        &modify_lane,
                        modify_evidence.as_ref(),
                        changes,
                    )
                }),
            )?;
        let strategy = lane.strategy_id;
        let client = lane.client_id;
        let preview_evidence = Rc::clone(&evidence);
        self.kernel
            .exec_engine
            .borrow_mut()
            .register_bond_cancel_lane(
                id,
                lane.clone(),
                Rc::new(move |cmd| {
                    let digest = evidence.cancellation(cmd)?;
                    module.cancel_native_order(&lane, cmd, digest)?;
                    Ok(())
                }),
            )?;
        {
            let mut cache = self.kernel.cache.borrow_mut();
            if preview_evidence.day_schedule().is_some() {
                cache.bind_scheduled_bond_route(id, strategy, client);
            } else {
                cache.bind_calculated_bond_route(id, strategy, client);
            }
        }
        self.kernel
            .portfolio()
            .bind_bond_order_evidence(account, id, strategy, &preview_evidence);
        Ok(())
    }

    /// Register the fixed native definition and exclusive historical L3 route
    /// for a dated futures replay module. This does not register a generic
    /// matching engine or permit standard strategy command dispatch.
    ///
    /// # Errors
    /// Returns an error if it encounters a running engine, incompatible venue/module or contract.
    pub fn register_futures_market_replay(
        &mut self,
        module: Rc<crate::modules::dated_futures_clearing::DatedFuturesClearingModule>,
        contract: FuturesContract,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.run_id.is_none(),
            "register futures replay before running"
        );
        let venue = contract.id.venue;
        let exchange = self
            .venues
            .get(&venue)
            .ok_or_else(|| anyhow::anyhow!("missing futures replay venue"))?;
        exchange
            .borrow_mut()
            .register_futures_replay(contract, module)?;
        self.add_market_data_client_if_not_exists(venue);
        Ok(())
    }

    /// Register an explicit runtime futures command lane for callbacks. The
    /// generic `SubmitOrder` dispatch is intentionally not enabled on this venue.
    /// # Errors
    /// Returns an error if it encounters scheduled fills, incompatible definitions, duplicate
    /// routes or owner mismatch.
    pub fn register_futures_runtime(
        &mut self,
        module: Rc<crate::modules::dated_futures_clearing::DatedFuturesClearingModule>,
        contract: FuturesContract,
        lane: FuturesCommandLane,
    ) -> anyhow::Result<FuturesRuntimeCommands> {
        anyhow::ensure!(
            self.run_id.is_none() && lane.trader_id == self.config.trader_id(),
            "register futures runtime before running the owning trader"
        );
        let venue = contract.id.venue;
        let exchange = self
            .venues
            .get(&venue)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("missing futures venue"))?;
        module.attach_runtime_contract(contract.clone())?;
        exchange
            .borrow_mut()
            .register_futures_replay(contract, module.clone())?;
        self.add_market_data_client_if_not_exists(venue);
        Ok(FuturesRuntimeCommands {
            module,
            exchange: Rc::downgrade(&exchange),
            risk: Rc::downgrade(&self.kernel.risk_engine),
            clock: Rc::downgrade(&self.kernel.clock),
            lane,
        })
    }

    /// Register the explicit runtime futures command lane with native order
    /// cache mirrors. The strategy must initialize its orders in Cache before
    /// submission. Generic order-event dispatch and generic positions remain disabled.
    ///
    /// # Errors
    /// Returns an error if it encounters incompatible runtime registration or persistent/mixed
    /// order cache.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "keeps the existing shared module handle in the public route API"
    )]
    pub fn register_futures_runtime_with_cache(
        &mut self,
        module: Rc<crate::modules::dated_futures_clearing::DatedFuturesClearingModule>,
        contract: FuturesContract,
        lane: FuturesCommandLane,
    ) -> anyhow::Result<FuturesRuntimeCommands> {
        let instrument = contract.id;
        let runtime = self.register_futures_runtime(module.clone(), contract, lane)?;
        module.attach_runtime_cache(self.kernel.cache.clone())?;
        self.kernel
            .portfolio
            .borrow()
            .register_dated_futures_observations(module.account_id(), instrument)?;
        Ok(runtime)
    }

    /// Register standard Strategy submit/cancel routing for a dedicated
    /// dated futures contract. The evidence callback supplies the explicit
    /// variation formula and fee ceiling at the current simulation clock.
    /// Unsupported order types are denied, not sent to generic execution.
    ///
    /// # Errors
    /// Returns an error if the operation encounters invalid registration or incompatible native
    /// risk and execution routes.
    pub fn register_futures_strategy_route(
        &mut self,
        module: Rc<crate::modules::dated_futures_clearing::DatedFuturesClearingModule>,
        contract: FuturesContract,
        lane: FuturesCommandLane,
        evidence: FuturesRouteEvidence,
    ) -> anyhow::Result<()> {
        let instrument = contract.id;
        anyhow::ensure!(
            !self
                .kernel
                .risk_engine
                .borrow()
                .has_futures_submit_route(instrument)
                && !self
                    .kernel
                    .exec_engine
                    .borrow()
                    .has_futures_cancel_route(instrument),
            "duplicate futures strategy route"
        );
        let runtime = self.register_futures_runtime_with_cache(module, contract, lane)?;
        let submit = runtime.clone();
        self.kernel
            .risk_engine
            .borrow_mut()
            .register_futures_submit_route(
                instrument,
                Rc::new(move |risk, cmd| {
                    let at = risk.clock().try_borrow()?.timestamp_ns();
                    let (formula, fee_bound) = evidence(cmd, at)?;
                    submit.submit_from_risk(risk, cmd, formula, fee_bound)
                }),
            )?;
        self.kernel
            .exec_engine
            .borrow_mut()
            .register_futures_cancel_route(
                instrument,
                Rc::new(move |cmd| runtime.cancel_from_execution(cmd)),
            )?;
        Ok(())
    }

    /// Configure an isolated native strategy lane using an explicit fee
    /// policy and L3 market data. The ordinary Strategy submit/cancel routes
    /// remain subject to the dated financial risk and order cache owners.
    /// Orders without a position ID use the strategy's NETTING ID.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid configuration, cache/route ownership or venue
    /// conflicts.
    pub fn add_futures_strategy_replay(
        &mut self,
        config: crate::modules::dated_futures_clearing::FuturesStrategyReplayConfig,
        contract: FuturesContract,
    ) -> anyhow::Result<()> {
        use nautilus_common::messages::execution::futures::FuturesCommandLane;
        use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};

        use crate::modules::SimulationModuleHandle;
        let instrument = contract.id;
        let venue = instrument.venue;
        anyhow::ensure!(
            self.run_id.is_none()
                && !self.venues.contains_key(&venue)
                && !self
                    .kernel
                    .risk_engine
                    .borrow()
                    .has_futures_submit_route(instrument)
                && !self
                    .kernel
                    .exec_engine
                    .borrow()
                    .has_futures_cancel_route(instrument),
            "configure a new isolated futures strategy venue before running"
        );
        let account = AccountId::from(format!("{venue}-001").as_str());
        {
            let cache = self.kernel.cache.borrow();
            anyhow::ensure!(
                cache.is_isolated_futures_account(&account, instrument)
                    && cache.instrument(&instrument).is_none(),
                "futures strategy replay requires a fresh isolated in-memory cache"
            );
        }
        let lane = FuturesCommandLane {
            trader_id: self.config.trader_id(),
            strategy_id: config.strategy_id,
            client_id: config.client_id,
        };
        let (module, balance, policy) = config.build(&contract)?;
        let module = Rc::new(module);
        let venue_config = SimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L3_MBO)
            .starting_balances(vec![balance])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
            .build()?;
        self.add_venue(venue_config)?;
        self.register_futures_strategy_route(
            module,
            contract,
            lane,
            Rc::new(move |command, at| policy.submission(command, at)),
        )
    }

    /// Parse the versioned strategy replay configuration.
    ///
    /// # Errors
    /// Returns an error if it encounters oversized/invalid JSON and incompatible native
    /// contracts.
    pub fn add_futures_strategy_replay_json(
        &mut self,
        config_json: &str,
        contract: FuturesContract,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            config_json.len() <= 128 * 1024 * 1024,
            "futures strategy configuration size limit exceeded"
        );
        self.add_futures_strategy_replay(serde_json::from_str(config_json)?, contract)
    }

    /// Changes the fill model for the specified venue.
    pub fn change_fill_model(&mut self, venue: Venue, fill_model: FillModelHandle) {
        if let Some(exchange) = self.venues.get_mut(&venue) {
            exchange.borrow_mut().set_fill_model(fill_model);
        } else {
            log::warn!(
                "BacktestEngine::change_fill_model called for unknown venue {venue}, ignoring"
            );
        }
    }

    /// Adds an instrument to the backtest engine for the specified venue.
    /// Bonds support status and session close observations. Orders still require
    /// a registered dated settlement route.
    ///
    /// Adding an instrument that is already registered with the same definition is a
    /// no-op. Event timestamps are ignored when comparing definitions.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The instrument's associated venue has not been added via `add_venue`.
    /// - An instrument with the same ID is already registered with a different definition.
    /// - Attempting to add a `CurrencyPair` instrument for a single-currency CASH account.
    pub fn add_instrument(&mut self, instrument: &InstrumentAny) -> anyhow::Result<()> {
        let issue = self.contract_windows.check_definition(instrument)?;
        let instrument_id = instrument.id();
        if let Some(exchange) = self.venues.get(&instrument.id().venue) {
            if exchange.borrow().is_instrument_registered(instrument)? {
                log::debug!("Instrument {instrument_id} is already registered");
                return Ok(());
            }

            if matches!(
                instrument,
                InstrumentAny::CurrencyPair(_) | InstrumentAny::TokenizedAsset(_)
            ) && exchange.borrow().account_type != AccountType::Margin
                && exchange.borrow().base_currency.is_some()
            {
                anyhow::bail!(
                    "Cannot add a multi-currency spot instrument {instrument_id} for a venue with a single-currency CASH account"
                )
            }
            exchange.borrow_mut().add_instrument(instrument.clone())?;
            if let Some(expiration_ns) = instrument.matching_expiration_ns() {
                self.set_instrument_expiration_timer(exchange, instrument_id, expiration_ns)?;
            }
        } else {
            anyhow::bail!(
                "Cannot add an `Instrument` object without first adding its associated venue {}",
                instrument.id().venue
            )
        }

        if let Some(issue) = issue {
            self.contract_windows.insert(instrument_id, issue);
        }
        self.add_market_data_client_if_not_exists(instrument.id().venue);

        self.kernel
            .data_engine
            .borrow_mut()
            .process(instrument as &dyn Any);

        if let Some(instruments) = &mut self.initial_instruments {
            instruments.insert(
                instrument_id,
                InitialInstrument {
                    definition: instrument.clone(),
                    venue_registered: true,
                },
            );
        }

        log::info!(
            "Added instrument {} to exchange {}",
            instrument_id,
            instrument_id.venue
        );
        Ok(())
    }

    #[cfg(feature = "streaming")]
    pub(crate) fn add_starting_instruments<'a>(
        &mut self,
        mut instruments: impl Iterator<Item = &'a InstrumentAny>,
    ) -> anyhow::Result<()> {
        // Preserve the cache-only catalog definitions for the next reset
        let initial = self
            .initial_instruments
            .take()
            .unwrap_or_else(|| self.snapshot_instruments());
        let result = instruments.try_for_each(|instrument| self.add_instrument(instrument));
        self.initial_instruments = Some(initial);
        result
    }

    #[cfg(feature = "streaming")]
    pub(crate) fn rollback_catalog_startup(&mut self) -> anyhow::Result<()> {
        if self.initial_instruments.is_none() {
            return Ok(());
        }

        for (&venue, exchange) in &self.venues {
            let mut exchange = exchange.borrow_mut();
            let mut removed_expirations: AHashSet<_> = exchange
                .instrument_expirations()
                .into_iter()
                .map(|(_, expiry)| expiry)
                .collect();
            self.retain_starting_instruments(&mut exchange);

            for (_, expiry) in exchange.instrument_expirations() {
                removed_expirations.remove(&expiry);
            }

            for expiry in removed_expirations {
                let name = Self::instrument_expiration_timer_name(venue, expiry);
                self.kernel.clock.borrow_mut().cancel_timer(&name);
            }
        }

        self.restore_starting_instruments()
    }

    /// Adds data to the engine for replay during the backtest run.
    ///
    /// Registered MOEX SPBFUT and SPBOPT contracts exclude events from other
    /// issues before replay bounds are computed, even with validation disabled.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - `data` is empty.
    /// - `data` contains DeFi data and this crate is built without its `defi` feature.
    /// - `validate` is `true`, the first element is built-in market data (excluding
    ///   custom and DeFi data), and its instrument has not been added to the cache via
    ///   [`add_instrument`](Self::add_instrument).
    /// - `validate` is `true` and the first element is a [`Data::Bar`] whose
    ///   `aggregation_source` is not [`AggregationSource::External`].
    pub fn add_data(
        &mut self,
        mut data: Vec<Data>,
        client_id: Option<ClientId>,
        validate: bool,
        sort: bool,
    ) -> anyhow::Result<()> {
        if !data.is_empty() && !self.contract_windows.is_empty() {
            self.contract_windows.retain(&mut data)?;

            if data.is_empty() {
                return Ok(());
            }
        }

        if sort {
            data.sort_by_key(HasTsInit::ts_init);
        }

        let stream_name =
            self.register_added_data(data.iter().map(DataRef::from), client_id, validate)?;
        self.data_iterator.add_data(&stream_name, data, true);
        self.replay_metadata.unsorted = !sort;

        Ok(())
    }

    /// Adds a typed data batch to the engine for replay during the backtest run.
    ///
    /// Contiguous selections keep their typed storage through replay. A disjoint
    /// selection of contract events is compacted before registration.
    /// Items are ordered by replay key as the batch is added. `sort` records whether
    /// the engine may run, matching [`add_data`](Self::add_data).
    ///
    /// # Errors
    ///
    /// Returns an error if [`add_data`](Self::add_data) fails.
    pub fn add_data_batch(
        &mut self,
        data: DataBatch,
        client_id: Option<ClientId>,
        validate: bool,
        sort: bool,
    ) -> anyhow::Result<()> {
        let Some(data) = self.contract_windows.filter_batch(data)? else {
            return Ok(());
        };
        let stream_name = self.register_added_data(
            (0..data.len()).filter_map(|index| data.get(index)),
            client_id,
            validate,
        )?;
        self.data_iterator.add_data_batch(&stream_name, data, true);
        self.replay_metadata.unsorted = !sort;

        Ok(())
    }

    fn register_added_data<'a>(
        &mut self,
        items: impl Iterator<Item = DataRef<'a>> + Clone,
        client_id: Option<ClientId>,
        validate: bool,
    ) -> anyhow::Result<String> {
        #[cfg(not(feature = "defi"))]
        let _ = client_id;

        self.validate_added_data(&items, validate)?;

        // Track has_data / has_book_data unconditionally so the depth-vs-data
        // run-time check still fires for callers that pass validate=false
        // (e.g. node.rs run_oneshot loading from a catalog). Time bounds are
        // also tracked here so start/end defaults are correct even when the
        // batch was added with sort=false.
        let mut count = 0;
        let mut batch_min_ts: Option<UnixNanos> = None;
        let mut batch_max_ts: Option<UnixNanos> = None;
        let mut last_instrument = None;

        #[cfg(feature = "defi")]
        if items.clone().any(is_defi) {
            self.add_defi_data_client_if_not_exists(client_id);
        }

        for item in items {
            count += 1;
            let ts = item.ts_init();
            batch_min_ts = Some(batch_min_ts.map_or(ts, |cur| cur.min(ts)));
            batch_max_ts = Some(batch_max_ts.map_or(ts, |cur| cur.max(ts)));

            self.register_data_instrument(item, &mut last_instrument);
        }

        let metadata = &mut self.replay_metadata;
        if let Some(ts) = batch_min_ts
            && metadata.ts_first.is_none_or(|t| ts < t)
        {
            metadata.ts_first = Some(ts);
        }

        if let Some(ts) = batch_max_ts
            && metadata.ts_last.is_none_or(|t| ts > t)
        {
            metadata.ts_last = Some(ts);
        }

        metadata.len += count;
        let stream_name = Self::data_stream_name(metadata.stream_count);
        metadata.stream_count += 1;

        log::info!(
            "Added {count} data element{} to BacktestEngine ({} total)",
            if count == 1 { "" } else { "s" },
            metadata.len,
        );

        Ok(stream_name)
    }

    fn data_stream_name(index: usize) -> String {
        format!("backtest_data_{index}")
    }

    fn validate_added_data<'a>(
        &self,
        items: &(impl Iterator<Item = DataRef<'a>> + Clone),
        validate: bool,
    ) -> anyhow::Result<()> {
        let mut remaining = items.clone();

        let Some(first) = remaining.next() else {
            anyhow::bail!("data was empty");
        };

        #[cfg(not(feature = "defi"))]
        anyhow::ensure!(
            !is_defi(first) && !remaining.any(is_defi),
            "DeFi data requires the nautilus-backtest `defi` feature"
        );

        let mixed = self.mixed_strategy_runtime.as_ref();
        if mixed.is_some()
            || self
                .venues
                .values()
                .any(|venue| venue.borrow().has_futures_replay())
        {
            let risk = self.kernel.risk_engine.borrow();

            for item in items.clone() {
                if self.mixed_checkpoint_at.is_some() || self.mixed_pending_checkpoint.is_some() {
                    MixedFeedRow::check_scope(item, &risk)?;
                }

                if let Some(runtime) = mixed
                    && matches!(item, DataRef::BookDelta(_) | DataRef::BookDeltas(_))
                    && risk.has_mixed_submit_route(item.instrument_id())
                {
                    anyhow::ensure!(
                        runtime
                            .module
                            .catalog_depth()
                            .contains(&item.instrument_id()),
                        "unexpected catalog depth for scheduled instrument"
                    );
                    continue;
                }
                let Some(event) = observation_time(item) else {
                    continue;
                };
                let id = item.instrument_id();
                if (mixed.is_some() && risk.has_mixed_submit_route(id))
                    || self
                        .venues
                        .get(&id.venue)
                        .is_some_and(|venue| venue.borrow().is_futures_replay_instrument(id))
                {
                    validate_scheduled_observation(item, event)?;
                }
            }
        }

        if !validate || is_defi(first) || matches!(first, DataRef::Custom(_)) {
            return Ok(());
        }

        let first_instrument_id = first.instrument_id();
        anyhow::ensure!(
            self.kernel
                .cache
                .borrow()
                .instrument(&first_instrument_id)
                .is_some(),
            "Instrument {first_instrument_id} for the given data not found in the cache. \
             Add the instrument through `add_instrument()` prior to adding related data."
        );

        if let DataRef::Bar(bar) = first {
            anyhow::ensure!(
                bar.bar_type.aggregation_source() == AggregationSource::External,
                "bar_type.aggregation_source must be External, was {:?}",
                bar.bar_type.aggregation_source(),
            );
        }

        Ok(())
    }

    fn register_data_instrument(
        &mut self,
        item: DataRef<'_>,
        last_instrument: &mut Option<(InstrumentId, bool)>,
    ) {
        if is_defi(item) {
            return;
        }

        if matches!(item, DataRef::Custom(_)) {
            // Custom data routes by DataType and is independent of market venue bookkeeping.
            return;
        }

        let instr_id = item.instrument_id();
        if matches!(item, DataRef::Instrument(_)) {
            self.add_market_data_client_if_not_exists(instr_id.venue);
            return;
        }

        if last_instrument.is_none_or(|(id, _)| id != instr_id) {
            self.add_market_data_client_if_not_exists(instr_id.venue);
            *last_instrument = Some((instr_id, false));
        }

        if let Some((_, has_data @ false)) = last_instrument
            && !is_index_reference(item)
        {
            if self.replay_metadata.has_data.insert(instr_id)
                && matches!(item, DataRef::InstrumentStatus(_))
            {
                self.replay_metadata.status_only.insert(instr_id);
            }
            *has_data = true;
        }

        if !self.replay_metadata.status_only.is_empty()
            && !is_index_reference(item)
            && !matches!(item, DataRef::InstrumentStatus(_))
        {
            self.replay_metadata.status_only.remove(&instr_id);
        }

        if item.is_order_book_data() {
            self.replay_metadata.has_book_data.insert(instr_id);
        }
    }

    /// Adds an actor to the backtest engine.
    ///
    /// # Errors
    ///
    /// Returns an error if the actor is already registered or the trader is in an invalid
    /// state for actor registration.
    pub fn add_actor<T>(&mut self, actor: T) -> anyhow::Result<()>
    where
        T: DataActor + DataActorNative + Component + Debug + 'static,
    {
        self.kernel.trader.borrow_mut().add_actor(actor)
    }

    /// Adds the given actors to the backtest engine. Stops at the first error.
    ///
    /// # Errors
    ///
    /// Returns an error if any actor fails to register; preceding actors remain registered.
    pub fn add_actors<T>(&mut self, actors: Vec<T>) -> anyhow::Result<()>
    where
        T: DataActor + DataActorNative + Component + Debug + 'static,
    {
        for actor in actors {
            self.add_actor(actor)?;
        }
        Ok(())
    }

    /// Adds a strategy to the backtest engine.
    ///
    /// # Errors
    ///
    /// Returns an error if the strategy is already registered or the trader is in an invalid
    /// state for strategy registration.
    pub fn add_strategy<T>(&mut self, strategy: T) -> anyhow::Result<()>
    where
        T: Strategy + StrategyNative + DataActorNative + Component + Debug + 'static,
    {
        self.kernel.trader.borrow_mut().add_strategy(strategy)
    }

    /// Adds the given strategies to the backtest engine. Stops at the first error.
    ///
    /// # Errors
    ///
    /// Returns an error if any strategy fails to register; preceding strategies remain registered.
    pub fn add_strategies<T>(&mut self, strategies: Vec<T>) -> anyhow::Result<()>
    where
        T: Strategy + StrategyNative + DataActorNative + Component + Debug + 'static,
    {
        for strategy in strategies {
            self.add_strategy(strategy)?;
        }
        Ok(())
    }

    /// Adds an execution algorithm to the backtest engine.
    ///
    /// # Errors
    ///
    /// Returns an error if the algorithm is already registered or the trader is running.
    pub fn add_exec_algorithm<T>(&mut self, exec_algorithm: T) -> anyhow::Result<()>
    where
        T: ExecutionAlgorithm + ExecutionAlgorithmNative + Component + Debug + 'static,
    {
        self.kernel
            .trader
            .borrow_mut()
            .add_exec_algorithm(exec_algorithm)
    }

    /// Adds the given execution algorithms to the backtest engine. Stops at the first error.
    ///
    /// # Errors
    ///
    /// Returns an error if any execution algorithm fails to register; preceding algorithms remain
    /// registered.
    pub fn add_exec_algorithms<T>(&mut self, exec_algorithms: Vec<T>) -> anyhow::Result<()>
    where
        T: ExecutionAlgorithm + ExecutionAlgorithmNative + Component + Debug + 'static,
    {
        for exec_algorithm in exec_algorithms {
            self.add_exec_algorithm(exec_algorithm)?;
        }
        Ok(())
    }

    /// Run a backtest.
    ///
    /// Processes all data chronologically. When `streaming` is false (default),
    /// finalizes the run via [`end`](Self::end). When `streaming` is true, the
    /// run pauses without finalizing so additional data batches can be loaded.
    /// Timer advancement stops at data exhaustion to avoid producing synthetic
    /// events (e.g. zero-volume bars) past the current batch.
    ///
    /// Each streaming batch must include every data item with its final `ts_init`;
    /// splitting one replay timestamp across calls can finalize timers and venue
    /// modules before later items at that timestamp. [`BacktestNode`](crate::node::BacktestNode)
    /// aligns its chunks to this boundary.
    ///
    /// Streaming workflow:
    /// 1. Add initial data and strategies
    /// 2. Loop: call `run(streaming=true)`, `clear_data()`, `add_data(next_batch)`
    /// 3. After all batches: call `end()` to finalize
    ///
    /// # Errors
    ///
    /// Returns an error if the backtest encounters an unrecoverable state or a trader component
    /// fails to stop. A managed stop failure ends a streaming run and triggers finalization.
    /// Callback dispatch failures abort the run and stop the trader and engines, including when
    /// a failure is already latched before entry. An account rejecting a fill's balance update,
    /// such as a cash balance going negative without borrowing, also aborts the run.
    /// Unsupported liquidation precision and a catalog read timeout abort the run and require a
    /// reset. If a native panic escapes replay or finalization, the engine discards pending
    /// callbacks and propagates the panic. Later calls to `run` or `end` return an error until a
    /// successful reset.
    pub fn run(
        &mut self,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        run_config_id: Option<String>,
        streaming: bool,
    ) -> anyhow::Result<()> {
        self.with_queued_callbacks(|engine, stop_errors| {
            engine.run_batch(start, end, run_config_id, streaming, stop_errors)
        })
    }

    fn with_queued_callbacks(
        &mut self,
        operation: impl FnOnce(&mut Self, &MarketExitStopErrors) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        if self.panicked {
            return Err(CallbackDispatchError::RuntimeUnwound.into());
        }

        let _delivery = QueuedCallbackScope::enter();
        let stop_errors = MarketExitStopErrors::enter();
        match catch_unwind(AssertUnwindSafe(|| operation(self, &stop_errors))) {
            Ok(result) => stop_errors.finish(result),
            Err(panic) => {
                self.panicked = true;
                logging_clock_set_realtime_mode();
                actor::fail_callback_runtime();
                self.discard_run_work();
                resume_unwind(panic);
            }
        }
    }

    fn run_batch(
        &mut self,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        run_config_id: Option<String>,
        streaming: bool,
        stop_errors: &MarketExitStopErrors,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.mixed_recovery_failed,
            "failed mixed runtime recovery requires engine reset"
        );

        if let Some(error) = actor::callback_failure() {
            self.abort_run();
            return Err(error.into());
        }

        if let Some(error) = &self.funding_error {
            anyhow::bail!("{error}");
        }

        if let Some(error) = &self.terminal_error {
            anyhow::bail!("{error}");
        }

        if let Err(e) = self.check_exchange_errors() {
            self.abort_run();
            return Err(e);
        }

        self.check_balance_error()?;

        if let Err(e) = self.run_impl(start, end, run_config_id, streaming) {
            self.discard_mixed_checkpoint();
            let callback_error = actor::callback_failure();

            if is_catalog_read_timeout(&e) {
                self.abort_catalog_read(&e);
            } else if callback_error.is_some()
                || e.is::<CallbackDispatchError>()
                || self.funding_error.is_some()
                || self.terminal_error.is_some()
                || self.kernel.portfolio.borrow().balance_error().is_some()
                || self
                    .venues
                    .values()
                    .any(|exchange| exchange.borrow().has_callback_error())
            {
                self.abort_run();
            } else {
                return Err(self.settle_replay_error(e, stop_errors));
            }
            return Err(match callback_error {
                Some(callback_error) if !e.is::<CallbackDispatchError>() => {
                    let message = format!("Callback dispatch failed: {callback_error}; {e:#}");
                    e.context(message)
                }
                _ => e,
            });
        }

        // Streaming batches retain deferred commands until finalization. A shutdown request
        // or managed stop failure ends replay and drains those commands before returning.
        if !streaming
            || self.force_stop
            || self.kernel.is_shutdown_requested()
            || stop_errors.has_errors()
        {
            self.finish_run()?;
        }

        Ok(())
    }

    fn run_impl(
        &mut self,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        run_config_id: Option<String>,
        streaming: bool,
    ) -> anyhow::Result<()> {
        if self.kernel.is_event_store_replay_configured() {
            anyhow::ensure!(
                self.run_id.is_none(),
                "reset the engine before another event-store replay"
            );
            anyhow::ensure!(
                self.venues.is_empty() && self.replay_metadata.ts_first.is_none(),
                "event-store replay cannot include simulated venues or market data"
            );
            let at = start.unwrap_or_default();
            let clocks = self.collect_all_clocks();
            self.initialize_run_owners(at, run_config_id, &clocks)?;
            return Ok(());
        }

        self.validate_run_data(streaming)?;
        // The capture batch already contributed its unconsumed suffix. Append
        // later timestamp-aligned chunks before their cursors start moving.
        if let Some(package) = &mut self.mixed_pending_checkpoint {
            let quotes = package
                .quotes
                .as_mut()
                .ok_or_else(|| anyhow::anyhow!("missing mixed replay state"))?;
            let first = quotes.feed.len();
            self.data_iterator.visit_static_rows(|data, consumed| {
                if !consumed {
                    anyhow::ensure!(
                        data.ts_init() > package.at,
                        "mixed chunk overlaps checkpoint"
                    );
                    quotes.feed.push(MixedFeedRow::from_row(data)?);
                }
                Ok(())
            })?;
            quotes.feed[first..].sort_by_key(|row| row.data().ts_init());
        }

        let start_ns = self.replay_start(start);
        let end_ns = end.unwrap_or_else(|| self.replay_metadata.ts_last.unwrap_or(start_ns));
        anyhow::ensure!(start_ns <= end_ns, "start was > end");
        // A sampled derivatives venue registers all valuation deadlines at
        // opening. A chunk must never move or truncate that schedule.
        if (streaming && end.is_none()) || (self.run_id.is_some() && end != Some(self.end_ns)) {
            anyhow::ensure!(
                !self.venues.values().any(|exchange| exchange
                    .borrow()
                    .futures_replay_module()
                    .is_some_and(|module| module.has_equity_sampling())),
                "sampled futures chunks require the same explicit run end"
            );
        }

        #[cfg(feature = "streaming")]
        {
            self.replay_mode = if streaming {
                ReplayMode::Streaming
            } else {
                ReplayMode::OneShot
            };
        }

        self.end_ns = end_ns;
        self.last_ns = start_ns;
        self.last_module_ns = None;

        let clocks = self.collect_all_clocks();
        Self::set_all_clocks_time(&clocks, start_ns);

        if self.run_id.is_none() {
            {
                let portfolio = self.kernel.portfolio.borrow().clone_shallow();

                for exchange in self.venues.values() {
                    exchange
                        .borrow()
                        .prepare_module_portfolios(&portfolio, start_ns, end_ns, streaming)?;
                }
            }
            self.initialize_run(start_ns, run_config_id, &clocks)?;

            {
                let portfolio = self.kernel.portfolio.borrow().clone_shallow();

                for exchange in self.venues.values() {
                    exchange
                        .borrow()
                        .open_module_portfolios(&portfolio, start_ns)?;
                }
            }
            self.start_trader()?;
        }

        self.refresh_dynamic_module_timers(start_ns, true)?;
        self.log_run();
        self.replay_data(start_ns, end_ns, streaming)?;
        self.finish_replay(end_ns, streaming)?;
        if streaming {
            Self::drain_callbacks()?;
        }

        Ok(())
    }

    // A catalog can contain trades before the first depth update. Confirm a
    // matching book source without exposing its prices or advancing the clock.
    #[cfg(feature = "streaming")]
    pub(crate) fn check_streaming_books(
        &mut self,
        mut available: impl FnMut(InstrumentId) -> anyhow::Result<bool>,
    ) -> anyhow::Result<()> {
        let metadata = &mut self.replay_metadata;

        for id in &metadata.has_data {
            if metadata.has_book_data.contains(id) || self.has_book_processed.contains(id) {
                continue;
            }

            let Some(exchange) = self.venues.get(&id.venue) else {
                continue;
            };
            let exchange = exchange.borrow();
            if exchange.book_type() != BookType::L1_MBP
                && !exchange.is_observation_bond(id)
                && available(*id)?
            {
                metadata.queued_books.insert(*id);
            }
        }
        Ok(())
    }

    fn validate_run_data(&mut self, streaming: bool) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.replay_metadata.unsorted,
            "Data has been added but not sorted, call `engine.sort_data()` or use \
             `engine.add_data(..., sort=true)` before running"
        );

        // A failed startup can be retried with a different catalog selection.
        if self.run_id.is_none() {
            self.pending_depth.clear();
        }

        for exchange in self.venues.values() {
            let exchange = exchange.borrow();
            let book_type_has_depth = exchange.book_type() as u8 > BookType::L1_MBP as u8;
            if !book_type_has_depth {
                continue;
            }

            for instrument_id in exchange.instrument_ids() {
                if exchange.is_observation_bond(instrument_id) {
                    continue;
                }
                let has_data = self.replay_metadata.has_data.contains(instrument_id);
                let missing_book_data = !self.replay_metadata.has_book_data.contains(instrument_id)
                    && !self.has_book_processed.contains(instrument_id);

                if has_data && missing_book_data {
                    if streaming && self.replay_metadata.queued_books.contains(instrument_id) {
                        self.pending_depth
                            .insert(*instrument_id, PendingDepth::Queued);
                        continue;
                    }

                    if streaming && self.replay_metadata.status_only.contains(instrument_id) {
                        self.pending_depth
                            .entry(*instrument_id)
                            .or_insert(PendingDepth::Unconfirmed);
                        continue;
                    }
                    anyhow::bail!(
                        "No order book data found for instrument '{instrument_id}' when `book_type` \
                         is '{:?}'. Set the venue `book_type` to 'L1_MBP' (for top-of-book data \
                         like quotes, trades, and bars) or provide order book data for this \
                         instrument.",
                        exchange.book_type()
                    );
                }
            }
        }

        Ok(())
    }

    fn initialize_run(
        &mut self,
        start_ns: UnixNanos,
        run_config_id: Option<String>,
        clocks: &ClockSnapshot,
    ) -> anyhow::Result<()> {
        self.set_instrument_expiration_timers()?;
        self.set_scheduled_module_timers(start_ns)?;
        self.initialize_run_owners(start_ns, run_config_id, clocks)?;
        self.schedule_gtd_expirations(start_ns)
    }

    fn initialize_run_owners(
        &mut self,
        start_ns: UnixNanos,
        run_config_id: Option<String>,
        clocks: &ClockSnapshot,
    ) -> anyhow::Result<()> {
        if self.initial_instruments.is_none() {
            self.initial_instruments = Some(self.snapshot_instruments());
        }

        self.run_config_id = run_config_id;
        self.run_started = Some(UnixNanos::from(nanos_since_unix_epoch()));
        self.backtest_start = Some(start_ns);

        for exchange in self.venues.values() {
            let mut ex = exchange.borrow_mut();
            ex.initialize_account();
            ex.load_open_orders();
        }

        // Re-set clocks after account init
        Self::set_all_clocks_time(clocks, start_ns);

        // Reset force stop flag
        self.force_stop = false;
        self.kernel.reset_shutdown_flag();

        // Initialize sync command senders (once per thread)
        Self::init_command_senders();

        // Set logging to static clock mode for deterministic timestamps
        logging_clock_set_static_mode();
        logging_clock_set_static_time(start_ns.as_u64());

        // Start kernel, then stop before trader startup for event-store replay
        if let Err(e) = self.kernel.try_start() {
            logging_clock_set_realtime_mode();
            return Err(if self.kernel.is_event_store_replay_configured() {
                e.context("event-store replay did not start")
            } else {
                e
            });
        }
        // Only a successfully started kernel can accept subsequent streaming chunks.
        self.event_store_run_id = self
            .kernel
            .event_store()
            .and_then(|store| store.run_id())
            .map(str::to_owned);
        self.run_id = Some(UUID4::new());
        Ok(())
    }

    fn snapshot_instruments(&self) -> AHashMap<InstrumentId, InitialInstrument> {
        let cache = self.kernel.cache.borrow();
        cache
            .instrument_ids(None)
            .into_iter()
            .filter_map(|id| {
                let definition = cache.instrument(id)?.clone();
                let venue_registered = self.venues.get(&id.venue).is_some_and(|exchange| {
                    let exchange = exchange.borrow();
                    exchange.get_matching_engine(id).is_some() || exchange.is_observation_bond(id)
                });
                Some((
                    *id,
                    InitialInstrument {
                        definition,
                        venue_registered,
                    },
                ))
            })
            .collect()
    }

    fn start_trader(&mut self) -> anyhow::Result<()> {
        if self.kernel.is_event_store_replay_configured() {
            anyhow::bail!("event-store replay did not start");
        }

        if let Err(e) = self.kernel.start_trader() {
            // Callback failures use run's outer abort path
            if actor::callback_failure().is_none() && !e.is::<CallbackDispatchError>() {
                self.abort_run();
            }

            return Err(e);
        }

        self.drain_startup_data_commands()?;
        self.log_pre_run();
        Ok(())
    }

    fn replay_data(
        &mut self,
        start_ns: UnixNanos,
        end_ns: UnixNanos,
        streaming: bool,
    ) -> anyhow::Result<()> {
        // Skip data before start_ns
        while self
            .data_iterator
            .peek()
            .is_some_and(|data| data.ts_init() < start_ns)
        {
            self.data_iterator.advance();
        }

        // Initialize last_ns before first data point
        if let Some(d) = self.data_iterator.peek() {
            let ts = d.ts_init();
            self.last_ns = ts.saturating_sub(DurationNanos::new(1));
        } else {
            self.last_ns = start_ns;
        }

        let mut ran_pre_data_timers = false;

        while let Some(ts_init) = self.next_replay_timestamp(streaming)? {
            if ts_init > end_ns {
                break;
            }

            if ts_init > self.last_ns {
                self.advance_time_impl(ts_init)?;
                ran_pre_data_timers = self.run_pre_data_bar_timers(ts_init)?;
            }

            // A timer fired during clock advance may have requested shutdown,
            // skip delivering this data point in that case
            if self.kernel.is_shutdown_requested() {
                self.force_stop = true;
                break;
            }

            if !self.replay_data_row(ts_init, ran_pre_data_timers)? {
                continue;
            }

            self.iteration += 1;

            if let Some(observer) = &mut self.replay_observer {
                observer();
            }
        }

        Ok(())
    }

    fn next_replay_timestamp(&mut self, streaming: bool) -> anyhow::Result<Option<UnixNanos>> {
        loop {
            if self.kernel.is_shutdown_requested() {
                log::info!("Shutdown requested via ShutdownSystem, ending backtest");
                self.force_stop = true;
            }

            if self.force_stop {
                log::info!("Force stop triggered, ending backtest");
                return Ok(None);
            }

            let Some(data) = self.data_iterator.peek() else {
                if streaming {
                    // In streaming mode, don't advance timers past the
                    // current batch. The next batch will provide more data
                    // and timers will fire naturally as time advances.
                    return Ok(None);
                }

                let done = self.process_next_timer()?;
                if self.data_iterator.peek().is_none() && done {
                    return Ok(None);
                }
                continue;
            };

            return Ok(Some(data.ts_init()));
        }
    }

    fn replay_data_row(
        &mut self,
        ts_init: UnixNanos,
        ran_pre_data_timers: bool,
    ) -> anyhow::Result<bool> {
        let settlement_scope = {
            let Some(mut data) = self.data_iterator.peek() else {
                return Ok(false);
            };

            // Data can be preloaded before the instrument is registered.
            self.contract_windows.validate(data)?;
            let settlement_scope = Self::settlement_scope(data);

            if matches!(data, DataRef::Instrument(_)) {
                self.update_replay_instrument(ts_init)?;

                // Timer updates borrow the engine, so reborrow the current row afterward
                data = self.data_iterator.peek().expect("replay row exists");
            }

            // The module owns executable depth. The unchanged feed also reaches
            // the standard data engine and native strategy subscriptions.
            if let Some(runtime) = &self.mixed_strategy_runtime
                && (observation_time(data).is_some()
                    || matches!(data, DataRef::BookDelta(_) | DataRef::BookDeltas(_)))
                && self
                    .kernel
                    .risk_engine
                    .borrow()
                    .has_mixed_submit_route(data.instrument_id())
            {
                match data {
                    DataRef::InstrumentStatus(status) => {
                        runtime.module.observe_status(status)?;
                    }
                    DataRef::BookDelta(delta) => runtime.module.apply_catalog_depth(
                        delta.instrument_id,
                        std::slice::from_ref(delta),
                        ts_init,
                    )?,
                    DataRef::BookDeltas(batch) => runtime.module.apply_catalog_depth(
                        batch.instrument_id,
                        &batch.deltas,
                        ts_init,
                    )?,
                    _ => {
                        if let Some(event) = observation_time(data) {
                            validate_scheduled_observation(data, event)?;
                        }
                    }
                }
            } else {
                Self::route_data_to_exchange(
                    &self.venues,
                    &mut self.has_book_processed,
                    &self.kernel.clock,
                    data,
                )?;
            }
            self.kernel.data_engine.borrow_mut().process_data_ref(data);
            settlement_scope
        };

        self.data_iterator.advance();

        // Deliver the row's callbacks before queued commands and venue settlement
        Self::drain_callbacks()?;

        // Drain deferred commands, then process exchange queues
        self.drain_command_queues()?;
        self.settle_venues(ts_init, settlement_scope)?;

        let prev_last_ns = self.last_ns;

        // If timestamp changed (or exhausted), flush timers then run modules
        if self
            .data_iterator
            .peek()
            .is_none_or(|next| next.ts_init() > prev_last_ns)
        {
            let timer_scope = if ran_pre_data_timers {
                SettlementScope::All
            } else {
                SettlementScope::Data(None)
            };

            self.flush_accumulator_events(prev_last_ns, timer_scope)?;
            let settlement_scope = match timer_scope {
                SettlementScope::All => timer_scope,
                SettlementScope::Data(_) => settlement_scope,
            };

            self.finalize_timestamp(prev_last_ns, settlement_scope)?;
        }

        Ok(true)
    }

    fn update_replay_instrument(&mut self, ts_init: UnixNanos) -> anyhow::Result<()> {
        let Some(DataRef::Instrument(instrument)) = self.data_iterator.peek() else {
            return Ok(());
        };

        let Some(exchange) = self.venues.get(&instrument.id().venue) else {
            return Ok(());
        };

        let instrument_id = instrument.id();
        let mut exchange_ref = exchange.borrow_mut();
        let previous_expiration = exchange_ref
            .get_matching_engine(&instrument_id)
            .and_then(|engine| engine.instrument.matching_expiration_ns());
        exchange_ref.set_clock_time(ts_init);
        exchange_ref.update_instrument(instrument)?;

        if let Some(previous) = previous_expiration
            && Some(previous) != instrument.matching_expiration_ns()
            && !exchange_ref
                .instrument_expirations()
                .iter()
                .any(|(_, ns)| *ns == previous)
        {
            let name = Self::instrument_expiration_timer_name(instrument_id.venue, previous);
            self.kernel.clock.borrow_mut().cancel_timer(&name);
            self.accumulator.cancel_timer(&name);
        }

        if let Some(expiration_ns) = instrument.matching_expiration_ns()
            && expiration_ns >= ts_init
            && let Some(engine) = exchange_ref.get_matching_engine(&instrument_id)
            && !engine.is_expiration_processed()
        {
            self.set_instrument_expiration_timer(exchange, instrument_id, expiration_ns)?;
        }

        Ok(())
    }

    fn finish_replay(&mut self, end_ns: UnixNanos, streaming: bool) -> anyhow::Result<()> {
        if !streaming || self.force_stop || self.kernel.is_shutdown_requested() {
            let ts_now = self.kernel.clock.borrow().timestamp_ns();
            self.finalize_timestamp(ts_now, SettlementScope::All)?;
        }

        // Cap at last_ns when streaming or after shutdown to avoid firing
        // timers past the current batch or the graceful stop
        let flush_ts = if streaming || self.force_stop || self.kernel.is_shutdown_requested() {
            self.last_ns
        } else {
            end_ns
        };

        self.flush_accumulator_events(flush_ts, SettlementScope::Data(None))?;

        Ok(())
    }

    fn settlement_scope(data: DataRef<'_>) -> SettlementScope {
        if is_index_reference(data) {
            return SettlementScope::Data(None);
        }

        match data {
            DataRef::BookDelta(_)
            | DataRef::BookDeltas(_)
            | DataRef::BookDepth(_)
            | DataRef::Quote(_)
            | DataRef::Trade(_)
            | DataRef::Bar(_)
            | DataRef::MarkPrice(_) => SettlementScope::Data(Some(data.instrument_id())),
            DataRef::IndexPrice(_) => SettlementScope::Data(None),
            DataRef::FundingRate(_) => SettlementScope::Data(Some(data.instrument_id())),
            DataRef::OptionGreeks(_) => SettlementScope::Data(None),
            DataRef::InstrumentStatus(_) | DataRef::InstrumentClose(_) => {
                SettlementScope::Data(Some(data.instrument_id()))
            }
            DataRef::Instrument(_) | DataRef::Custom(_) => SettlementScope::Data(None),
            #[cfg(feature = "defi")]
            DataRef::Defi(_) => SettlementScope::Data(None),
            #[cfg(not(feature = "defi"))]
            #[allow(
                unreachable_patterns,
                reason = "DeFi variants can exist without this crate's defi feature"
            )]
            _ => SettlementScope::Data(None),
        }
    }

    fn abort_run(&mut self) {
        self.force_stop = true;
        self.accumulator.clear();
        let failed_before_stop = actor::callback_failure().is_some();
        self.abort_trader();

        if !failed_before_stop && let Some(failure) = actor::callback_failure() {
            log::error!("Callback dispatch failed while aborting backtest: {failure}");
        }

        self.kernel.data_engine.borrow_mut().stop();
        self.kernel.risk_engine.borrow_mut().stop();
        self.kernel.exec_engine.borrow_mut().stop();
        self.discard_run_work();

        if matches!(self.terminal_error, Some(TerminalRunError::Liquidation(_)))
            && let Err(e) = self.kernel.close_streaming_writer()
        {
            log::error!("Failed to seal streaming output after liquidation error: {e}");
        }

        self.run_finished = Some(UnixNanos::from(nanos_since_unix_epoch()));
        self.backtest_end = Some(self.kernel.clock.borrow().timestamp_ns());
        logging_clock_set_realtime_mode();
    }

    fn abort_trader(&mut self) {
        let shutdown = self.kernel.begin_trader_shutdown();
        if let Err(e) = self.kernel.finish_trader_shutdown(shutdown, false) {
            log::error!("Failed to stop trader while aborting backtest: {e:#}");
        }
    }

    fn abort_catalog_read(&mut self, error: &anyhow::Error) {
        self.terminal_error = Some(TerminalRunError::CatalogRead(error.to_string()));

        for strategy_id in self.running_strategy_ids() {
            if let Err(e) = stop_component(&strategy_id.inner()) {
                log::error!("Failed to stop strategy {strategy_id} after catalog timeout: {e}");
            }
        }

        self.abort_run();
    }

    #[cfg_attr(
        not(feature = "streaming"),
        expect(
            clippy::needless_pass_by_ref_mut,
            reason = "Discard also resets replay mode when streaming is enabled"
        )
    )]
    fn discard_run_work(&mut self) {
        #[cfg(feature = "streaming")]
        self.cancel_catalog_reads();
        clear_command_queues();

        // Order events buffered by the aborted run must not reach a later settlement
        for client in &self.exec_clients {
            client.discard_queued_events();
        }

        if let Err(e) = actor::clear_callbacks() {
            log::error!("Failed to clear callback dispatch while discarding backtest work: {e}");
        }
    }

    /// Manually ends the backtest.
    ///
    /// # Errors
    ///
    /// Returns an error if a trader component fails to stop, callback dispatch or ownership
    /// cleanup fails, an account rejects a fill's balance update, collecting component state
    /// fails, the cache backing reports a DeFi currency integrity error, a simulation module
    /// cannot produce its diagnostics, or a value used in liquidation or portfolio analysis
    /// exceeds the supported float precision. Callback errors and balance rejections trigger
    /// abort cleanup. Unsupported liquidation precision and a catalog read timeout also
    /// require a reset.
    pub fn end(&mut self) -> anyhow::Result<()> {
        self.with_queued_callbacks(|engine, _| engine.finish_run())
    }

    fn finish_run(&mut self) -> anyhow::Result<()> {
        if self.kernel.is_event_store_replay() {
            logging_clock_set_realtime_mode();
            self.kernel.seal_event_store()?;
            self.run_finished = Some(UnixNanos::from(nanos_since_unix_epoch()));
            self.backtest_end = Some(self.kernel.clock.borrow().timestamp_ns());
            return Ok(());
        }

        if let Some(error) = &self.terminal_error {
            anyhow::bail!("{error}");
        }

        // Capture the replay stop before shutdown callbacks can request one.
        let interrupted = self.kernel.is_shutdown_requested();
        self.end_impl().map_err(|e| {
            if is_catalog_read_timeout(&e) {
                self.abort_catalog_read(&e);
                e
            } else if e.is::<CallbackDispatchError>()
                || self.funding_error.is_some()
                || self.terminal_error.is_some()
                || self.kernel.portfolio.borrow().balance_error().is_some()
                || self
                    .venues
                    .values()
                    .any(|exchange| exchange.borrow().has_callback_error())
            {
                self.abort_run();
                e
            } else {
                self.settle_error_callbacks(e)
            }
        })?;

        self.kernel.seal_event_store()?;

        for (id, depth) in &self.pending_depth {
            // A strategy can stop before the first confirmed book. Never
            // consume a future update to satisfy this validation.
            anyhow::ensure!(
                self.has_book_processed.contains(id)
                    || (interrupted && matches!(depth, PendingDepth::Queued)),
                "No order book data found for instrument '{id}' after streaming instrument status or market data"
            );
        }

        if let Some(package) = self.mixed_pending_checkpoint.take() {
            if let Some(quotes) = &package.quotes {
                quotes.validate(
                    package.at,
                    &self.kernel.risk_engine.borrow(),
                    &self.kernel.cache.borrow(),
                )?;
            }
            self.mixed_captured_checkpoint = Some(package.encode()?);
        }
        Ok(())
    }

    fn settle_error_callbacks(&mut self, error: anyhow::Error) -> anyhow::Error {
        if let Err(dispatch_error) = Self::drain_callbacks() {
            self.abort_run();
            let message = format!("Callback dispatch failed: {dispatch_error}; {error:#}");
            return error.context(message);
        }

        error
    }

    fn settle_replay_error(
        &mut self,
        error: anyhow::Error,
        stop_errors: &MarketExitStopErrors,
    ) -> anyhow::Error {
        let error = self.settle_error_callbacks(error);
        if self.run_finished.is_some() || !stop_errors.has_errors() {
            return error;
        }

        self.force_stop = true;

        if let Err(finalization_error) = self.finish_run() {
            let message =
                format!("{error:#}\nBacktest finalization failed: {finalization_error:#}");
            return error.context(message);
        }

        error
    }

    fn end_impl(&mut self) -> anyhow::Result<()> {
        if let Some(error) = actor::callback_failure() {
            return Err(error.into());
        }

        if let Some(error) = &self.funding_error {
            anyhow::bail!("{error}");
        }
        self.check_balance_error()?;

        self.flush_end_timers()?;

        // Settle commands already due at the final data timestamp while strategies
        // are still running, so callbacks and on_stop observe the final state.
        let mut ts_now = self.kernel.clock.borrow().timestamp_ns();
        self.settle_venues(ts_now, SettlementScope::All)?;

        // A shutdown request can interrupt finalize_timestamp before it settles funding
        if self.kernel.is_shutdown_requested() && self.settle_funding_rates(self.last_ns)? {
            self.settle_venues(ts_now, SettlementScope::All)?;
        }

        let shutdown = self.kernel.begin_trader_shutdown();
        let exit_result = self.settle_strategy_exits(&mut ts_now);
        let stop_result = self
            .kernel
            .finish_trader_shutdown(shutdown, exit_result.is_ok());

        if let Err(e) = stop_result {
            MarketExitStopErrors::record(format_args!("{e}"));
        }

        exit_result?;

        // Settle residual on_stop commands before stopping engines. Venue modules are
        // not re-run; process_modules is once per timestamp.

        // Drain first so latency-deferred commands reach venue inflight queues
        self.drain_command_queues()?;

        // Advance the clock to the latest inflight arrival; otherwise commands deferred
        // by a LatencyModel sit past ts_now and never settle.
        if let Some(max_inflight_ts) = self.max_inflight_command_ts()
            && max_inflight_ts > ts_now
        {
            ts_now = max_inflight_ts;
            let clocks = self.collect_all_clocks();
            Self::set_all_clocks_time(&clocks, ts_now);
        }

        self.settle_venues(ts_now, SettlementScope::All)?;
        self.settle_expired_option_variations(ts_now)?;

        let save_result = self.kernel.save_trader_state();
        let callback_result = self.drain_command_queues();
        let diagnostics_result = self
            .venues
            .values()
            .try_for_each(|exchange| exchange.borrow().log_diagnostics());
        let callback_result = callback_result.and_then(|()| self.drain_command_queues());

        // Leave output sealing to reset after a catalog timeout
        if callback_result.as_ref().is_err_and(is_catalog_read_timeout) {
            return callback_result;
        }

        self.kernel.portfolio.borrow_mut().finalize_equity_curve();

        // Stop engines
        #[cfg(feature = "streaming")]
        self.cancel_catalog_reads();
        self.kernel.data_engine.borrow_mut().stop();
        self.kernel.risk_engine.borrow_mut().stop();
        self.kernel.exec_engine.borrow_mut().stop();

        let streaming_result = self.kernel.close_streaming_writer();

        self.run_finished = Some(UnixNanos::from(nanos_since_unix_epoch()));
        self.backtest_end = Some(self.kernel.clock.borrow().timestamp_ns());

        // Switch logging back to realtime mode
        logging_clock_set_realtime_mode();

        let analysis_result = self.log_post_run();
        callback_result?;
        actor::clear_callbacks()?;
        save_result?;
        diagnostics_result?;
        streaming_result?;
        analysis_result
    }

    fn flush_end_timers(&mut self) -> anyhow::Result<()> {
        // Flush remaining timer events to the backtest end boundary so that
        // tail alerts/expiries scheduled after the last data point still fire.
        // Must run before stopping engines since DataEngine::stop() cancels
        // bar aggregator timers. When a shutdown was requested, cap the flush
        // at the last processed timestamp so timers scheduled past the stop
        // point do not fire extra callbacks after the graceful stop request.
        if self.end_ns.as_u64() > 0 {
            let flush_ts = if self.force_stop || self.kernel.is_shutdown_requested() {
                self.last_ns
            } else {
                self.end_ns
            };

            if let Err(e) = self.flush_accumulator_events(flush_ts, SettlementScope::Data(None)) {
                if self.funding_error.is_some()
                    || self
                        .venues
                        .values()
                        .any(|exchange| exchange.borrow().has_callback_error())
                {
                    self.abort_run();
                }

                return Err(e);
            }
        }

        Ok(())
    }

    fn settle_strategy_exits(&self, now: &mut UnixNanos) -> anyhow::Result<()> {
        let pending = self.running_strategy_ids();
        if pending.is_empty() {
            return Ok(());
        }

        self.settle_venues(*now, SettlementScope::All)?;
        let deadline = now.saturating_add(DurationNanos::try_from(self.kernel.delay_post_stop())?);
        let clocks = self.collect_all_clocks();
        // Only component timers drive cleanup after replay ends
        let components: Vec<_> = self
            .kernel
            .trader
            .borrow()
            .get_component_clocks_with_ids()
            .collect();
        let mut timers = Vec::new();

        let exits_pending = || {
            pending
                .iter()
                .any(|id| matches!(component_state(&id.inner()), Ok(ComponentState::Running)))
        };

        while exits_pending() {
            if self.force_stop || self.kernel.is_shutdown_requested() {
                for (owner, clock) in &components {
                    self.cancel_replay_timers(*owner, &mut *clock.borrow_mut())?;
                }
            }

            let next = Self::next_timer_time(clocks.components.iter())
                .into_iter()
                .chain(self.next_inflight_command_ts())
                .min();

            let Some(next) = next.filter(|time| *time <= deadline) else {
                *now = deadline;
                Self::set_all_clocks_time(&clocks, deadline);
                logging_clock_set_static_time(deadline.as_u64());
                break;
            };

            *now = next.max(*now);
            for (owner, clock) in &components {
                let handlers = Self::advance_clock_handlers(clock, *now);
                timers.extend(handlers.into_iter().map(|handler| (*owner, handler)));
            }

            timers.sort_by(|a, b| compare_time_handlers(&a.1, &b.1));

            Self::set_all_clocks_time(&clocks, *now);
            logging_clock_set_static_time(now.as_u64());
            self.settle_venues(*now, SettlementScope::All)?;

            self.dispatch_exit_timers(timers.drain(..).take_while(|_| exits_pending()))?;
            self.settle_venues(*now, SettlementScope::All)?;
        }

        Ok(())
    }

    fn dispatch_exit_timers(
        &self,
        timers: impl Iterator<Item = (ComponentId, TimeEventHandler)>,
    ) -> anyhow::Result<()> {
        for (owner, handler) in timers {
            if self.kernel.is_shutdown_requested()
                && self
                    .kernel
                    .trader
                    .borrow()
                    .is_replay_timer(owner, handler.event.name)?
            {
                continue;
            }

            handler.run();
            self.drain_command_queues()?;
        }

        Ok(())
    }

    fn cancel_replay_timers(
        &self,
        owner: ComponentId,
        clock: &mut dyn Clock,
    ) -> anyhow::Result<()> {
        let mut cancel = Vec::new();

        for name in clock.timer_names() {
            if self
                .kernel
                .trader
                .borrow()
                .is_replay_timer(owner, name.into())?
            {
                cancel.push(name.to_owned());
            }
        }

        for name in cancel {
            clock.cancel_timer(&name);
        }

        Ok(())
    }

    fn running_strategy_ids(&self) -> Vec<StrategyId> {
        self.kernel
            .trader
            .borrow()
            .strategy_ids()
            .into_iter()
            .filter(|strategy_id| match component_state(&strategy_id.inner()) {
                Ok(state) => matches!(state, ComponentState::Running),
                Err(e) => {
                    log::warn!("Cannot resolve stop state for strategy {strategy_id}: {e}");
                    false
                }
            })
            .collect()
    }

    /// Resets the backtest engine.
    ///
    /// Restores framework-owned runtime state for a new run. Loaded replay data and
    /// instrument registrations persist. The trader must already be initialized.
    ///
    /// # Errors
    ///
    /// Returns an error if ending the run, stopping a strategy, restoring instruments, resetting
    /// a venue or trader, closing or reopening the streaming writer, or clearing callback
    /// ownership fails.
    ///
    /// Release any outstanding clock or order factory borrow and retry. If framework component
    /// state cannot be cleared, component reset hooks are skipped. A failing hook leaves its
    /// component in `Resetting`. If sealing streaming output fails during reset after a catalog
    /// timeout, create a new engine to replay.
    pub fn reset(&mut self) -> anyhow::Result<()> {
        log::debug!("Resetting");

        if let Some(TerminalRunError::CatalogOutputSeal(error)) = &self.terminal_error {
            anyhow::bail!("{error}");
        }

        drop(
            self.kernel
                .clock
                .try_borrow_mut()
                .map_err(|e| anyhow::anyhow!("Cannot reset kernel clock: {e}"))?,
        );
        self.kernel.trader.borrow().check_backtest_reset()?;

        if self.catalog_read_timed_out()
            && let Err(e) = self.kernel.close_streaming_writer()
        {
            let message = format!("{e}. Create a new backtest engine to replay");
            self.terminal_error = Some(TerminalRunError::CatalogOutputSeal(message.clone()));
            anyhow::bail!(message);
        }

        let mut result = self.stop_for_reset();
        result = result.and(self.kernel.seal_event_store());
        #[cfg(feature = "streaming")]
        self.cancel_catalog_reads();

        // Stop and reset engines
        self.kernel.data_engine.borrow_mut().stop();
        self.kernel.data_engine.borrow_mut().reset();

        self.kernel.exec_engine.borrow_mut().stop();

        // Reset exchanges before the exec engine wipes the cache so
        // exchange.reset() can see the prior run's account.
        for exchange in self.venues.values() {
            let mut exchange = exchange.borrow_mut();
            result = result.and(exchange.reset());
            self.retain_starting_instruments(&mut exchange);
        }
        self.kernel.exec_engine.borrow_mut().reset();
        result = result.and(self.restore_starting_instruments());

        self.kernel.risk_engine.borrow_mut().stop();
        self.kernel.risk_engine.borrow_mut().reset();

        self.kernel.order_emulator.reset();

        self.kernel.clock.borrow_mut().reset();
        self.kernel.reset_run_state();

        let trader_reset = self.kernel.trader.borrow_mut().reset_backtest();
        if let Err(e) = &trader_reset {
            log::error!("Error resetting trader: {e:?}");
        }

        result = result.and(trader_reset);
        self.kernel.portfolio.borrow_mut().reset();

        // Clear run state
        self.mixed_recovery_failed = false;
        self.mixed_checkpoint_at = None;
        self.mixed_captured_checkpoint = None;
        self.mixed_pending_checkpoint = None;
        self.run_config_id = None;
        self.run_id = None;
        self.event_store_run_id = None;
        self.run_started = None;
        self.run_finished = None;
        self.backtest_start = None;
        self.backtest_end = None;
        self.precision_skip_warned.set(false);
        self.funding_error = None;
        self.iteration = 0;
        self.force_stop = false;
        self.last_ns = UnixNanos::default();
        self.last_module_ns = None;
        self.dynamic_module_timers.clear();
        self.last_liquidation_ns = None;
        self.end_ns = UnixNanos::default();
        self.has_book_processed.clear();
        self.pending_depth.clear();

        self.accumulator.clear();

        // Reset all iterator cursors to beginning (data persists)
        self.data_iterator.reset_all_cursors();

        result = result.and(self.kernel.reopen_streaming_writer());
        clear_command_queues();
        result = result.and(actor::clear_callbacks().map_err(Into::into));

        log::info!("Reset");

        if result.is_ok() {
            self.terminal_error = None;
            self.panicked = false;
        }

        result
    }

    fn stop_for_reset(&mut self) -> anyhow::Result<()> {
        if self.panicked {
            let result = self.stop_panicked_trader();

            for clock in self.collect_all_clocks().iter() {
                clock.borrow_mut().cancel_timers();
            }

            return result;
        }

        let mut result = Ok(());
        if self.kernel.trader.borrow().is_running() {
            result = self.end();
            if result.is_err() {
                self.abort_trader();
            }
        }

        let shutdown = self.kernel.begin_trader_shutdown();
        result.and(self.kernel.finish_trader_shutdown(shutdown, false))
    }

    fn retain_starting_instruments(&self, exchange: &mut SimulatedExchange) {
        if let Some(instruments) = &self.initial_instruments {
            exchange.retain_instruments(|id| {
                instruments
                    .get(id)
                    .is_some_and(|instrument| instrument.venue_registered)
            });
        }
    }

    fn restore_starting_instruments(&mut self) -> anyhow::Result<()> {
        let Some(instruments) = &self.initial_instruments else {
            return Ok(());
        };

        let mut cache = self.kernel.cache.borrow_mut();
        let replay_only: Vec<_> = cache
            .instrument_ids(None)
            .into_iter()
            .filter(|id| !instruments.contains_key(*id))
            .copied()
            .collect();

        for id in replay_only {
            cache.purge_instrument(id);
        }

        let mut result = Ok(());

        for (id, initial) in instruments {
            let instrument = &initial.definition;

            if cache.instrument(id).is_some_and(|current| {
                Instrument::ts_init(current) == Instrument::ts_init(instrument)
                    && current.ts_event() == instrument.ts_event()
                    && current.same_definition(instrument)
            }) {
                continue;
            }

            result = result.and(cache.add_instrument(instrument.clone()));
        }

        if result.is_ok() {
            self.initial_instruments = None;
        }

        result
    }

    fn stop_panicked_trader(&mut self) -> anyhow::Result<()> {
        actor::fail_callback_runtime();

        // A panic inside a component's own stop leaves it unable to reset
        let can_finish = {
            let trader = self.kernel.trader.borrow();
            trader.state() == ComponentState::Stopping
                && !trader.get_component_clocks_with_ids().any(|(id, _)| {
                    matches!(component_state(&id.inner()), Ok(ComponentState::Stopping))
                })
        };

        if can_finish {
            let shutdown = self.kernel.begin_trader_shutdown();
            return self.kernel.finish_trader_shutdown(shutdown, false);
        }

        let stop_result = self.kernel.stop_trader_after_start_failure();
        // Cancel managed exits and stop components that an interrupted or deferred stop left running
        let residual_result = self.kernel.trader.borrow_mut().stop_components();
        stop_result.and(residual_result)
    }

    /// Sort the engine's internal data stream by timestamp.
    ///
    /// Useful when data has been added with `sort=false` for batch performance,
    /// then sorted once before running.
    pub fn sort_data(&mut self) {
        // Each add call creates its own stream; the iterator merges streams by
        // replay timestamp across streams. Mark the engine as sorted so `run`
        // no longer rejects it.
        self.replay_metadata.unsorted = false;
        log::info!("Data sort requested (iterator merges streams by replay timestamp)");
    }

    /// Clear the engine's internal data stream. Does not clear instruments.
    pub fn clear_data(&mut self) {
        let metadata = &mut self.replay_metadata;
        metadata.has_data.clear();
        metadata.has_book_data.clear();
        metadata.queued_books.clear();
        metadata.status_only.clear();
        self.data_iterator = BacktestDataIterator::new();
        metadata.len = 0;
        metadata.stream_count = 0;
        metadata.ts_first = None;
        metadata.ts_last = None;
        metadata.unsorted = false;
    }

    #[cfg(feature = "streaming")]
    pub(crate) fn checkpoint_replay_data(&self) -> ReplayDataMetadata {
        self.replay_metadata.clone()
    }

    #[cfg(feature = "streaming")]
    pub(crate) fn restore_replay_data(&mut self, checkpoint: ReplayDataMetadata) {
        let added_streams = checkpoint.stream_count..self.replay_metadata.stream_count;
        // A catalog read timeout may have already cleared the streams
        if added_streams.is_empty() {
            return;
        }

        for index in added_streams {
            self.data_iterator
                .remove_data(&Self::data_stream_name(index), true);
        }

        self.replay_metadata = checkpoint;
    }

    #[cfg(feature = "streaming")]
    pub(crate) fn clear_replayed_chunk(&mut self, preloaded: &mut Option<ReplayDataMetadata>) {
        if let Some(checkpoint) = preloaded
            && !self.data_iterator.is_done()
        {
            // Remove the catalog chunk while retaining the caller's stream cursors
            self.restore_replay_data(checkpoint.clone());
        } else {
            self.clear_data();
            *preloaded = None;
        }
    }

    /// Clear all actors from the engine's internal trader.
    ///
    /// # Errors
    ///
    /// Returns an error if any actor fails to dispose.
    pub fn clear_actors(&mut self) -> anyhow::Result<()> {
        self.kernel.trader.borrow_mut().clear_actors()
    }

    /// Clear all trading strategies from the engine's internal trader.
    ///
    /// # Errors
    ///
    /// Returns an error if any strategy fails to dispose.
    pub fn clear_strategies(&mut self) -> anyhow::Result<()> {
        self.kernel.trader.borrow_mut().clear_strategies()
    }

    /// Clear all execution algorithms from the engine's internal trader.
    ///
    /// # Errors
    ///
    /// Returns an error if any execution algorithm fails to dispose.
    pub fn clear_exec_algorithms(&mut self) -> anyhow::Result<()> {
        self.kernel.trader.borrow_mut().clear_exec_algorithms()
    }

    /// Disposes of the backtest engine and releases its resources.
    ///
    /// Logs callback cleanup failures; externally retained callback work can prevent that cleanup.
    pub fn dispose(&mut self) {
        self.replay_observer = None;
        self.clear_data();
        self.accumulator.clear();

        if self.panicked
            && let Err(e) = self.stop_panicked_trader()
        {
            log::error!("Failed to stop remaining backtest components during disposal: {e}");
        }

        self.kernel.dispose();
        clear_command_queues();

        if let Err(e) = actor::clear_callbacks() {
            log::error!("Failed to clear callback dispatch during disposal: {e}");
        }
    }

    /// Exact dated futures reports for every simulation module, including
    /// historical fill-only modules and terminal unacknowledged defaults.
    /// Unlike generic native results, these retain residual exposure and debt.
    ///
    /// # Errors
    /// Returns an error if it encounters uninitialized run clocks or inconsistent financial
    /// report state.
    pub fn futures_run_reports(
        &self,
    ) -> anyhow::Result<Vec<crate::modules::dated_futures_clearing::FuturesRunReport>> {
        let at = self.kernel.clock.borrow().timestamp_ns();
        let mut reports = Vec::new();
        for exchange in self.venues.values() {
            reports.extend(exchange.borrow().futures_run_reports(at)?);
        }
        reports.sort_by_key(|report| report.account.to_string());
        Ok(reports)
    }

    /// Serialize exact futures reports in the versioned JSON wire format.
    /// Available even after a terminal cash default; does not reconcile the
    /// unacknowledged terminal journal with the native wallet.
    ///
    /// # Errors
    /// Returns an error if it encounters financial reporting or serialization errors.
    pub fn futures_run_reports_json(&self) -> anyhow::Result<String> {
        let reports = self.futures_run_reports()?;
        Ok(serde_json::to_string(
            &crate::result::futures_reports_json(&reports),
        )?)
    }

    /// Return the backtest result from the last run.
    ///
    /// Logs and omits portfolio analysis inputs with unrepresentable balance totals or
    /// unsupported float precision.
    /// Use [`Self::try_get_result`] to receive these errors.
    #[must_use]
    pub fn get_result(&self) -> BacktestResult {
        let stats = self.kernel.portfolio.borrow().statistics();
        let mut result = self.build_result(stats);

        if let Err(e) = self.attach_financial_reports(&mut result) {
            log::error!("Cannot include financial reports: {e:#}");
        }
        result
    }

    /// Returns the result from the last run with checked portfolio statistics.
    ///
    /// # Errors
    ///
    /// Returns an error if [`nautilus_portfolio::Portfolio::try_analyzer`] fails.
    pub fn try_get_result(&self) -> anyhow::Result<BacktestResult> {
        let analyzer = self.kernel.portfolio.borrow().try_analyzer()?;
        let mut result = self.build_result(analyzer.statistics());
        self.attach_financial_reports(&mut result)?;
        Ok(result)
    }

    fn attach_financial_reports(&self, result: &mut BacktestResult) -> anyhow::Result<()> {
        let futures = self.futures_run_reports()?;
        if !futures.is_empty() {
            result.summary.insert(
                "futures_run_reports_json".to_owned(),
                serde_json::to_string(&crate::result::futures_reports_json(&futures))?,
            );
        }
        let reports = self.mixed_run_reports();

        if !reports.is_empty() {
            let value = crate::result::mixed_reports_json(&reports)?;
            result.summary.insert(
                "mixed_run_reports_json".to_owned(),
                serde_json::to_string(&value)?,
            );
        }
        Ok(())
    }

    fn build_result(&self, stats: PortfolioStatistics) -> BacktestResult {
        let elapsed_time_secs = match (self.backtest_start, self.backtest_end) {
            (Some(start), Some(end)) => end.saturating_duration_since(start).as_secs_f64(),
            _ => 0.0,
        };

        let cache = self.kernel.cache.borrow();
        let orders = cache.orders(None, None, None, None, None);
        let total_events = event_count_as_usize(self.kernel.exec_engine.borrow().event_count());
        let total_orders = orders.len();
        let positions: Vec<Position> = cache
            .positions(None, None, None, None, None)
            .into_iter()
            .map(|p| p.cloned())
            .collect();
        let cached_positions_count = positions.len();
        let snapshot_positions = cache.position_snapshots(None, None).len();
        let total_positions = Self::total_positions_with_snapshots(&cache, cached_positions_count);

        let counts = ResultCounts {
            events: total_events,
            orders: total_orders,
            positions: cached_positions_count,
            position_snapshots: snapshot_positions,
        };

        let summary = self.build_result_summary(&cache, counts);

        let stats_pnls = stats.pnls;
        let stats_returns = stats.returns;
        let stats_general = stats.general;
        let returns_series = stats.returns_series;

        BacktestResult {
            trader_id: self.config.trader_id().to_string(),
            machine_id: self.kernel.machine_id.clone(),
            instance_id: self.instance_id,
            run_config_id: self.run_config_id.clone(),
            run_id: self.run_id,
            run_started: self.run_started,
            run_finished: self.run_finished,
            backtest_start: self.backtest_start,
            backtest_end: self.backtest_end,
            elapsed_time_secs,
            iterations: self.iteration,
            total_events,
            total_orders,
            total_positions,
            summary,
            stats_pnls,
            stats_returns,
            stats_general,
            returns_series,
        }
    }

    /// Returns the versioned deterministic projection of observable state from the last run.
    ///
    /// This projection excludes host, process, random identity, wall-clock, and elapsed-time noise.
    /// It retains deterministic references between domain events and includes the observable cache,
    /// account, portfolio, component, outcome, and diagnostic state available after the run ends.
    ///
    /// # Errors
    ///
    /// Returns an error if liquidation failed, a catalog read timed out, or observable state
    /// cannot be projected into the canonical schema.
    pub fn get_canonical_result(&self) -> anyhow::Result<CanonicalBacktestResult> {
        if let Some(error) = &self.terminal_error {
            anyhow::bail!("{error}");
        }

        let mut result = self.try_get_result()?;
        result.summary.remove(SHUTDOWN_REASON);

        // Keep the execution diagnostic out of the canonical v1 projection
        result.summary.remove(SKIPPED_PRECISION_MISMATCH);
        let cache = self.kernel.cache.borrow();
        let orders = cache
            .orders(None, None, None, None, None)
            .into_iter()
            .map(|order| order.cloned())
            .collect();
        let positions = cache
            .positions(None, None, None, None, None)
            .into_iter()
            .map(|position| position.cloned())
            .collect();
        let position_snapshots = cache.position_snapshots(None, None);
        let accounts = cache.accounts_all_owned();
        drop(cache);

        let portfolio = self.kernel.portfolio.borrow();
        let mut portfolio_snapshots = Vec::new();
        for account in &accounts {
            portfolio_snapshots.extend(portfolio.snapshots(&account.id()));
        }
        drop(portfolio);

        let trader = self.kernel.trader.borrow();
        let trader_state = trader.state().to_string();
        let actor_ids = trader
            .actor_ids()
            .into_iter()
            .map(|id| id.to_string())
            .collect();
        let strategy_ids = trader
            .strategy_ids()
            .into_iter()
            .map(|id| id.to_string())
            .collect();
        let exec_algorithm_ids = trader
            .exec_algorithm_ids()
            .into_iter()
            .map(|id| id.to_string())
            .collect();
        drop(trader);

        let balance_error = self.kernel.portfolio.borrow().balance_error().is_some();
        let outcome = self.canonical_run_outcome(balance_error);
        let diagnostics = [
            self.funding_error
                .as_ref()
                .map(|_| CanonicalDiagnosticCode::FundingSettlementFailed),
            balance_error.then_some(CanonicalDiagnosticCode::AccountBalanceRejected),
        ]
        .into_iter()
        .flatten()
        .map(|code| CanonicalDiagnostic { code })
        .collect();
        let statistics = nautilus_analysis::PortfolioStatistics {
            pnls: result.stats_pnls,
            returns: result.stats_returns,
            general: result.stats_general,
            returns_series: result.returns_series,
        };

        CanonicalBacktestResult::from_state(CanonicalBacktestState {
            trader_id: result.trader_id,
            run_config_id: result.run_config_id,
            backtest_start: result.backtest_start,
            backtest_end: result.backtest_end,
            iterations: result.iterations,
            total_events: result.total_events,
            total_orders: result.total_orders,
            total_positions: result.total_positions,
            outcome,
            diagnostics,
            trader_state,
            actor_ids,
            strategy_ids,
            exec_algorithm_ids,
            summary: result.summary.into_iter().collect(),
            orders,
            positions,
            position_snapshots,
            accounts,
            portfolio_snapshots,
            statistics,
        })
    }

    fn moex_expiration_issues(&self) -> Vec<(InstrumentId, ExpirationIssue)> {
        let Some(exchange) = self.venues.get(&Venue::from("MOEX")) else {
            return Vec::new();
        };
        exchange
            .borrow()
            .get_matching_engines()
            .iter()
            .filter_map(|(id, engine)| {
                let issue = engine.expiration_issue()?;
                engine.instrument.moex_derivative_lifetime()?;
                Some((*id, issue))
            })
            .collect()
    }

    fn canonical_run_outcome(&self, balance_error: bool) -> CanonicalRunOutcome {
        let issues = self.moex_expiration_issues();

        if self.panicked
            || self.funding_error.is_some()
            || balance_error
            || issues
                .iter()
                .any(|(_, issue)| *issue == ExpirationIssue::Failed)
        {
            CanonicalRunOutcome::Failed
        } else if self.run_finished.is_none() {
            CanonicalRunOutcome::Incomplete
        } else if self.force_stop || self.kernel.is_shutdown_requested() {
            CanonicalRunOutcome::Stopped
        } else if !issues.is_empty() {
            CanonicalRunOutcome::Incomplete
        } else {
            CanonicalRunOutcome::Completed
        }
    }

    fn skipped_precision_mismatch(&self) -> u64 {
        self.venues
            .values()
            .map(|exchange| exchange.borrow().skipped_precision_mismatch())
            .sum()
    }

    fn build_result_summary(
        &self,
        cache: &Cache,
        counts: ResultCounts,
    ) -> AHashMap<String, String> {
        let mut summary = AHashMap::new();
        summary.insert("iterations".to_string(), self.iteration.to_string());
        summary.insert("total_events".to_string(), counts.events.to_string());
        summary.insert("orders.total".to_string(), counts.orders.to_string());
        summary.insert(
            "orders.open".to_string(),
            cache
                .orders_open_count(None, None, None, None, None)
                .to_string(),
        );
        summary.insert(
            "orders.closed".to_string(),
            cache
                .orders_closed_count(None, None, None, None, None)
                .to_string(),
        );
        summary.insert(
            "orders.emulated".to_string(),
            cache
                .orders_emulated_count(None, None, None, None, None)
                .to_string(),
        );
        summary.insert(
            "orders.inflight".to_string(),
            cache
                .orders_inflight_count(None, None, None, None, None)
                .to_string(),
        );
        summary.insert("positions.total".to_string(), counts.positions.to_string());
        summary.insert(
            "positions.open".to_string(),
            cache
                .positions_open_count(None, None, None, None, None)
                .to_string(),
        );
        summary.insert(
            "positions.closed".to_string(),
            cache
                .positions_closed_count(None, None, None, None, None)
                .to_string(),
        );
        summary.insert(
            "positions.snapshots".to_string(),
            counts.position_snapshots.to_string(),
        );
        summary.insert(
            "positions.total_with_snapshots".to_string(),
            (counts.positions + counts.position_snapshots).to_string(),
        );

        for (id, issue) in self.moex_expiration_issues() {
            let reason = match issue {
                ExpirationIssue::Pending(reason) => reason,
                ExpirationIssue::Failed => "failed",
            };
            summary.insert(format!("settlement.unresolved.{id}"), reason.to_string());
        }

        let skipped = self.skipped_precision_mismatch();
        if skipped > 0 {
            summary.insert(SKIPPED_PRECISION_MISMATCH.to_string(), skipped.to_string());
        }

        if let Some(reason) = self.kernel.shutdown_reason() {
            summary.insert(SHUTDOWN_REASON.to_string(), reason);
        }

        let mut venues: Vec<Venue> = self.venues.keys().copied().collect();
        venues.sort_by_key(ToString::to_string);
        summary.insert("venues.total".to_string(), venues.len().to_string());

        for venue in venues {
            let Some(account) = cache.account_for_venue(&venue) else {
                continue;
            };

            let venue_key = venue.to_string();
            let account_key = format!("account.{venue_key}");
            summary.insert(format!("{account_key}.id"), account.id().to_string());
            summary.insert(
                format!("{account_key}.type"),
                account.account_type().to_string(),
            );
            summary.insert(
                format!("{account_key}.base_currency"),
                account
                    .base_currency()
                    .map_or_else(|| "None".to_string(), |currency| currency.code.to_string()),
            );
            summary.insert(
                format!("{account_key}.event_count"),
                account.event_count().to_string(),
            );

            let mut balances: Vec<_> = account.balances().into_iter().collect();
            balances.sort_by_key(|(currency, _)| currency.code.to_string());

            for (currency, balance) in balances {
                let balance_key = format!("{account_key}.balance.{}", currency.code);
                summary.insert(format!("{balance_key}.total"), balance.total.to_string());
                summary.insert(format!("{balance_key}.free"), balance.free.to_string());
                summary.insert(format!("{balance_key}.locked"), balance.locked.to_string());
            }
        }

        summary
    }

    fn route_data_to_exchange(
        venues: &IndexMap<Venue, Rc<RefCell<SimulatedExchange>>>,
        has_book_processed: &mut AHashSet<InstrumentId>,
        clock: &Rc<RefCell<dyn Clock>>,
        data: DataRef<'_>,
    ) -> anyhow::Result<()> {
        if matches!(
            data,
            DataRef::Instrument(_) | DataRef::OptionGreeks(_) | DataRef::Custom(_)
        ) || is_index_reference(data)
        {
            return Ok(());
        }

        if is_defi(data) {
            return Ok(());
        }

        let venue = data.instrument_id().venue;
        if let Some(exchange) = venues.get(&venue) {
            let mut exchange_ref = exchange.borrow_mut();
            if exchange_ref.has_futures_replay() {
                let now = clock.borrow().timestamp_ns();
                anyhow::ensure!(data.ts_init() <= now, "future-dated futures replay row");
                exchange_ref.set_clock_time(now);
                if exchange_ref.is_futures_replay_instrument(data.instrument_id())
                    && let Some(event) = observation_time(data)
                {
                    validate_scheduled_observation(data, event)?;
                    if let DataRef::InstrumentStatus(status) = data {
                        exchange_ref
                            .futures_replay_module()
                            .ok_or_else(|| anyhow::anyhow!("missing futures status route"))?
                            .observe_status(status)?;
                    }
                    // The data engine still dispatches the observation to the strategy.
                    // Only incremental L3 orders can supply executable liquidity.
                    return Ok(());
                }
            }
            let mut processed_book_data = false;

            match data {
                DataRef::BookDelta(delta) => {
                    exchange_ref.process_order_book_delta(*delta)?;
                    processed_book_data = true;
                }
                DataRef::BookDeltas(deltas) => {
                    exchange_ref.process_order_book_deltas(deltas)?;
                    processed_book_data = true;
                }
                DataRef::BookDepth(depth) => {
                    exchange_ref.process_order_book_depth(depth)?;
                    processed_book_data = true;
                }
                DataRef::Quote(quote) => exchange_ref.process_quote_tick(quote)?,
                DataRef::Trade(trade) => exchange_ref.process_trade_tick(trade)?,
                DataRef::Bar(bar) => exchange_ref.process_bar(*bar)?,
                DataRef::MarkPrice(mark) => exchange_ref.process_mark_price(mark)?,
                DataRef::IndexPrice(_) => {
                    unreachable!("filtered before exchange routing")
                }
                DataRef::FundingRate(funding) => {
                    let settlement_ns =
                        exchange_ref.process_funding_rate_deferred(*funding, data.ts_init())?;
                    Self::schedule_funding_settlement_if_required(clock, venue, settlement_ns);
                }
                DataRef::OptionGreeks(_) => unreachable!("filtered before exchange routing"),
                DataRef::InstrumentStatus(status) => {
                    exchange_ref.process_instrument_status(*status)?;
                }
                DataRef::InstrumentClose(close) => {
                    exchange_ref.process_instrument_close(*close)?;
                }
                DataRef::Instrument(_) | DataRef::Custom(_) => {
                    unreachable!("filtered before exchange routing")
                }
                #[cfg(feature = "defi")]
                DataRef::Defi(_) => unreachable!("filtered before exchange routing"),
                #[cfg(not(feature = "defi"))]
                #[allow(
                    unreachable_patterns,
                    reason = "DeFi variants can exist without this crate's defi feature"
                )]
                _ => unreachable!("filtered before exchange routing"),
            }

            drop(exchange_ref);

            if processed_book_data {
                has_book_processed.insert(data.instrument_id());
            }
        } else {
            log::warn!("No exchange found for venue {venue}, data not routed");
        }
        Ok(())
    }

    fn check_exchange_errors(&self) -> anyhow::Result<()> {
        for exchange in self.venues.values() {
            exchange.borrow().check_callback_error()?;
        }
        Ok(())
    }

    fn check_balance_error(&self) -> anyhow::Result<()> {
        if let Some(error) = self.kernel.portfolio.borrow().balance_error() {
            anyhow::bail!("{error}");
        }
        Ok(())
    }

    fn advance_time_impl(&mut self, ts_now: UnixNanos) -> anyhow::Result<()> {
        self.accumulate_time_events(ts_now);

        // Process events with ts_event < ts_now
        let ts_before = ts_now.saturating_sub(DurationNanos::new(1));

        let mut shutdown_at: Option<UnixNanos> = None;

        while let Some(ts_event) = self
            .accumulator
            .peek_next_time()
            .filter(|ts_event| *ts_event <= ts_before)
        {
            let settlement_scope =
                self.run_timer_handlers_at(ts_event, SettlementScope::Data(None))?;

            if self.kernel.is_shutdown_requested() {
                self.accumulator.clear();
                shutdown_at = Some(ts_event);
                break;
            }

            self.finalize_timestamp(ts_event, settlement_scope)?;

            if self.kernel.is_shutdown_requested() {
                self.accumulator.clear();
                shutdown_at = Some(ts_event);
                break;
            }

            self.accumulate_time_events(ts_now);
        }

        // On a mid-drain shutdown, anchor state at the firing timer's ts so
        // post-run settlement and backtest_end reflect the graceful stop
        if let Some(ts_event) = shutdown_at {
            self.last_ns = ts_event;
        } else {
            self.last_ns = ts_now;
            Self::set_all_clocks_time(&self.collect_all_clocks(), ts_now);
            logging_clock_set_static_time(ts_now.as_u64());
        }

        Ok(())
    }

    fn flush_accumulator_events(
        &mut self,
        ts_now: UnixNanos,
        scope_at_limit: SettlementScope,
    ) -> anyhow::Result<()> {
        // Bail after shutdown so handler-scheduled alerts do not fire post-stop
        if self.kernel.is_shutdown_requested() {
            self.accumulator.clear();
            return Ok(());
        }

        let last_ns = self.last_ns;

        self.accumulate_time_events(ts_now);
        while let Some(ts_event) = self
            .accumulator
            .peek_next_time()
            .filter(|ts_event| *ts_event <= ts_now)
        {
            let prior_scope = if ts_event == ts_now {
                scope_at_limit
            } else {
                SettlementScope::Data(None)
            };

            let settlement_scope = self.run_timer_handlers_at(ts_event, prior_scope)?;

            if self.kernel.is_shutdown_requested() {
                self.accumulator.clear();
                break;
            }

            self.finalize_timestamp(ts_event, settlement_scope)?;

            if self.kernel.is_shutdown_requested() {
                self.accumulator.clear();
                break;
            }

            self.accumulate_time_events(ts_now);
        }

        if !self.kernel.is_shutdown_requested() {
            self.last_ns = last_ns;
        }

        Ok(())
    }

    fn run_pre_data_bar_timers(&mut self, ts_now: UnixNanos) -> anyhow::Result<bool> {
        if self.kernel.is_shutdown_requested() || self.accumulator.peek_next_time() != Some(ts_now)
        {
            return Ok(false);
        }

        let handlers = {
            let data_engine = self.kernel.data_engine.borrow();
            if data_engine.config().time_bars_interval_type != BarIntervalType::RightOpen {
                return Ok(false);
            }

            let replayed = OnceCell::new();
            self.accumulator.take_at(ts_now, |handler| {
                data_engine.is_time_bar_close_before_data(handler, |bar_type| {
                    replayed
                        .get_or_init(|| self.data_iterator.internal_bar_types_at(ts_now))
                        .contains(&bar_type)
                })
            })
        };

        let ran = !handlers.is_empty();

        for handler in handlers {
            handler.run();

            if self.iteration == 0 {
                self.drain_startup_data_commands()?;
            } else {
                self.drain_command_queues()?;
            }

            if self.kernel.is_shutdown_requested() {
                self.accumulator.clear();
                break;
            }
        }

        Ok(ran)
    }

    fn process_next_timer(&mut self) -> anyhow::Result<bool> {
        self.flush_accumulator_events(self.last_ns, SettlementScope::Data(None))?;

        if self.kernel.is_shutdown_requested() {
            return Ok(true);
        }

        let min_next_time = Self::next_timer_time(self.collect_all_clocks().iter())
            .filter(|time| *time > self.last_ns);

        match min_next_time {
            None => Ok(true),
            Some(t) if t > self.end_ns => Ok(true),
            Some(t) => {
                self.last_ns = t;
                self.flush_accumulator_events(t, SettlementScope::Data(None))?;
                Ok(false)
            }
        }
    }

    fn run_timer_handlers_at(
        &mut self,
        ts_event: UnixNanos,
        mut settlement_scope: SettlementScope,
    ) -> anyhow::Result<SettlementScope> {
        self.last_ns = ts_event;

        while self.accumulator.peek_next_time() == Some(ts_event) {
            let handler = self
                .accumulator
                .pop_next_at_or_before(ts_event)
                .expect("timer exists at timestamp");

            if !is_snapshot_timer(handler.event.name.as_str()) {
                settlement_scope = SettlementScope::All;
            }

            Self::set_all_clocks_time(&self.collect_all_clocks(), ts_event);
            logging_clock_set_static_time(ts_event.as_u64());
            handler.run();
            self.drain_command_queues()?;

            if self.kernel.is_shutdown_requested() {
                return Ok(settlement_scope);
            }

            self.accumulate_time_events(ts_event);
        }

        Ok(settlement_scope)
    }

    fn finalize_timestamp(
        &mut self,
        ts_now: UnixNanos,
        mut settlement_scope: SettlementScope,
    ) -> anyhow::Result<()> {
        loop {
            self.settle_venues(ts_now, settlement_scope)?;

            if self.kernel.is_shutdown_requested() {
                self.accumulator.clear();
                break;
            }

            self.accumulate_time_events(ts_now);
            if self.accumulator.peek_next_time() == Some(ts_now) {
                settlement_scope = self.run_timer_handlers_at(ts_now, settlement_scope)?;
                continue;
            }

            if !self.settle_funding_rates(ts_now)? {
                break;
            }
            settlement_scope = SettlementScope::All;
        }

        self.settle_expired_option_variations(ts_now)?;
        self.run_venue_modules(ts_now, settlement_scope)?;

        if !self.kernel.is_shutdown_requested() {
            // Clone route handles before matching: fill callbacks may access
            // the exchange, so never hold its RefCell borrow during dispatch.
            let mut has_bond_routes = false;

            for exchange in self.venues.values() {
                let routes = exchange.borrow().automatic_bond_routes();
                has_bond_routes |= !routes.is_empty();
                for module in routes {
                    module.match_automatic_replay(ts_now)?;
                    Self::drain_callbacks()?;
                    self.drain_command_queues()?;
                }
            }

            if has_bond_routes {
                self.settle_venues(ts_now, settlement_scope)?;
            }
        }
        self.run_venue_liquidations(ts_now, settlement_scope)?;

        if !self.kernel.is_shutdown_requested() {
            let portfolio = self.kernel.portfolio.borrow().clone_shallow();

            for exchange in self.venues.values() {
                exchange
                    .borrow()
                    .sample_module_portfolios(&portfolio, ts_now)?;
            }

            // Publish all venue samples before strategies react. Release the exchange
            // borrows and settle their commands while this valuation is still current.
            if !actor::can_skip_callback_drain() {
                Self::drain_callbacks()?;
                self.settle_venues(ts_now, settlement_scope)?;
            }

            self.settle_mixed_reactions(ts_now, settlement_scope)?;
            self.refresh_dynamic_module_timers(ts_now, false)?;
            if self.mixed_checkpoint_at == Some(ts_now) {
                let runtime = self
                    .mixed_strategy_runtime
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("missing configured mixed strategy runtime"))?;
                let revision = runtime.module.checkpoint_revision()?;
                self.mixed_pending_checkpoint =
                    Some(self.mixed_strategy_package(runtime, revision)?);
                self.mixed_checkpoint_at = None;
            }
        }
        Ok(())
    }

    // A snapshot or fill callback can queue a new limit after the normal module
    // pass. Only the isolated mixed venue owns these matches. Its action cursor
    // has already advanced, so this consumes the remaining visible depth without
    // replaying market events or publishing the same sample twice.
    fn settle_mixed_reactions(
        &self,
        ts_now: UnixNanos,
        settlement_scope: SettlementScope,
    ) -> anyhow::Result<()> {
        let Some(runtime) = &self.mixed_strategy_runtime else {
            return Ok(());
        };
        let mut passes = 0;

        while runtime.module.has_pending_match_at(ts_now) {
            anyhow::ensure!(
                passes < CALLBACK_DRAIN_BUDGET,
                "mixed matching callback limit exceeded"
            );
            passes += 1;
            let exchange = runtime
                .exchange
                .upgrade()
                .ok_or_else(|| anyhow::anyhow!("mixed exchange dropped"))?;
            exchange.try_borrow_mut()?.process_modules(ts_now)?;
            self.settle_venues(ts_now, settlement_scope)?;
        }
        Ok(())
    }

    fn settle_expired_option_variations(&self, ts_now: UnixNanos) -> anyhow::Result<()> {
        if self
            .venues
            .values()
            .any(|exchange| exchange.borrow().option_variation_due(ts_now))
        {
            self.check_balance_error()?;

            for exchange in self.venues.values() {
                exchange
                    .borrow_mut()
                    .settle_expired_option_variations(ts_now)?;
            }
        }

        Ok(())
    }

    fn settle_funding_rates(&mut self, ts_now: UnixNanos) -> anyhow::Result<bool> {
        let mut due = self
            .venues
            .iter()
            .flat_map(|(venue, exchange)| {
                exchange
                    .borrow()
                    .funding_boundaries_due(ts_now)
                    .into_iter()
                    .map(|(boundary, instrument_id)| (boundary, *venue, instrument_id))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        due.sort_unstable();

        if let Some((boundary, venue, instrument_id)) = due
            .iter()
            .copied()
            .find(|(boundary, _, _)| *boundary < ts_now)
        {
            return self.fail_funding(format!(
                "Late funding boundary for {instrument_id} on {venue}: {boundary} < replay timestamp {ts_now}"
            ));
        }

        if due.is_empty() {
            return Ok(false);
        }

        for (boundary, venue, instrument_id) in due {
            if !self.venues[&venue]
                .borrow_mut()
                .settle_funding_boundary(boundary, instrument_id)
            {
                return self.fail_funding(format!(
                    "Funding settlement failed for {instrument_id} on {venue} at {boundary}"
                ));
            }
        }

        let next_boundaries = self
            .venues
            .iter()
            .filter_map(|(venue, exchange)| {
                exchange
                    .borrow()
                    .next_funding_boundary()
                    .map(|boundary| (*venue, boundary))
            })
            .collect::<Vec<_>>();

        for (venue, boundary) in next_boundaries {
            Self::schedule_funding_settlement_if_required(
                &self.kernel.clock,
                venue,
                Some(boundary),
            );
        }

        Ok(true)
    }

    fn fail_funding<T>(&mut self, error: String) -> anyhow::Result<T> {
        if self.funding_error.is_none() {
            self.funding_error = Some(error.clone());
        }
        Err(anyhow::anyhow!(error))
    }

    // Keep at most one wakeup per venue. Reconcile both the clock and its
    // accumulator, because a canceled alert may already have left the clock.
    fn refresh_dynamic_module_timers(
        &mut self,
        now: UnixNanos,
        allow_equal: bool,
    ) -> anyhow::Result<()> {
        let mut next = Vec::with_capacity(self.venues.len());
        for (venue, exchange) in &self.venues {
            let at = exchange.borrow().next_dynamic_module_deadline()?;
            anyhow::ensure!(
                at.is_none_or(|at| !at.is_zero() && (at > now || (allow_equal && at == now))),
                "dynamic module deadline not consumed or predates simulation clock on {venue}"
            );
            next.push((*venue, at));
        }
        let mut clock = self.kernel.clock.borrow_mut();

        for (venue, at) in next {
            let prior = self.dynamic_module_timers.get(&venue).copied();
            if prior == at {
                continue;
            }
            let name = format!("DYNAMIC-MODULE:{venue}");
            if prior.is_some() {
                if clock.timer_exists(&ustr::Ustr::from(name.as_str())) {
                    clock.cancel_timer(&name);
                }
                self.accumulator.cancel_timer(&name);
                self.dynamic_module_timers.remove(&venue);
            }

            if let Some(at) = at {
                let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(|_| {});
                clock.set_time_alert_ns(
                    &name,
                    at,
                    Some(TimeEventCallback::from(callback)),
                    Some(false),
                )?;
                self.dynamic_module_timers.insert(venue, at);
            }
        }
        Ok(())
    }

    fn set_scheduled_module_timers(&self, start_ns: UnixNanos) -> anyhow::Result<()> {
        // Validate all deadlines before registering any timers. Past cash
        // obligations must be modeled in opening cash, not silently replayed.
        let mut deadlines = Vec::new();

        for (venue, exchange) in &self.venues {
            for at in exchange.borrow().scheduled_module_deadlines()? {
                anyhow::ensure!(
                    at >= start_ns && !at.is_zero(),
                    "scheduled module deadline predates run"
                );
                deadlines.push((*venue, at));
            }
        }
        let mut clock = self.kernel.clock.borrow_mut();

        for (venue, at) in deadlines {
            let name = format!("SCHEDULED-MODULE:{venue}:{at}");
            let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(|_| {});
            clock.set_time_alert_ns(
                &name,
                at,
                Some(TimeEventCallback::from(callback)),
                Some(false),
            )?;
        }
        Ok(())
    }

    // Schedule only after venue processing so latency, order lists and restored
    // orders use the same path. A single alert covers all orders at a deadline.
    fn schedule_gtd_expirations(&self, now: UnixNanos) -> anyhow::Result<()> {
        for exchange in self.venues.values() {
            let expirations = exchange.borrow_mut().take_gtd_expirations();

            for (expiry, instrument_id) in expirations {
                let at = expiry.max(now);
                let name = format!("ORDER-EXPIRATION:{instrument_id}:{at}");
                let mut clock = self.kernel.clock.borrow_mut();
                if clock.timer_exists(&ustr::Ustr::from(name.as_str())) {
                    continue;
                }

                let venue = Rc::downgrade(exchange);
                let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |event| {
                    if let Some(exchange) = venue.upgrade() {
                        exchange
                            .borrow_mut()
                            .process_gtd_expirations(instrument_id, event.ts_event);
                    }
                });
                clock.set_time_alert_ns(
                    &name,
                    at,
                    Some(TimeEventCallback::from(callback)),
                    None,
                )?;
            }
        }

        Ok(())
    }

    fn set_instrument_expiration_timers(&self) -> anyhow::Result<()> {
        for exchange in self.venues.values() {
            let expirations = exchange.borrow().instrument_expirations();
            for (instrument_id, expiration_ns) in expirations {
                self.set_instrument_expiration_timer(exchange, instrument_id, expiration_ns)?;
            }
        }

        Ok(())
    }

    fn set_instrument_expiration_timer(
        &self,
        exchange: &Rc<RefCell<SimulatedExchange>>,
        instrument_id: InstrumentId,
        expiration_ns: UnixNanos,
    ) -> anyhow::Result<()> {
        if expiration_ns == UnixNanos::default() {
            return Ok(());
        }

        let timer_name = Self::instrument_expiration_timer_name(instrument_id.venue, expiration_ns);
        let timer_key = ustr::Ustr::from(timer_name.as_str());
        if self.kernel.clock.borrow().timer_exists(&timer_key) {
            return Ok(());
        }

        let exchange: Weak<RefCell<SimulatedExchange>> = Rc::downgrade(exchange);
        let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |event: TimeEvent| {
            if let Some(exchange) = exchange.upgrade() {
                exchange
                    .borrow_mut()
                    .process_instrument_expirations(event.ts_event);
            }
        });
        let mut clock = self.kernel.clock.borrow_mut();

        clock.set_time_alert_ns(
            &timer_name,
            expiration_ns,
            Some(TimeEventCallback::from(callback)),
            None,
        )?;

        Ok(())
    }

    fn instrument_expiration_timer_name(venue: Venue, expiration_ns: UnixNanos) -> String {
        format!("INSTRUMENT-EXPIRATION:{venue}:{expiration_ns}")
    }

    fn schedule_funding_settlement_if_required(
        clock: &Rc<RefCell<dyn Clock>>,
        venue: Venue,
        settlement_ns: Option<UnixNanos>,
    ) {
        let Some(settlement_ns) = settlement_ns else {
            return;
        };

        if let Err(e) = Self::set_funding_settlement_timer(clock, venue, settlement_ns) {
            log::error!("Cannot schedule funding settlement for {venue}: {e}");
        }
    }

    fn set_funding_settlement_timer(
        clock: &Rc<RefCell<dyn Clock>>,
        venue: Venue,
        settlement_ns: UnixNanos,
    ) -> anyhow::Result<()> {
        let timer_name = Self::funding_settlement_timer_name(venue);
        let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(|_| {});
        let mut clock = clock.borrow_mut();

        clock.set_time_alert_ns(
            &timer_name,
            settlement_ns,
            Some(TimeEventCallback::from(callback)),
            None,
        )?;

        Ok(())
    }

    fn funding_settlement_timer_name(venue: Venue) -> String {
        format!("FUNDING-SETTLEMENT:{venue}")
    }

    fn collect_all_clocks(&self) -> ClockSnapshot {
        ClockSnapshot {
            clock: self.kernel.clock.clone(),
            components: self.kernel.trader.borrow().get_component_clocks_snapshot(),
        }
    }

    fn max_inflight_command_ts(&self) -> Option<UnixNanos> {
        self.venues
            .values()
            .filter_map(|v| v.borrow().max_inflight_command_ts())
            .max()
    }

    fn next_inflight_command_ts(&self) -> Option<UnixNanos> {
        self.venues
            .values()
            .filter_map(|v| v.borrow().next_inflight_command_ts())
            .min()
    }

    fn settle_venues(
        &self,
        ts_now: UnixNanos,
        settlement_scope: SettlementScope,
    ) -> anyhow::Result<()> {
        // Advance venue clocks so modules and event generators see the
        // correct timestamp even when no commands are pending
        for exchange in self.venues.values() {
            exchange.borrow().set_clock_time(ts_now);
        }

        // Drain commands then iterate matching engines to fill newly added
        // orders. Fills may enqueue further commands (e.g. hedge orders
        // submitted from on_order_filled), so loop until quiescent.
        // Only process and iterate venues that had pending commands each
        // pass, to avoid extra fill-model rolls on untouched venues.
        loop {
            // Drain first so commands buffered in the trading queue (e.g. from
            // on_stop handlers) reach the venues before we check for activity.
            self.drain_command_queues()?;

            let active_venues: Vec<Venue> = self
                .venues
                .iter()
                .filter(|(_, ex)| {
                    ex.borrow()
                        .has_pending_commands_for_scope(ts_now, settlement_scope)
                })
                .map(|(id, _)| *id)
                .collect();

            if active_venues.is_empty() {
                break;
            }

            for venue_id in &active_venues {
                let mut exchange = self.venues[venue_id].borrow_mut();
                exchange.process_for_scope(ts_now, settlement_scope);
            }

            // Deliver each venue pass's callbacks before the commands queued during it
            Self::drain_callbacks()?;
            self.drain_command_queues()?;

            for venue_id in &active_venues {
                self.venues[venue_id]
                    .borrow_mut()
                    .iterate_matching_engines(ts_now);
            }

            Self::drain_callbacks()?;

            // Drain again so fill-triggered commands (e.g. hedge orders
            // from on_order_filled) are visible to has_pending_commands
            self.drain_command_queues()?;
        }

        if self.config.settle_on_command_arrival {
            self.schedule_command_arrival(ts_now)?;
        }
        self.schedule_gtd_expirations(ts_now)
    }

    // One kernel alert wakes the ordinary venue settlement loop. Keep the existing
    // data-first ordering for arrivals exactly coincident with a market data row.
    fn schedule_command_arrival(&self, now: UnixNanos) -> anyhow::Result<()> {
        const NAME: &str = "BACKTEST-COMMAND-ARRIVAL";
        let Some(at) = self.next_inflight_command_ts().filter(|at| *at > now) else {
            return Ok(());
        };
        let mut clock = self.kernel.clock.borrow_mut();

        if let Some(scheduled) = clock.next_time_ns(NAME) {
            if scheduled == at {
                return Ok(());
            }
            clock.cancel_timer(NAME);
        }

        let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(|_| {});
        clock.set_time_alert_ns(NAME, at, Some(TimeEventCallback::from(callback)), None)?;
        Ok(())
    }

    fn run_venue_modules(
        &mut self,
        ts_now: UnixNanos,
        settlement_scope: SettlementScope,
    ) -> anyhow::Result<()> {
        if self.last_module_ns == Some(ts_now) {
            return Ok(());
        }
        self.last_module_ns = Some(ts_now);

        if self
            .venues
            .values()
            .all(|exchange| !exchange.borrow().has_modules())
        {
            return Ok(());
        }

        // Pre-settle handler-generated work so modules see final state
        self.drain_command_queues()?;
        self.settle_venues(ts_now, settlement_scope)?;

        for exchange in self.venues.values() {
            exchange.borrow_mut().process_modules(ts_now)?;
            let futures = exchange.borrow().futures_replay_module();
            if let Some(module) = futures {
                module.publish_committed_notifications()?;
                Self::drain_callbacks()?;
            }
            let mixed = exchange.borrow().mixed_notification_modules();
            for module in mixed {
                crate::modules::SimulationModule::publish_mixed_notifications(&module)?;
                Self::drain_callbacks()?;
            }
        }

        // Post-settle any commands emitted by modules
        self.drain_command_queues()?;
        self.settle_venues(ts_now, settlement_scope)?;
        Ok(())
    }

    fn run_venue_liquidations(
        &mut self,
        ts_now: UnixNanos,
        settlement_scope: SettlementScope,
    ) -> anyhow::Result<()> {
        if self.last_liquidation_ns == Some(ts_now) {
            return Ok(());
        }

        if self
            .venues
            .values()
            .all(|exchange| !exchange.borrow().liquidation_enabled())
        {
            self.last_liquidation_ns = Some(ts_now);
            return Ok(());
        }

        let mut plans = Vec::new();

        for exchange in self.venues.values() {
            match exchange.borrow().plan_liquidations() {
                Ok(Some(plan)) => plans.push((exchange, plan)),
                Ok(None) => (),
                Err(e) => {
                    self.terminal_error = Some(TerminalRunError::Liquidation(e.to_string()));
                    return Err(e);
                }
            }
        }

        self.last_liquidation_ns = Some(ts_now);
        for (exchange, plan) in plans {
            exchange.borrow_mut().execute_liquidations(plan, ts_now);
        }

        self.drain_command_queues()?;
        self.settle_venues(ts_now, settlement_scope)?;
        Ok(())
    }

    // Sends each buffered order event, then delivers its callbacks before the next event
    fn drain_exec_client_events(&self) -> Result<(), CallbackDispatchError> {
        if let Some(e) = actor::callback_failure() {
            return Err(e);
        }

        let endpoint = MessagingSwitchboard::exec_engine_process();

        for client in &self.exec_clients {
            client.try_drain_queued_events(|event| {
                msgbus::send_order_event(endpoint, event);
                Self::drain_callbacks()
            })?;
        }

        Ok(())
    }

    // Callers must release engine, venue, and cache borrows first; commands stay queued
    fn drain_callbacks() -> Result<(), CallbackDispatchError> {
        while actor::drain_callbacks(CALLBACK_DRAIN_BUDGET)? {}
        Ok(())
    }

    fn drain_command_queues(&self) -> anyhow::Result<()> {
        if let Some(error) = actor::callback_failure() {
            return Err(error.into());
        }

        // Drain trading commands, exec client events, data commands, and callbacks
        // until all queues settle. Handles cascading re-entrancy
        // (e.g. strategy submits order from on_order_filled).
        // The command drains stop at a latched callback failure, which the event drain reports
        loop {
            drain_trading_cmd_queue();
            self.drain_data_commands()?;
            self.check_exchange_errors()?;
            self.drain_exec_client_events()?;
            self.check_balance_error()?;

            // Standard futures routing commits under the risk/execution
            // borrow; publish after both command queues have released it.
            for exchange in self.venues.values() {
                let futures = exchange.borrow().futures_replay_module();
                if let Some(module) = futures {
                    module.publish_committed_notifications()?;
                }
                let mixed = exchange.borrow().mixed_notification_modules();
                for module in mixed {
                    crate::modules::SimulationModule::publish_mixed_notifications(&module)?;
                }
            }

            let callbacks_pending = if actor::can_skip_callback_drain() {
                false
            } else {
                actor::drain_callbacks(CALLBACK_DRAIN_BUDGET)?
            };

            if trading_cmd_queue_is_empty() && data_cmd_queue_is_empty() && !callbacks_pending {
                break;
            }
        }
        Ok(())
    }

    fn drain_startup_data_commands(&self) -> anyhow::Result<()> {
        // Activate subscriptions before the first row and leave startup orders queued
        loop {
            self.drain_data_commands()?;
            let callbacks_pending = actor::drain_callbacks(CALLBACK_DRAIN_BUDGET)?;
            if data_cmd_queue_is_empty() && !callbacks_pending {
                return Ok(());
            }
        }
    }

    #[cfg_attr(
        not(feature = "streaming"),
        expect(
            clippy::unused_self,
            clippy::unnecessary_wraps,
            reason = "Both replay paths call the same command drain"
        )
    )]
    fn drain_data_commands(&self) -> anyhow::Result<()> {
        #[cfg(feature = "streaming")]
        if matches!(self.replay_mode, ReplayMode::Streaming) {
            return drain_data_cmd_queue_with(
                || {
                    self.kernel
                        .data_engine
                        .borrow_mut()
                        .set_backtest_catalog_reads_active(true);
                    Instant::now() + CATALOG_READ_TIMEOUT // dst-ok: wall-clock deadline before dispatch
                },
                |deadline| {
                    let mut engine = self.kernel.data_engine.borrow_mut();

                    let result = engine.settle_backtest_catalog_reads(
                        |worker, query, accept| worker.try_read_batches(query, deadline, accept),
                        || {
                            anyhow::ensure!(Instant::now() < deadline, CatalogReadTimeout); // dst-ok: wall-clock deadline
                            Ok(())
                        },
                    );

                    engine.set_backtest_catalog_reads_active(false);
                    result
                },
            );
        }

        drain_data_cmd_queue();
        Ok(())
    }

    #[cfg(feature = "streaming")]
    fn cancel_catalog_reads(&mut self) {
        self.replay_mode = ReplayMode::OneShot;
        self.kernel
            .data_engine
            .borrow_mut()
            .cancel_backtest_catalog_reads();
    }

    fn init_command_senders() {
        replace_data_cmd_sender(Arc::new(SyncDataCommandSender));
        replace_exec_cmd_sender(Arc::new(SyncTradingCommandSender));
    }

    fn accumulate_time_events(&mut self, until: UnixNanos) {
        let clocks = self.collect_all_clocks();

        loop {
            let Some(next_time) = self
                .accumulator
                .peek_next_time()
                .into_iter()
                .chain(Self::next_timer_time(clocks.iter()))
                .min()
            else {
                return;
            };

            if next_time > until {
                return;
            }

            for clock in clocks.iter() {
                Self::advance_clock_on_accumulator(&mut self.accumulator, clock, next_time);
            }

            if self
                .accumulator
                .peek_next_time()
                .is_some_and(|time| time <= next_time)
            {
                return;
            }
        }
    }

    fn next_timer_time<'a>(
        clocks: impl Iterator<Item = &'a Rc<RefCell<dyn Clock>>>,
    ) -> Option<UnixNanos> {
        clocks
            .filter_map(|clock| {
                clock
                    .borrow()
                    .as_any()
                    .downcast_ref::<VirtualClock>()
                    .expect("BacktestEngine requires VirtualClock")
                    .next_event_time_ns()
            })
            .min()
    }

    fn advance_clock_on_accumulator(
        accumulator: &mut TimeEventAccumulator,
        clock: &Rc<RefCell<dyn Clock>>,
        to_time_ns: UnixNanos,
    ) {
        for handler in Self::advance_clock_handlers(clock, to_time_ns) {
            accumulator.push(handler);
        }
    }

    fn advance_clock_handlers(
        clock: &Rc<RefCell<dyn Clock>>,
        to_time_ns: UnixNanos,
    ) -> Vec<TimeEventHandler> {
        let mut clock_ref = clock.borrow_mut();
        let test_clock = clock_ref
            .as_any_mut()
            .downcast_mut::<VirtualClock>()
            .expect("BacktestEngine requires VirtualClock");
        let previous_time = test_clock.timestamp_ns();
        let rewind = to_time_ns < previous_time;

        // Timers registered with allow_past can be due before the stored clock time
        if rewind {
            test_clock.set_time(to_time_ns);
        }

        let events = test_clock.advance_time(to_time_ns, false);
        let handlers = test_clock.match_handlers(events);
        if rewind {
            test_clock.set_time(previous_time);
        }

        handlers
    }

    fn set_all_clocks_time(clocks: &ClockSnapshot, time_ns: UnixNanos) {
        for clock in clocks.iter() {
            let mut clock_ref = clock.borrow_mut();
            let test_clock = clock_ref
                .as_any_mut()
                .downcast_mut::<VirtualClock>()
                .expect("BacktestEngine requires VirtualClock");
            test_clock.set_time(time_ns);
        }
    }

    #[rustfmt::skip]
    fn log_pre_run(&self) {
        log_info!("=================================================================", color = LogColor::Cyan);
        log_info!(" BACKTEST PRE-RUN", color = LogColor::Cyan);
        log_info!("=================================================================", color = LogColor::Cyan);

        let cache = self.kernel.cache.borrow();
        for exchange in self.venues.values() {
            let ex = exchange.borrow();
            log_info!("=================================================================", color = LogColor::Cyan);
            log::info!(" SimulatedVenue {} ({})", ex.id, ex.account_type);
            log_info!("-----------------------------------------------------------------", color = LogColor::Cyan);

            if let Some(account) = cache.account_for_venue(&ex.id) {
                log::info!("Balances starting:");
                let account_ref: &dyn Account = match &*account {
                    AccountAny::Margin(margin) => margin,
                    AccountAny::Cash(cash) => cash,
                    AccountAny::Betting(betting) => betting,
                    AccountAny::Wallet(wallet) => wallet,
                };

                for balance in account_ref.starting_balances().values() {
                    log::info!("  {balance}");
                }
            }
        }

        log_info!("-----------------------------------------------------------------", color = LogColor::Cyan);
    }

    #[rustfmt::skip]
    fn log_run(&self) {
        let config_id = self.run_config_id.as_deref().unwrap_or("None");
        let id = format_optional_uuid(self.run_id.as_ref());
        let start = format_optional_nanos(self.backtest_start);

        log_info!("=================================================================", color = LogColor::Cyan);
        log_info!(" BACKTEST RUN", color = LogColor::Cyan);
        log_info!("=================================================================", color = LogColor::Cyan);
        log::info!("Run config ID:  {config_id}");
        log::info!("Run ID:         {id}");
        log::info!("Backtest start: {start}");
        log::info!("Data elements:  {}", self.replay_metadata.len);
        log_info!("-----------------------------------------------------------------", color = LogColor::Cyan);
    }

    #[rustfmt::skip]
    fn log_post_run(&self) -> anyhow::Result<()> {
        let cache = self.kernel.cache.borrow();
        let orders = cache.orders(None, None, None, None, None);
        let total_events = event_count_as_usize(self.kernel.exec_engine.borrow().event_count());
        let total_orders = orders.len();
        let positions: Vec<Position> = cache
            .positions(None, None, None, None, None)
            .into_iter()
            .map(|p| p.cloned())
            .collect();
        let total_positions = Self::total_positions_with_snapshots(&cache, positions.len());

        let config_id = self.run_config_id.as_deref().unwrap_or("None");
        let id = format_optional_uuid(self.run_id.as_ref());
        let started = format_optional_nanos(self.run_started);
        let finished = format_optional_nanos(self.run_finished);
        let elapsed = format_optional_duration(self.run_started, self.run_finished);
        let bt_start = format_optional_nanos(self.backtest_start);
        let bt_end = format_optional_nanos(self.backtest_end);
        let bt_range = format_optional_duration(self.backtest_start, self.backtest_end);
        let iterations = self.iteration.separate_with_underscores();
        let events = total_events.separate_with_underscores();
        let num_orders = total_orders.separate_with_underscores();
        let num_positions = total_positions.separate_with_underscores();

        log_info!("=================================================================", color = LogColor::Cyan);
        log_info!(" BACKTEST POST-RUN", color = LogColor::Cyan);
        log_info!("=================================================================", color = LogColor::Cyan);
        log::info!("Run config ID:  {config_id}");
        log::info!("Run ID:         {id}");
        log::info!("Run started:    {started}");
        log::info!("Run finished:   {finished}");
        log::info!("Elapsed time:   {elapsed}");
        log::info!("Backtest start: {bt_start}");
        log::info!("Backtest end:   {bt_end}");
        log::info!("Backtest range: {bt_range}");
        log::info!("Iterations: {iterations}");
        log::info!("Total events: {events}");
        log::info!("Total orders: {num_orders}");
        log::info!("Total positions: {num_positions}");

        let skipped = self.skipped_precision_mismatch();
        if skipped > 0 && !self.precision_skip_warned.replace(true) {
            log::warn!(
                "Skipped {skipped} market data events due to precision mismatches; \
                 see BacktestResult.summary[\"{SKIPPED_PRECISION_MISMATCH}\"]"
            );
        }

        if self.config.run_analysis {
            let analyzer = self.kernel.portfolio.borrow().try_analyzer().map_err(|e| {
                anyhow::anyhow!(
                    "Backtest completed, but portfolio analysis failed. Disable run_analysis to skip post-run analysis. {e:#}"
                )
            })?;
            log_portfolio_performance(&analyzer);
        }

        Ok(())
    }

    fn total_positions_with_snapshots(cache: &Cache, cached_positions_count: usize) -> usize {
        cached_positions_count + cache.position_snapshots(None, None).len()
    }

    /// Registers a data client for the given `client_id` if one does not already exist.
    pub fn add_data_client_if_not_exists(&mut self, client_id: ClientId) {
        if self
            .kernel
            .data_engine
            .borrow()
            .registered_clients()
            .contains(&client_id)
        {
            return;
        }

        let venue = Venue::from(client_id.as_str());
        let backtest_client = BacktestDataClient::new(client_id, venue, self.kernel.cache.clone());
        let data_client_adapter = DataClientAdapter::new(
            backtest_client.client_id,
            None,
            false,
            false,
            Box::new(backtest_client),
        );

        self.kernel
            .data_engine
            .borrow_mut()
            .register_client(data_client_adapter, None);
    }

    /// Registers a market data client for the given `venue` if one does not already exist.
    pub fn add_market_data_client_if_not_exists(&mut self, venue: Venue) {
        let client_id = ClientId::from(venue.as_str());

        if !self
            .kernel
            .data_engine
            .borrow()
            .registered_clients()
            .contains(&client_id)
        {
            let backtest_client =
                BacktestDataClient::new(client_id, venue, self.kernel.cache.clone());
            let data_client_adapter = DataClientAdapter::new(
                client_id,
                Some(venue),
                false,
                false,
                Box::new(backtest_client),
            );
            self.kernel
                .data_engine
                .borrow_mut()
                .register_client(data_client_adapter, Some(venue));
        }
    }
}

#[cfg(feature = "streaming")]
enum ReplayMode {
    OneShot,
    Streaming,
}

enum PendingDepth {
    Unconfirmed,
    Queued,
}

#[cfg_attr(feature = "streaming", derive(Clone))]
#[derive(Default)]
pub(crate) struct ReplayDataMetadata {
    has_data: AHashSet<InstrumentId>,
    status_only: AHashSet<InstrumentId>,
    has_book_data: AHashSet<InstrumentId>,
    queued_books: AHashSet<InstrumentId>,
    len: usize,
    stream_count: usize,
    ts_first: Option<UnixNanos>,
    ts_last: Option<UnixNanos>,
    unsorted: bool,
}

struct InitialInstrument {
    definition: InstrumentAny,
    venue_registered: bool,
}

#[derive(Clone, Copy, Debug)]
struct ResultCounts {
    events: usize,
    orders: usize,
    positions: usize,
    position_snapshots: usize,
}

#[derive(Debug)]
struct ClockSnapshot {
    clock: Rc<RefCell<dyn Clock>>,
    components: Rc<[Rc<RefCell<dyn Clock>>]>,
}

impl ClockSnapshot {
    fn iter(&self) -> impl Iterator<Item = &Rc<RefCell<dyn Clock>>> {
        std::iter::once(&self.clock).chain(self.components.iter())
    }
}

enum TerminalRunError {
    Liquidation(String),
    CatalogRead(String),
    CatalogOutputSeal(String),
}

impl Display for TerminalRunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (Self::Liquidation(message)
        | Self::CatalogRead(message)
        | Self::CatalogOutputSeal(message)) = self;
        f.write_str(message)
    }
}

fn is_catalog_read_timeout(error: &anyhow::Error) -> bool {
    #[cfg(feature = "streaming")]
    {
        error.is::<CatalogReadTimeout>()
    }

    #[cfg(not(feature = "streaming"))]
    {
        let _ = error;
        false
    }
}

fn format_optional_nanos(nanos: Option<UnixNanos>) -> String {
    nanos.map_or("None".to_string(), unix_nanos_to_iso8601)
}

fn format_optional_uuid(uuid: Option<&UUID4>) -> String {
    uuid.map_or("None".to_string(), ToString::to_string)
}

fn event_count_as_usize(event_count: u64) -> usize {
    usize::try_from(event_count).expect("execution event count fits usize")
}

fn format_optional_duration(start: Option<UnixNanos>, end: Option<UnixNanos>) -> String {
    match (start, end) {
        (Some(s), Some(e)) => {
            let delta = s.to_datetime_utc().duration_until(e.to_datetime_utc());
            let days = delta.as_hours().abs() / 24;
            let hours = delta.as_hours().abs() % 24;
            let minutes = delta.as_mins().abs() % 60;
            let seconds = delta.as_secs().abs() % 60;
            let micros = delta.subsec_nanos().unsigned_abs() / 1_000;
            format!("{days} days {hours:02}:{minutes:02}:{seconds:02}.{micros:06}")
        }
        _ => "None".to_string(),
    }
}

#[rustfmt::skip]
fn log_portfolio_performance(analyzer: &PortfolioAnalyzer) {
    log_info!("=================================================================", color = LogColor::Cyan);
    log_info!(" PORTFOLIO PERFORMANCE", color = LogColor::Cyan);
    log_info!("=================================================================", color = LogColor::Cyan);

    for currency in analyzer.currencies() {
        log::info!(" PnL Statistics ({})", currency.code);
        log_info!("-----------------------------------------------------------------", color = LogColor::Cyan);

        if let Ok(pnl_lines) = analyzer.get_stats_pnls_formatted(Some(currency), None) {
            for line in &pnl_lines {
                log::info!("{line}");
            }
        }

        log_info!("-----------------------------------------------------------------", color = LogColor::Cyan);
    }

    log::info!(" Returns Statistics");
    log_info!("-----------------------------------------------------------------", color = LogColor::Cyan);

    for line in &analyzer.get_stats_returns_formatted() {
        log::info!("{line}");
    }
    log_info!("-----------------------------------------------------------------", color = LogColor::Cyan);

    log::info!(" General Statistics");
    log_info!("-----------------------------------------------------------------", color = LogColor::Cyan);

    for line in &analyzer.get_stats_general_formatted() {
        log::info!("{line}");
    }
    log_info!("-----------------------------------------------------------------", color = LogColor::Cyan);
}

fn observation_time(data: DataRef<'_>) -> Option<UnixNanos> {
    match data {
        DataRef::BookDepth(depth) => Some(depth.ts_event),
        DataRef::InstrumentStatus(status) => Some(status.ts_event),
        DataRef::Quote(quote) => Some(quote.ts_event),
        DataRef::Trade(trade) => Some(trade.ts_event),
        DataRef::Bar(bar) => Some(bar.ts_event),
        DataRef::InstrumentClose(close) => Some(close.ts_event),
        _ => None,
    }
}

// Validate before registering a batch and again before dispatch. Direct engine
// callers can preload data before installing a scheduled strategy route.
fn validate_scheduled_observation(item: DataRef<'_>, event: UnixNanos) -> anyhow::Result<()> {
    match item {
        DataRef::InstrumentClose(close) => {
            anyhow::ensure!(
                close.close_type == InstrumentCloseType::EndOfSession,
                "scheduled replay requires settlement and expiry in the financial schedule"
            );
            anyhow::ensure!(!event.is_zero(), "missing session close event time");
        }
        DataRef::InstrumentStatus(_) => {
            anyhow::ensure!(!event.is_zero(), "missing status event time");
        }
        DataRef::BookDepth(_) => {
            anyhow::ensure!(!event.is_zero(), "missing depth event time");
        }
        DataRef::Bar(bar) => anyhow::ensure!(
            bar.bar_type.is_externally_aggregated(),
            "scheduled replay requires external bars"
        ),
        _ => {}
    }
    anyhow::ensure!(
        event <= item.ts_init(),
        "scheduled observation precedes its event time"
    );
    Ok(())
}

fn is_defi(data: DataRef<'_>) -> bool {
    match data {
        DataRef::Instrument(_)
        | DataRef::BookDelta(_)
        | DataRef::BookDeltas(_)
        | DataRef::BookDepth(_)
        | DataRef::Quote(_)
        | DataRef::Trade(_)
        | DataRef::Bar(_)
        | DataRef::MarkPrice(_)
        | DataRef::IndexPrice(_)
        | DataRef::FundingRate(_)
        | DataRef::OptionGreeks(_)
        | DataRef::InstrumentStatus(_)
        | DataRef::InstrumentClose(_)
        | DataRef::Custom(_) => false,
        #[cfg(feature = "defi")]
        DataRef::Defi(_) => true,
        #[cfg(not(feature = "defi"))]
        #[allow(
            unreachable_patterns,
            reason = "DeFi variants can exist without this crate's defi feature"
        )]
        _ => true,
    }
}

fn is_index_reference(data: DataRef<'_>) -> bool {
    matches!(data, DataRef::IndexPrice(_))
        || matches!(data, DataRef::Bar(bar) if bar.bar_type.spec().price_type == PriceType::Index)
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc};

    use indexmap::IndexMap;
    use nautilus_common::{
        actor::{
            Actor, DataActor, DataActorCore,
            data_actor::DataActorConfig,
            registry::{
                ActorEntry, DetachedCallback, register_actor, reserve_actor_detached,
                try_get_actor_unchecked,
            },
        },
        component::{register_component_actor, reset_component},
        enums::Environment,
        messages::{
            data::{DataCommand, UnsubscribeCommand, UnsubscribeQuotes},
            execution::{
                BatchModifyOrders, CancelAllOrders, ModifyOrder, QueryAccount, SubmitOrder,
                TradingCommand,
            },
            system::ShutdownSystem,
        },
        msgbus::{
            self, MessagingSwitchboard, ShareableMessageHandler, TypedHandler, TypedIntoHandler,
            stubs::{TypedIntoMessageSavingHandler, get_typed_into_message_saving_handler},
            switchboard::{get_event_order_topic, get_quotes_topic},
        },
        nautilus_actor,
        runner::{DataCommandSender, TradingCommandMessage, TradingCommandSender},
    };
    #[cfg(feature = "streaming")]
    use nautilus_execution::matching_engine::config::OrderPriorityResetPolicy;
    #[cfg(feature = "python")]
    use nautilus_execution::python::fill::pyobject_to_fill_model_handle;
    use nautilus_execution::{
        engine::{SnapshotAnchorer, stubs::StubExecutionClient},
        models::{
            fee::{FeeModelAny, MakerTakerFeeModel},
            fill::{DefaultFillModel, FillModel, FillModelAny},
            latency::{LatencyModelHandle, StaticLatencyModel},
        },
    };
    #[cfg(feature = "streaming")]
    use nautilus_model::data::stubs::quote_ethusdt_binance;
    #[cfg(feature = "defi")]
    use nautilus_model::{
        accounts::{AccountAny, MarginAccount},
        events::AccountState,
        types::{AccountBalance, MarginBalance},
    };
    use nautilus_model::{
        data::{
            Bar, BarSpecification, BarType, Data, IndexPriceUpdate, InstrumentClose,
            InstrumentStatus, QuoteTick,
        },
        enums::{
            AccountType, AssetClass, BarAggregation, BookType, ContingencyType,
            InstrumentCloseType, LiquiditySide, MarketStatus, MarketStatusAction, OmsType,
            OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce, TriggerType,
        },
        events::{OrderEventAny, order::spec::OrderUpdatedSpec},
        identifiers::{
            AccountId, ActorId, ClientId, ClientOrderId, ExecAlgorithmId, OrderListId, PositionId,
            StrategyId, Symbol, TraderId, Venue, VenueOrderId,
        },
        instruments::{
            BinaryOption, CryptoPerpetual, Instrument, InstrumentAny,
            stubs::{binary_option, crypto_perpetual_ethusdt},
        },
        orders::{
            Order, OrderAny, OrderTestBuilder,
            stubs::{OrderFilledTestBuilder, TestOrderEventStubs},
        },
        types::{Currency, Money, Price, Quantity},
    };
    use nautilus_portfolio::bond::BondMark;
    use nautilus_system::{Controller, KernelEventStore, RegisteredComponents, trader::Trader};
    use nautilus_testkit::{
        cache::TestCacheDatabaseControl,
        components::{StateActor, StateStrategy},
    };
    #[cfg(feature = "python")]
    use nautilus_trading::python::strategy::PyStrategy;
    use nautilus_trading::{
        algorithm::{ExecutionAlgorithmConfig, ExecutionAlgorithmCore},
        nautilus_execution_algorithm, nautilus_strategy,
        strategy::{config::StrategyConfig, core::StrategyCore},
    };
    #[cfg(feature = "python")]
    use pyo3::{ffi::c_str, prelude::*, types::PyDict};
    use rstest::*;
    #[cfg(feature = "python")]
    use rust_decimal::Decimal;
    use ustr::Ustr;

    use super::*;
    use crate::modules::{
        AccountAdjustmentOutcome, ExchangeContext, SimulationModule, SimulationModuleHandle,
        SimulationModuleResult,
    };
    #[cfg(feature = "python")]
    use crate::python::engine::PyBacktestEngine;
    #[cfg(feature = "streaming")]
    use crate::{
        config::{BacktestRunConfig, BacktestVenueConfig},
        node::BacktestNode,
    };

    #[derive(Debug)]
    struct BacktestReplayKernelEventStore {
        fail_restore: bool,
        replay: bool,
    }

    impl KernelEventStore for BacktestReplayKernelEventStore {
        fn restore_parent_cache(
            &mut self,
            _instance_id: UUID4,
            _cache: &mut Cache,
        ) -> anyhow::Result<()> {
            if self.fail_restore {
                anyhow::bail!("replay restore failed");
            }

            Ok(())
        }

        fn open(
            &mut self,
            _instance_id: UUID4,
            _components: &RegisteredComponents,
            _environment: Environment,
        ) -> anyhow::Result<()> {
            anyhow::ensure!(self.replay, "live store open failed");
            Ok(())
        }

        fn snapshot_anchorer(&self) -> Option<SnapshotAnchorer> {
            None
        }

        fn seal(&mut self, _ts_init: UnixNanos) {}

        fn run_id(&self) -> Option<&str> {
            Some("replay-child")
        }

        fn parent_run_id(&self) -> Option<&str> {
            Some("seed-run")
        }

        fn is_event_store_replay_configured(&self) -> bool {
            self.replay
        }

        fn is_halted(&self) -> bool {
            false
        }
    }

    #[derive(Debug)]
    struct TestStrategy {
        core: StrategyCore,
    }

    impl TestStrategy {
        fn new(config: StrategyConfig) -> Self {
            Self {
                core: StrategyCore::new(config),
            }
        }
    }

    impl DataActor for TestStrategy {
        fn on_stop(&mut self) -> anyhow::Result<()> {
            let _ = self.order().generate_client_order_id();
            Ok(())
        }
    }

    nautilus_strategy!(TestStrategy);

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ClockCreation {
        Start,
        Quote,
        Timer,
    }

    type ClockEvents = Rc<RefCell<Vec<(u8, &'static str, u64)>>>;

    #[derive(Debug)]
    struct DynamicClockActor {
        core: DataActorCore,
        events: ClockEvents,
        trader: Rc<RefCell<Trader>>,
        instrument_id: InstrumentId,
        creation: ClockCreation,
        generation: u8,
    }

    impl DataActor for DynamicClockActor {
        fn on_start(&mut self) -> anyhow::Result<()> {
            self.subscribe_quotes(self.instrument_id, None, None);
            let now = self.clock().timestamp_ns().as_u64();

            if self.generation == 0 {
                match self.creation {
                    ClockCreation::Start => self.spawn(1)?,
                    ClockCreation::Quote => {}
                    ClockCreation::Timer => {
                        self.clock().set_time_alert_ns(
                            "create-clock-actor",
                            UnixNanos::from(120),
                            None,
                            Some(false),
                        )?;
                    }
                }
            } else {
                self.events
                    .borrow_mut()
                    .push((self.generation, "start", now));
                let timer_name = format!("dynamic-clock-{}", self.generation);

                let deadline = if self.generation == 1 { now + 20 } else { now };
                self.clock().set_time_alert_ns(
                    &timer_name,
                    UnixNanos::from(deadline),
                    None,
                    Some(false),
                )?;
            }

            Ok(())
        }

        fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
            if self.generation == 0 && self.creation == ClockCreation::Quote && quote.ts_init == 110
            {
                self.spawn(1)?;
            }

            if self.generation == 1 && quote.ts_init == 160 {
                self.events.borrow_mut().push((
                    self.generation,
                    "quote",
                    self.clock().timestamp_ns().as_u64(),
                ));
            }

            Ok(())
        }

        fn on_time_event(&mut self, _event: &TimeEvent) -> anyhow::Result<()> {
            if self.generation == 0 {
                self.spawn(1)?;
            } else {
                self.events.borrow_mut().push((
                    self.generation,
                    "timer",
                    self.clock().timestamp_ns().as_u64(),
                ));

                if self.generation == 1 {
                    self.spawn(2)?;
                }
            }

            Ok(())
        }

        fn on_stop(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
    }

    impl DynamicClockActor {
        fn spawn(&self, generation: u8) -> anyhow::Result<()> {
            let actor_id = ActorId::from(format!("DynamicClock-{generation}"));

            let actor = Self {
                core: DataActorCore::new(DataActorConfig {
                    actor_id: Some(actor_id),
                    ..Default::default()
                }),
                events: self.events.clone(),
                trader: self.trader.clone(),
                instrument_id: self.instrument_id,
                creation: self.creation,
                generation,
            };

            Controller::new(self.trader.clone(), None).create_actor(actor, true)?;
            Ok(())
        }
    }

    nautilus_actor!(DynamicClockActor);

    #[rstest]
    #[case::incomplete(None, None, false, false, false, CanonicalRunOutcome::Incomplete)]
    #[case::incomplete_before_stop(None, None, false, true, true, CanonicalRunOutcome::Incomplete)]
    #[case::funding_failure(
        None,
        Some("funding failed"),
        false,
        false,
        false,
        CanonicalRunOutcome::Failed
    )]
    #[case::balance_failure(None, None, true, false, false, CanonicalRunOutcome::Failed)]
    #[case::completed(
        Some(UnixNanos::from(10)),
        None,
        false,
        false,
        false,
        CanonicalRunOutcome::Completed
    )]
    #[case::force_stopped(
        Some(UnixNanos::from(10)),
        None,
        false,
        true,
        false,
        CanonicalRunOutcome::Stopped
    )]
    #[case::shutdown(
        Some(UnixNanos::from(10)),
        None,
        false,
        false,
        true,
        CanonicalRunOutcome::Stopped
    )]
    #[case::failure_before_stop(
        Some(UnixNanos::from(10)),
        Some("funding failed"),
        false,
        true,
        true,
        CanonicalRunOutcome::Failed
    )]
    fn test_canonical_run_outcome_precedence(
        #[case] finished: Option<UnixNanos>,
        #[case] funding_error: Option<&str>,
        #[case] balance_error: bool,
        #[case] force_stop: bool,
        #[case] shutdown: bool,
        #[case] expected: CanonicalRunOutcome,
    ) {
        let mut engine = create_engine();
        engine.run_finished = finished;
        engine.funding_error = funding_error.map(str::to_string);
        engine.force_stop = force_stop;
        engine.kernel.shutdown_flag().set(shutdown);

        assert_eq!(engine.canonical_run_outcome(balance_error), expected);
    }

    #[rstest]
    #[case::future(false, "missing-future-close", "incomplete")]
    #[case::invalid_option(true, "failed", "failed")]
    fn test_moex_unresolved_expiration_in_result(
        #[case] invalid_option: bool,
        #[case] reason: &str,
        #[case] outcome: &str,
    ) {
        use nautilus_model::{
            enums::SettlementType,
            instruments::stubs::{futures_contract_es, option_contract_appl},
        };

        let instrument = if invalid_option {
            let mut option = option_contract_appl();
            option.id = InstrumentId::from("SiM8C-SPBOPT.MOEX");
            option.underlying_instrument_id = Some(option.id);
            option.settlement_type = Some(SettlementType::Cash);
            option.activation_ns = 0.into();
            option.expiration_ns = 10.into();
            InstrumentAny::OptionContract(option)
        } else {
            let mut future = futures_contract_es(Some(0.into()), Some(10.into()));
            future.id = InstrumentId::from("SiM8-SPBFUT.MOEX");
            InstrumentAny::FuturesContract(future)
        };
        let id = instrument.id();
        let mut engine = engine_with_quoted_instrument(&instrument);
        let order = OrderTestBuilder::new(OrderType::Market)
            .instrument_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(1))
            .build();
        let OrderEventAny::Filled(fill) = OrderFilledTestBuilder::new(&order, &instrument).build()
        else {
            unreachable!();
        };
        let position = Position::new(&instrument, fill);
        engine
            .kernel
            .cache
            .borrow_mut()
            .add_position_without_order(&position, OmsType::Netting)
            .unwrap();
        let key = format!("settlement.unresolved.{id}");
        assert!(!engine.get_result().summary.contains_key(&key));
        let quote = |ts: u64| {
            Data::Quote(QuoteTick::new(
                id,
                Price::from("99.00"),
                Price::from("100.00"),
                Quantity::from(1),
                Quantity::from(1),
                1.into(),
                ts.into(),
            ))
        };
        engine
            .add_data(vec![quote(1), quote(10)], None, true, true)
            .unwrap();
        engine.run(None, None, None, false).unwrap();
        assert_eq!(engine.get_result().summary[&key], reason);
        let canonical = engine.get_canonical_result().unwrap();
        assert_eq!(canonical.as_value()["run"]["outcome"], outcome);
        assert_eq!(canonical.as_value()["summary"][&key], reason);
        engine.reset().unwrap();
        assert!(!engine.get_result().summary.contains_key(&key));
    }

    #[rstest]
    fn test_shutdown_reason_is_excluded_from_canonical_summary() {
        let engine = create_engine();
        let reason = "Traceback from /machine-specific/strategy.py";

        let command = ShutdownSystem::new(
            engine.trader_id(),
            "TestComponent".into(),
            Some(reason.to_string()),
            UUID4::new(),
            UnixNanos::from(1),
            None,
        );

        let topic = MessagingSwitchboard::shutdown_system_topic();
        msgbus::publish_any(topic, command.as_any());

        let result = engine.get_result();
        let canonical = engine.get_canonical_result().unwrap();
        assert_eq!(result.summary[SHUTDOWN_REASON], reason);
        assert_eq!(canonical.as_value()["summary"].get(SHUTDOWN_REASON), None);
    }

    #[rstest]
    fn test_replay_observer_reads_processed_rows_across_reset(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let mut engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let instrument_id = crypto_perpetual_ethusdt.id();
        let data_engine = Rc::clone(&engine.kernel.data_engine);
        let observed = Rc::new(RefCell::new(Vec::new()));
        let quotes = Rc::clone(&observed);

        engine.set_replay_observer(Some(Box::new(move || {
            let engine = data_engine.borrow();
            let quote = *engine.cache().borrow().quote(&instrument_id).unwrap();
            quotes.borrow_mut().push(quote);
        })));

        let expected = [
            (110_u64, "1000.00", "1001.00"),
            (110, "1002.00", "1003.00"),
            (120, "1004.00", "1005.00"),
        ]
        .map(|(time, bid, ask)| {
            QuoteTick::new(
                instrument_id,
                Price::from(bid),
                Price::from(ask),
                Quantity::from("1.000"),
                Quantity::from("2.000"),
                time.into(),
                time.into(),
            )
        });

        let data = expected.map(Data::Quote).into();
        engine.add_data(data, None, true, true).unwrap();

        engine.run(None, None, None, false).unwrap();
        assert_eq!(observed.borrow().as_slice(), expected);

        engine.reset().unwrap();
        engine.run(None, None, None, false).unwrap();
        assert_eq!(observed.borrow().as_slice(), expected.repeat(2));

        engine.set_replay_observer(None);
        engine.reset().unwrap();
        engine.run(None, None, None, false).unwrap();
        assert_eq!(observed.borrow().as_slice(), expected.repeat(2));
    }

    #[rstest]
    fn test_dispose_releases_replay_observer() {
        let mut engine = create_engine();
        let observations = Rc::new(Cell::new(0));
        let captured = Rc::clone(&observations);
        engine.set_replay_observer(Some(Box::new(move || captured.set(captured.get() + 1))));

        engine.dispose();

        assert_eq!(Rc::strong_count(&observations), 1);
    }

    #[rstest]
    #[case::startup(ClockCreation::Start, false, 100)]
    #[case::quote(ClockCreation::Quote, false, 110)]
    #[case::timer(ClockCreation::Timer, false, 120)]
    #[case::tail(ClockCreation::Timer, true, 120)]
    fn test_dynamic_component_clocks_preserve_replay_order(
        #[case] creation: ClockCreation,
        #[case] tail: bool,
        #[case] creation_ns: u64,
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let mut engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let instrument_id = crypto_perpetual_ethusdt.id();
        let events = Rc::new(RefCell::new(Vec::new()));
        engine
            .add_actor(DynamicClockActor {
                core: DataActorCore::new(DataActorConfig {
                    actor_id: Some(ActorId::from("DynamicClock-0")),
                    ..Default::default()
                }),
                events: events.clone(),
                trader: engine.kernel.trader.clone(),
                instrument_id,
                creation,
                generation: 0,
            })
            .unwrap();

        let quotes = if tail {
            vec![110_u64]
        } else {
            vec![110_u64, 160]
        };

        let data = quotes
            .into_iter()
            .map(|timestamp| {
                let ts = UnixNanos::from(timestamp);
                Data::Quote(QuoteTick::new(
                    instrument_id,
                    Price::from("1000.00"),
                    Price::from("1001.00"),
                    Quantity::from("1.000"),
                    Quantity::from("2.000"),
                    ts,
                    ts,
                ))
            })
            .collect();

        engine.add_data(data, None, true, true).unwrap();

        engine
            .run(
                Some(UnixNanos::from(100)),
                Some(UnixNanos::from(200)),
                None,
                !tail,
            )
            .unwrap();

        let mut expected = vec![
            (1, "start", creation_ns),
            (1, "timer", creation_ns + 20),
            (2, "start", creation_ns + 20),
            (2, "timer", creation_ns + 20),
        ];

        if !tail {
            expected.push((1, "quote", 160));
        }

        assert_eq!(*events.borrow(), expected);
        let clocks = engine.kernel.trader.borrow().get_component_clocks();
        assert_eq!(clocks.len(), 3);

        for clock in clocks {
            let expected_ns = if tail { creation_ns + 20 } else { 160 };
            assert_eq!(clock.borrow().timestamp_ns().as_u64(), expected_ns);
        }

        engine.dispose();
    }

    // How the canceled order's submit and acceptance events come to be deferred
    #[derive(Clone, Copy, Debug)]
    enum DeferredAcceptance {
        // Limit order submitted earlier in the canceling handler
        Initialized,
        // Emulated stop-limit order released by the quote being handled
        Released,
        // OCO sibling of a leg submitted earlier in the canceling handler
        OcoSibling,
        // Take-profit and stop-loss parked by the venue until the bracket entry fills
        BracketChildren,
    }

    // Cancels a resting order while its submit and acceptance events are deferred
    #[derive(Debug)]
    struct DeferredAcceptanceCancelStrategy {
        core: StrategyCore,
        instrument_id: InstrumentId,
        scenario: DeferredAcceptance,
        cancel_all: bool,
        quote_count: usize,
        target: Option<ClientOrderId>,
    }

    impl DeferredAcceptanceCancelStrategy {
        const STRATEGY_ID: &str = "DEFERRED-CANCEL-001";

        fn new(
            instrument_id: InstrumentId,
            scenario: DeferredAcceptance,
            cancel_all: bool,
        ) -> Self {
            Self {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(StrategyId::from(Self::STRATEGY_ID)),
                    ..Default::default()
                }),
                instrument_id,
                scenario,
                cancel_all,
                quote_count: 0,
                target: None,
            }
        }

        fn oco_leg(
            &self,
            client_order_id: &str,
            sibling_id: &str,
            side: OrderSide,
            price: &str,
        ) -> OrderAny {
            OrderTestBuilder::new(OrderType::Limit)
                .trader_id(self.trader_id().unwrap())
                .strategy_id(StrategyId::from(Self::STRATEGY_ID))
                .instrument_id(self.instrument_id)
                .client_order_id(ClientOrderId::from(client_order_id))
                .side(side)
                .quantity(Quantity::from("1.000"))
                .price(Price::from(price))
                .contingency_type(ContingencyType::Oco)
                .linked_order_ids(vec![ClientOrderId::from(sibling_id)])
                .build()
        }

        fn submit(&mut self) -> anyhow::Result<()> {
            let instrument_id = self.instrument_id;
            let quantity = Quantity::from("1.000");
            let price = Price::from("900.00");

            match self.scenario {
                DeferredAcceptance::Initialized => {
                    let order = self
                        .order()
                        .limit()
                        .instrument_id(instrument_id)
                        .order_side(OrderSide::Buy)
                        .quantity(quantity)
                        .price(price)
                        .call();
                    self.target = Some(order.client_order_id());
                    self.submit_order(order, None, None, None)
                }
                DeferredAcceptance::Released => {
                    let order = self
                        .order()
                        .stop_limit()
                        .instrument_id(instrument_id)
                        .order_side(OrderSide::Buy)
                        .quantity(quantity)
                        .price(price)
                        .trigger_price(Price::from("1002.00"))
                        .emulation_trigger(TriggerType::Default)
                        .call();
                    self.target = Some(order.client_order_id());
                    self.submit_order(order, None, None, None)
                }
                DeferredAcceptance::OcoSibling => {
                    let leg = self.oco_leg("O-OCO-A", "O-OCO-B", OrderSide::Buy, "900.00");
                    let sibling = self.oco_leg("O-OCO-B", "O-OCO-A", OrderSide::Sell, "1100.00");
                    self.target = Some(leg.client_order_id());
                    self.submit_order_list(vec![leg, sibling], None, None, None)
                }
                DeferredAcceptance::BracketChildren => {
                    let orders = self
                        .order()
                        .bracket()
                        .instrument_id(instrument_id)
                        .order_side(OrderSide::Buy)
                        .quantity(quantity)
                        .entry_order_type(OrderType::Limit)
                        .entry_price(price)
                        .tp_price(Price::from("1100.00"))
                        .sl_trigger_price(Price::from("800.00"))
                        .call();
                    self.target = Some(orders[0].client_order_id());
                    self.submit_order_list(orders, None, None, None)
                }
            }
        }
    }

    impl DataActor for DeferredAcceptanceCancelStrategy {
        fn on_start(&mut self) -> anyhow::Result<()> {
            self.subscribe_quotes(self.instrument_id, None, None);
            Ok(())
        }

        fn on_quote(&mut self, _quote: &QuoteTick) -> anyhow::Result<()> {
            self.quote_count += 1;

            if self.quote_count == 1 {
                self.submit()?;
            }

            // The second quote triggers and releases the emulated order before this handler
            let cancel_quote = match self.scenario {
                DeferredAcceptance::Released => 2,
                DeferredAcceptance::Initialized
                | DeferredAcceptance::OcoSibling
                | DeferredAcceptance::BracketChildren => 1,
            };

            if self.quote_count != cancel_quote {
                return Ok(());
            }

            if self.cancel_all {
                self.cancel_all_orders(self.instrument_id, None, None, true, None)
            } else {
                self.cancel_order(self.target.unwrap(), None, None)
            }
        }
    }

    nautilus_strategy!(DeferredAcceptanceCancelStrategy);

    #[derive(Default)]
    struct TestSimulationModule {
        fail_diagnostics: Cell<bool>,
        process_count: Rc<Cell<u32>>,
        callback_trace: Rc<RefCell<Vec<String>>>,
    }

    impl SimulationModule for TestSimulationModule {
        fn pre_process(&self, _data: &Data) -> anyhow::Result<()> {
            Ok(())
        }

        fn process(
            &self,
            _ts_now: UnixNanos,
            ctx: &ExchangeContext,
        ) -> anyhow::Result<SimulationModuleResult> {
            self.process_count.set(self.process_count.get() + 1);
            let venue = ctx.venue;
            queue_turn_callback(&self.callback_trace, move || venue.to_string());
            Ok(SimulationModuleResult::NotReady)
        }

        fn acknowledge(&self, _outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
            Ok(())
        }

        fn log_diagnostics(&self) -> anyhow::Result<()> {
            if self.fail_diagnostics.replace(false) {
                anyhow::bail!("Diagnostics failed");
            }

            queue_turn_callback(&self.callback_trace, || "delivered".to_string());
            self.callback_trace
                .borrow_mut()
                .push("published".to_string());
            Ok(())
        }

        fn reset(&self) -> anyhow::Result<()> {
            Ok(())
        }
    }

    fn create_engine() -> BacktestEngine {
        create_engine_with_modules(Vec::new())
    }

    fn create_engine_with_modules(modules: Vec<SimulationModuleHandle>) -> BacktestEngine {
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue_config = SimulatedVenueConfig::builder()
            .venue(Venue::from("BINANCE"))
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("1_000_000 USDT")])
            .modules(modules)
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        engine.add_venue(venue_config).unwrap();
        engine
    }

    #[cfg(feature = "streaming")]
    #[rstest]
    fn test_restore_replay_data_removes_added_streams(quote_ethusdt_binance: QuoteTick) {
        let mut engine = create_engine();
        let original = quote_ethusdt_binance;
        let mut added = original;
        added.ts_init += DurationNanos::new(1);
        engine
            .add_data(vec![Data::Quote(original)], None, false, true)
            .unwrap();
        let checkpoint = engine.checkpoint_replay_data();
        engine
            .add_data(vec![Data::Quote(added)], None, false, true)
            .unwrap();

        engine.restore_replay_data(checkpoint);

        assert_eq!(engine.data_iterator.next(), Some(Data::Quote(original)));
        assert_eq!(engine.data_iterator.next(), None);
    }

    fn create_immediate_engine(instrument: &CryptoPerpetual) -> BacktestEngine {
        create_engine_with_message_queue(instrument, false)
    }

    fn create_engine_with_message_queue(
        instrument: &CryptoPerpetual,
        use_message_queue: bool,
    ) -> BacktestEngine {
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue_config = SimulatedVenueConfig::builder()
            .venue(instrument.id().venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("1_000_000 USDT")])
            .use_message_queue(use_message_queue)
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        engine.add_venue(venue_config).unwrap();
        engine
            .add_instrument(&InstrumentAny::CryptoPerpetual(instrument.clone()))
            .unwrap();
        engine
            .venues
            .get(&instrument.id().venue)
            .unwrap()
            .borrow_mut()
            .initialize_account();
        engine
    }

    fn create_engine_with_strategy(manage_stop: bool) -> (BacktestEngine, StrategyId) {
        let mut engine = create_engine();
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
        let strategy_id = StrategyId::from(if manage_stop {
            "MANAGED-STOP-001"
        } else {
            "IMMEDIATE-STOP-001"
        });
        engine.add_instrument(&instrument).unwrap();
        engine
            .add_strategy(TestStrategy::new(StrategyConfig {
                strategy_id: Some(strategy_id),
                manage_stop,
                ..Default::default()
            }))
            .unwrap();

        if manage_stop {
            let order = OrderTestBuilder::new(OrderType::Market)
                .trader_id(engine.trader_id())
                .strategy_id(strategy_id)
                .instrument_id(instrument.id())
                .side(OrderSide::Buy)
                .quantity(Quantity::from("1.000"))
                .build();
            let fill = OrderFilledTestBuilder::new(&order, &instrument).build();
            let OrderEventAny::Filled(fill) = fill else {
                unreachable!();
            };
            let position = Position::new(&instrument, fill);
            engine
                .kernel
                .cache
                .borrow_mut()
                .add_position_without_order(&position, OmsType::Netting)
                .unwrap();
        }

        (engine, strategy_id)
    }

    fn send_execution_command(command: TradingCommand) {
        msgbus::send_trading_command(MessagingSwitchboard::exec_engine_execute(), command);
    }

    const TURN_ACTOR_ID: &str = "TURN-ACTOR";
    const TURN_COMMAND_ENDPOINT: &str = "TurnCommand.execute";
    const TURN_FAILURE_TOPIC: &str = "turn.failure";

    #[derive(Debug)]
    struct TurnActor;

    impl Actor for TurnActor {
        fn id(&self) -> Ustr {
            Ustr::from(TURN_ACTOR_ID)
        }

        fn handle(&mut self, _msg: &dyn Any) {}

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    // Stands in for a queued author callback and records what it observes when delivered
    struct TurnCallback {
        observe: Option<Box<dyn FnOnce() -> String>>,
        trace: Rc<RefCell<Vec<String>>>,
    }

    impl DetachedCallback<TurnActor> for TurnCallback {
        type Invocation = Box<dyn FnOnce() -> String>;

        fn prepare(&mut self, _actor: &mut TurnActor, _current: bool) -> Option<Self::Invocation> {
            self.observe.take()
        }

        fn invoke(&mut self, observe: Self::Invocation, _is_current: impl Fn() -> bool) {
            self.trace.borrow_mut().push(observe());
        }
    }

    fn queue_turn_callback(
        trace: &Rc<RefCell<Vec<String>>>,
        observe: impl FnOnce() -> String + 'static,
    ) {
        reserve_actor_detached::<TurnActor, TurnCallback>(Ustr::from(TURN_ACTOR_ID), 0)
            .expect("callback admission")
            .commit(TurnCallback {
                observe: Some(Box::new(observe)),
                trace: trace.clone(),
            });
    }

    fn register_turn_actor_and_command(trace: &Rc<RefCell<Vec<String>>>) {
        register_actor(TurnActor);
        let trace = trace.clone();
        msgbus::register_trading_command_endpoint(
            TURN_COMMAND_ENDPOINT.into(),
            TypedIntoHandler::from(move |_: TradingCommand| {
                trace.borrow_mut().push("command".to_string());
            }),
        );
    }

    // Queues a trading command the way a synchronous subscriber does during an operation
    fn send_turn_command() {
        let command = TradingCommand::QueryAccount(QueryAccount::new(
            TraderId::from("TRADER-001"),
            None,
            AccountId::from("BINANCE-001"),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
            None,
        ));
        let message = TradingCommandMessage::new(TURN_COMMAND_ENDPOINT.into(), command);
        SyncTradingCommandSender.execute(message);
    }

    // For each order event publication, records it, sends a command, and queues a callback
    fn trace_order_events(
        engine: &BacktestEngine,
        strategy_id: StrategyId,
        trace: &Rc<RefCell<Vec<String>>>,
    ) {
        register_turn_actor_and_command(trace);
        let cache = engine.kernel.cache.clone();
        let trace = trace.clone();
        msgbus::subscribe_order_events(
            get_event_order_topic(strategy_id).into(),
            TypedHandler::from(move |event: &OrderEventAny| {
                let kind = format!("{:?}", event.event_type());
                trace.borrow_mut().push(format!("published {kind}"));
                send_turn_command();
                let cache = cache.clone();
                let client_order_id = event.client_order_id();
                queue_turn_callback(&trace, move || {
                    let status = cache.borrow().order(&client_order_id).unwrap().status();
                    format!("delivered {kind} with order {status}")
                });
            }),
            None,
        );
    }

    // Latches a callback dispatch failure from inside a subscriber or command handler
    fn latch_publication_failure() {
        msgbus::subscribe_any(
            TURN_FAILURE_TOPIC.into(),
            ShareableMessageHandler::from_any(|_: &dyn Any| panic!("simulated subscriber failure")),
            None,
        );
        let result =
            std::panic::catch_unwind(|| msgbus::publish_any(TURN_FAILURE_TOPIC.into(), &0));

        assert!(result.is_err());
        assert_eq!(
            actor::callback_failure(),
            Some(CallbackDispatchError::PublicationUnwound)
        );
    }

    fn limit_order(engine: &BacktestEngine, instrument: &CryptoPerpetual, id: &str) -> OrderAny {
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(engine.trader_id())
            .instrument_id(instrument.id)
            .client_order_id(ClientOrderId::from(id))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .price(Price::from("1001.00"))
            .build();
        engine
            .kernel
            .cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(ClientId::from("BINANCE")), false)
            .unwrap();
        order
    }

    fn submit_order(order: &OrderAny) {
        send_execution_command(TradingCommand::SubmitOrder(SubmitOrder::new(
            order.trader_id(),
            Some(ClientId::from("BINANCE")),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.init_event().clone(),
            order.exec_algorithm_id(),
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )));
    }

    #[rstest]
    fn test_buffered_order_events_deliver_callbacks_before_the_next_event(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let order = limit_order(&engine, &crypto_perpetual_ethusdt, "O-TURN-BUFFERED");
        let trace = Rc::new(RefCell::new(Vec::new()));
        trace_order_events(&engine, order.strategy_id(), &trace);

        submit_order(&order);
        engine.drain_command_queues().unwrap();

        assert_eq!(
            *trace.borrow(),
            [
                "published Submitted",
                "delivered Submitted with order SUBMITTED",
                "published Accepted",
                "delivered Accepted with order ACCEPTED",
                "command",
                "command",
            ]
        );
    }

    #[rstest]
    #[case::one_pass(1)]
    #[case::two_passes(CALLBACK_DRAIN_BUDGET + 1)]
    fn test_replay_row_delivers_callbacks_before_queued_commands(
        crypto_perpetual_ethusdt: CryptoPerpetual,
        #[case] callbacks: usize,
    ) {
        let mut engine = create_engine();
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt);
        engine.add_instrument(&instrument).unwrap();
        let trace = Rc::new(RefCell::new(Vec::new()));
        register_turn_actor_and_command(&trace);
        let observed = trace.clone();
        msgbus::subscribe_quotes(
            get_quotes_topic(instrument.id()).into(),
            TypedHandler::from(move |_: &QuoteTick| {
                observed.borrow_mut().push("published quote".to_string());
                send_turn_command();

                for _ in 0..callbacks {
                    queue_turn_callback(&observed, || "delivered quote".to_string());
                }
            }),
            None,
        );

        let quote = QuoteTick::new(
            instrument.id(),
            Price::from("1000.00"),
            Price::from("1001.00"),
            Quantity::from("1.000"),
            Quantity::from("1.000"),
            UnixNanos::from(1),
            UnixNanos::from(1),
        );

        engine
            .add_data(vec![Data::Quote(quote)], None, true, true)
            .unwrap();

        engine.run(None, None, None, false).unwrap();

        let mut expected = vec!["published quote"];
        expected.extend(vec!["delivered quote"; callbacks]);
        expected.push("command");
        assert_eq!(*trace.borrow(), expected);
    }

    // A marketable order is accepted and filled in the command pass.
    // An expiring order is accepted in the command pass and expired in the matching pass.
    #[rstest]
    #[case::marketable(
        false,
        &[
            "published Submitted",
            "delivered Submitted with order SUBMITTED",
            "command",
            "published Accepted",
            "published Filled",
            "delivered Accepted with order FILLED",
            "delivered Filled with order FILLED",
            "command",
            "command",
        ]
    )]
    #[case::expiring(
        true,
        &[
            "published Submitted",
            "delivered Submitted with order SUBMITTED",
            "command",
            "published Accepted",
            "delivered Accepted with order ACCEPTED",
            "command",
            "published Expired",
            "delivered Expired with order EXPIRED",
            "command",
        ]
    )]
    fn test_venue_passes_deliver_callbacks_before_queued_commands(
        crypto_perpetual_ethusdt: CryptoPerpetual,
        #[case] expiring: bool,
        #[case] expected: &[&str],
    ) {
        let engine = create_engine_with_message_queue(&crypto_perpetual_ethusdt, true);

        let quote = QuoteTick::new(
            crypto_perpetual_ethusdt.id,
            Price::from("1000.00"),
            Price::from("1001.00"),
            Quantity::from("1.000"),
            Quantity::from("1.000"),
            UnixNanos::default(),
            UnixNanos::default(),
        );

        msgbus::send_quote(
            format!(
                "SimulatedExchange.process_new_quote.{}",
                crypto_perpetual_ethusdt.id.venue
            )
            .into(),
            &quote,
        );

        let order = if expiring {
            let order = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(engine.trader_id())
                .instrument_id(crypto_perpetual_ethusdt.id)
                .client_order_id(ClientOrderId::from("O-TURN-EXPIRING"))
                .side(OrderSide::Buy)
                .quantity(Quantity::from("1.000"))
                .price(Price::from("999.00"))
                .time_in_force(TimeInForce::Gtd)
                .expire_time(UnixNanos::from(1))
                .build();
            engine
                .kernel
                .cache
                .borrow_mut()
                .add_order(order.clone(), None, Some(ClientId::from("BINANCE")), false)
                .unwrap();
            order
        } else {
            limit_order(&engine, &crypto_perpetual_ethusdt, "O-TURN-MARKETABLE")
        };

        let trace = Rc::new(RefCell::new(Vec::new()));
        trace_order_events(&engine, order.strategy_id(), &trace);

        submit_order(&order);
        engine
            .settle_venues(UnixNanos::from(1), SettlementScope::All)
            .unwrap();

        assert_eq!(*trace.borrow(), expected);
    }

    #[rstest]
    fn test_buffered_order_event_failure_stops_the_next_event(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let order = limit_order(&engine, &crypto_perpetual_ethusdt, "O-TURN-FAILURE");
        let published = Rc::new(RefCell::new(Vec::new()));
        let observed = published.clone();
        msgbus::subscribe_order_events(
            get_event_order_topic(order.strategy_id()).into(),
            TypedHandler::from(move |event: &OrderEventAny| {
                observed
                    .borrow_mut()
                    .push(format!("{:?}", event.event_type()));
                latch_publication_failure();
            }),
            None,
        );

        submit_order(&order);
        let error = engine.drain_command_queues().unwrap_err();
        let status = engine
            .kernel
            .cache
            .borrow()
            .order(&order.client_order_id())
            .unwrap()
            .status();
        actor::clear_callbacks().unwrap();

        assert_eq!(
            error.downcast_ref::<CallbackDispatchError>(),
            Some(&CallbackDispatchError::PublicationUnwound)
        );
        assert_eq!(*published.borrow(), ["Submitted"]);
        assert_eq!(status, OrderStatus::Submitted);
    }

    #[rstest]
    fn test_command_failure_stops_later_commands_and_buffered_events(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let order = limit_order(&engine, &crypto_perpetual_ethusdt, "O-TURN-COMMAND");
        let data_command_count = engine.kernel.data_engine.borrow().command_count();
        let dispatched = Rc::new(Cell::new(0));
        let count = dispatched.clone();
        msgbus::register_trading_command_endpoint(
            TURN_COMMAND_ENDPOINT.into(),
            TypedIntoHandler::from(move |_: TradingCommand| {
                count.set(count.get() + 1);
                latch_publication_failure();
            }),
        );

        submit_order(&order);
        send_turn_command();
        send_turn_command();
        SyncDataCommandSender.execute(DataCommand::Unsubscribe(UnsubscribeCommand::Quotes(
            UnsubscribeQuotes::new(
                crypto_perpetual_ethusdt.id,
                Some(ClientId::from("BINANCE")),
                None,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ),
        )));
        let error = engine.drain_command_queues().unwrap_err();
        let status = engine
            .kernel
            .cache
            .borrow()
            .order(&order.client_order_id())
            .unwrap()
            .status();
        let trading_queue_empty = trading_cmd_queue_is_empty();
        let data_queue_empty = data_cmd_queue_is_empty();
        clear_command_queues();
        actor::clear_callbacks().unwrap();

        assert_eq!(
            error.downcast_ref::<CallbackDispatchError>(),
            Some(&CallbackDispatchError::PublicationUnwound)
        );
        assert_eq!(dispatched.get(), 1);
        assert!(!trading_queue_empty);
        assert!(!data_queue_empty);
        assert_eq!(
            engine.kernel.data_engine.borrow().command_count(),
            data_command_count
        );
        assert_eq!(status, OrderStatus::Initialized);
    }

    #[rstest]
    fn test_abort_discards_buffered_order_events(crypto_perpetual_ethusdt: CryptoPerpetual) {
        let mut engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let order = limit_order(&engine, &crypto_perpetual_ethusdt, "O-TURN-ABORT");
        msgbus::register_trading_command_endpoint(
            TURN_COMMAND_ENDPOINT.into(),
            TypedIntoHandler::from(|_: TradingCommand| latch_publication_failure()),
        );

        submit_order(&order);
        send_turn_command();
        let error = engine.drain_command_queues().unwrap_err();
        engine.abort_run();
        let end_result = engine.end();
        let status = engine
            .kernel
            .cache
            .borrow()
            .order(&order.client_order_id())
            .unwrap()
            .status();

        assert_eq!(
            error.downcast_ref::<CallbackDispatchError>(),
            Some(&CallbackDispatchError::PublicationUnwound)
        );
        assert!(end_result.is_ok(), "{end_result:?}");
        assert_eq!(status, OrderStatus::Initialized);
    }

    #[rstest]
    #[case::l3_full(0, false)]
    #[case::l3_sweep(1, false)]
    #[case::l3_partial(2, false)]
    #[case::l1_full(0, true)]
    #[case::l1_partial(2, true)]
    fn moex_cash_schedule_strategy_bond_route_updates_native_cache_without_positions(
        #[case] mode: u8,
        #[case] l1: bool,
        #[values(false, true)] amend: bool,
        #[values(false, true)] batch: bool,
        #[values(None, Some("O-FILL"), Some("O-CANCEL"), Some("O-EXPIRE"), Some("LIST"))] implicit: Option<
            &'static str,
        >,
    ) {
        use nautilus_common::messages::execution::{
            BatchCancelOrders, BatchModifyOrders, CancelOrder, ModifyOrder, SubmitOrder,
            SubmitOrderList, TradingCommand, bond::BondCommandLane,
        };
        use nautilus_model::{
            data::{OrderBookDelta, order::BookOrder},
            enums::BookAction,
            financial::{
                DatedTerms, ExactMoney, FinancialScope, MarginRates, MoneyTerms,
                PublishedBondQuote, QuoteConvention, ReservedBondOrder, TermsBook,
            },
            identifiers::{OrderListId, Symbol, TradeId},
            instruments::Bond,
            orders::OrderList,
        };
        use rust_decimal::Decimal;

        use crate::modules::{
            bond_strategy_route::{
                BondExecutionCandidate, BondStrategyEvidence, BondSubmissionEvidence,
            },
            dated_bond_settlement::{DynamicBondSettlementModule, NativeBondExecution},
        };

        struct Evidence {
            book: TermsBook,
            quote: PublishedBondQuote,
            fee: ExactMoney,
            mode: u8,
            l1: bool,
        }
        impl BondStrategyEvidence for Evidence {
            fn limit_terms(
                &self,
                instrument: InstrumentId,
                price: Price,
                now: UnixNanos,
            ) -> anyhow::Result<(&TermsBook, PublishedBondQuote, ExactMoney)> {
                anyhow::ensure!(
                    instrument == self.quote.instrument
                        && now == self.quote.trade_at
                        && price.as_decimal() == self.quote.clean_percent,
                    "test limit terms unavailable"
                );
                let fee = ExactMoney {
                    amount_nanos: self.fee.amount_nanos * if self.mode == 0 { 1 } else { 2 },
                    ..self.fee
                };
                Ok((&self.book, self.quote.clone(), fee))
            }
            fn submission(
                &self,
                command: &SubmitOrder,
                now: UnixNanos,
            ) -> anyhow::Result<BondSubmissionEvidence> {
                let (_, quote, fee_bound) = self.limit_terms(
                    command.instrument_id,
                    command.order_init.price.unwrap(),
                    now,
                )?;
                Ok(BondSubmissionEvidence {
                    quote,
                    fee_bound,
                    source_sha256: "c".repeat(64),
                })
            }
            fn replacement(
                &self,
                _: &ReservedBondOrder,
                price: Price,
                _: Decimal,
                now: UnixNanos,
            ) -> anyhow::Result<PublishedBondQuote> {
                Ok(PublishedBondQuote {
                    clean_percent: price.as_decimal(),
                    trade_at: now,
                    ..self.quote.clone()
                })
            }
            fn automatic_execution_enabled(&self) -> bool {
                true
            }
            fn partial_execution_enabled(&self) -> bool {
                self.mode != 0
            }
            fn execution(
                &self,
                candidate: &BondExecutionCandidate<'_>,
            ) -> anyhow::Result<Option<NativeBondExecution>> {
                if candidate.client_order_id != ClientOrderId::from("O-FILL") {
                    return Ok(None);
                }
                anyhow::ensure!(
                    candidate.quantity == Decimal::ONE,
                    "unexpected bond fill quantity"
                );
                let first = candidate.clean_price == Price::from("98.00");
                if first {
                    anyhow::ensure!(
                        candidate.now
                            == if self.l1 {
                                3_u64.into()
                            } else {
                                self.quote.trade_at
                            },
                        "unexpected bond trade time"
                    );
                    anyhow::ensure!(
                        candidate.reservation.delta
                            == Decimal::from(if self.mode == 0 { 1 } else { 2 }),
                        "unexpected reserved bond quantity"
                    );
                } else {
                    anyhow::ensure!(self.mode != 0, "unexpected second bond fill");
                    anyhow::ensure!(
                        candidate.clean_price == Price::from("99.00"),
                        "unexpected bond fill price"
                    );
                    anyhow::ensure!(
                        candidate.reservation.delta == Decimal::ONE,
                        "unexpected reserved bond quantity"
                    );
                    let expected_at = if self.mode == 1 {
                        self.quote.trade_at
                    } else if self.l1 {
                        4_u64.into()
                    } else {
                        3_u64.into()
                    };
                    anyhow::ensure!(candidate.now == expected_at, "unexpected bond trade time");
                }
                Ok(Some(NativeBondExecution {
                    command_id: UUID4::from_bytes([if first { 7 } else { 8 }; 16]),
                    instrument: candidate.instrument,
                    client_order_id: candidate.client_order_id,
                    trade_id: TradeId::new(if first { "trade-1" } else { "trade-2" }),
                    quote: PublishedBondQuote {
                        clean_percent: candidate.clean_price.as_decimal(),
                        trade_at: candidate.now,
                        available_at: candidate.now,
                        ..self.quote.clone()
                    },
                    commission: self.fee,
                    source_sha256: "e".repeat(64),
                    max_age_ns: 0,
                }))
            }
            fn cancellation(&self, _: &CancelOrder) -> anyhow::Result<String> {
                Ok("d".repeat(64))
            }
        }

        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let account = AccountId::from("MOEX-001");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("OFZ.MOEX");
        let start = UnixNanos::from(1_u64);
        let trade = UnixNanos::from(2_u64);
        let expiry = UnixNanos::from(if l1 { 5_u64 } else { 4_u64 });
        let settlement = UnixNanos::from(if l1 { 6_u64 } else { 5_u64 });
        let terms = DatedTerms {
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
        };
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let bond = Bond::new(
            instrument,
            Symbol::from("OFZ"),
            start,
            100_u64.into(),
            start,
            start,
            2,
            &book,
        )
        .unwrap();
        let opening = ExactMoney {
            currency,
            amount_nanos: 4_000_000_000_000,
        };
        let fee = ExactMoney {
            currency,
            amount_nanos: 1_000_000_000,
        };
        let quote = PublishedBondQuote {
            instrument,
            terms_id: "bond".into(),
            trade_at: trade,
            settlement_at: settlement,
            available_at: trade,
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let module = Rc::new(
            DynamicBondSettlementModule::new(
                venue,
                account,
                "strategy-route".into(),
                opening,
                vec![terms],
                engine.kernel.clock.clone(),
            )
            .unwrap(),
        );
        engine
            .add_venue(
                SimulatedVenueConfig::builder()
                    .venue(venue)
                    .oms_type(OmsType::Netting)
                    .account_type(AccountType::Cash)
                    .book_type(if l1 {
                        BookType::L1_MBP
                    } else {
                        BookType::L3_MBO
                    })
                    .starting_balances(vec![Money::from("4000 RUB")])
                    .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                    .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
                    .build()
                    .unwrap(),
            )
            .unwrap();
        let lane = BondCommandLane {
            scope: FinancialScope {
                dataset: "strategy-route".into(),
                environment: "backtest".into(),
                account: account.to_string(),
            },
            trader_id: engine.config.trader_id(),
            strategy_id: StrategyId::from("BOND-001"),
            client_id: None,
        };
        engine
            .register_bond_strategy_route(
                module.clone(),
                lane.clone(),
                bond,
                Rc::new(Evidence {
                    book,
                    quote,
                    fee,
                    mode,
                    l1,
                }),
            )
            .unwrap();
        let rows = if l1 {
            let quote = |at, ask| {
                Data::Quote(QuoteTick::new(
                    instrument,
                    Price::from("97.00"),
                    Price::from(ask),
                    Quantity::from(1),
                    Quantity::from(1),
                    at,
                    at,
                ))
            };
            vec![
                quote(start, "98.00"),
                quote(trade, "97.50"),
                quote(3_u64.into(), "98.00"),
                quote(4_u64.into(), if mode == 0 { "98.00" } else { "99.00" }),
            ]
        } else {
            let ask = BookOrder::new(OrderSide::Sell, Price::from("98.00"), Quantity::from(1), 2);
            let mut rows = vec![
                Data::BookDelta(OrderBookDelta::new(
                    instrument,
                    BookAction::Add,
                    BookOrder::new(OrderSide::Buy, Price::from("97.00"), Quantity::from(1), 1),
                    0,
                    1,
                    start,
                    start,
                )),
                Data::BookDelta(OrderBookDelta::new(
                    instrument,
                    BookAction::Add,
                    ask,
                    0,
                    2,
                    start,
                    start,
                )),
                Data::BookDelta(OrderBookDelta::new(
                    instrument,
                    BookAction::Update,
                    ask,
                    0,
                    3,
                    trade,
                    trade,
                )),
            ];

            if mode == 1 {
                rows.push(Data::BookDelta(OrderBookDelta::new(
                    instrument,
                    BookAction::Add,
                    BookOrder::new(OrderSide::Sell, Price::from("99.00"), Quantity::from(1), 3),
                    0,
                    4,
                    trade,
                    trade,
                )));
            }
            let update_seq = if mode == 1 { 5 } else { 4 };
            rows.push(Data::BookDelta(OrderBookDelta::new(
                instrument,
                BookAction::Update,
                ask,
                0,
                update_seq,
                3_u64.into(),
                3_u64.into(),
            )));

            if mode == 2 {
                rows.push(Data::BookDelta(OrderBookDelta::new(
                    instrument,
                    BookAction::Add,
                    BookOrder::new(OrderSide::Sell, Price::from("99.00"), Quantity::from(1), 3),
                    0,
                    5,
                    3_u64.into(),
                    3_u64.into(),
                )));
            }
            rows
        };
        engine.add_data(rows, None, true, true).unwrap();
        let risk = engine.kernel.risk_engine.clone();
        let exec = engine.kernel.exec_engine.clone();
        let cache = engine.kernel.cache.clone();
        let handle = module.clone();
        let portfolio = engine.kernel.portfolio.clone();
        let updates = if amend {
            if batch { 2_u8 } else { 1 }
        } else {
            0
        };
        let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
            let requirements = portfolio
                .borrow()
                .bond_order_requirements(
                    instrument,
                    account,
                    lane.strategy_id,
                    OrderSide::Buy,
                    Quantity::from(1),
                    Price::from("99.00"),
                )
                .unwrap();
            assert_eq!(requirements.settlement_ns, settlement.as_u64());
            assert_eq!(requirements.dirty_nanos, 804_340_000_000);
            assert_eq!(
                requirements.cash_required_nanos,
                804_340_000_000
                    + if mode == 0 {
                        1_000_000_000
                    } else {
                        2_000_000_000
                    }
            );
            let mut ids = Vec::new();
            let listed = implicit == Some("LIST");
            let mut members = Vec::new();

            let orders = [
                ("O-FILL", "P-FILL"),
                ("O-CANCEL", "P-CANCEL"),
                ("O-EXPIRE", "P-EXPIRE"),
            ];
            // The ledger permits only one active reservation per bond cycle.
            // Test every lifecycle with an implicit target and reject a second
            // concurrent reservation against that same NETTING position.
            for (name, pos) in orders
                .into_iter()
                .chain(implicit.filter(|_| !listed).map(|_| ("O-CONFLICT", "")))
            {
                let id = ClientOrderId::from(name);
                let conflict = name == "O-CONFLICT";
                let position_id =
                    (!conflict && implicit != Some(name)).then(|| PositionId::from(pos));
                let mut order = OrderTestBuilder::new(OrderType::Limit)
                    .trader_id(lane.trader_id)
                    .strategy_id(lane.strategy_id)
                    .instrument_id(instrument)
                    .client_order_id(id)
                    .side(OrderSide::Buy)
                    .quantity(Quantity::from(if mode != 0 && name == "O-FILL" {
                        2_u64
                    } else {
                        1_u64
                    }))
                    .price(Price::from("99.00"))
                    .time_in_force(TimeInForce::Gtd)
                    .expire_time(expiry)
                    .ts_init(trade)
                    .build();

                if listed {
                    order.set_order_list_id(OrderListId::from("LIST-BOND"));
                    ids.push(id);
                    members.push(order);
                    continue;
                }
                let command = SubmitOrder::new(
                    lane.trader_id,
                    None,
                    lane.strategy_id,
                    instrument,
                    id,
                    order.init_event().clone(),
                    None,
                    position_id,
                    None,
                    UUID4::new(),
                    trade,
                    None,
                    None,
                );
                cache
                    .borrow_mut()
                    .add_order(order, position_id, None, false)
                    .unwrap();
                risk.borrow_mut()
                    .execute(TradingCommand::SubmitOrder(command));

                if conflict {
                    assert_eq!(
                        cache.borrow().order(&id).unwrap().status(),
                        OrderStatus::Denied
                    );
                    assert!(cache.borrow().position_id(&id).is_none());
                    assert_eq!(handle.projection().revision(), 3);
                    continue;
                }
                assert_eq!(
                    cache.borrow().order(&id).unwrap().status(),
                    OrderStatus::Accepted
                );
                let expected = position_id.unwrap_or_else(|| {
                    nautilus_common::cache::netting_position_id(instrument, lane.strategy_id)
                });
                assert_eq!(cache.borrow().position_id(&id), Some(&expected));
                ids.push(id);
            }

            if listed {
                let list = OrderList::from_orders(&members, trade);
                let inits = members
                    .iter()
                    .map(|order| order.init_event().clone())
                    .collect();
                cache.borrow_mut().add_order_list(list.clone()).unwrap();

                for order in members {
                    cache
                        .borrow_mut()
                        .add_order(order, None, None, false)
                        .unwrap();
                }
                let command = SubmitOrderList::new(
                    lane.trader_id,
                    None,
                    lane.strategy_id,
                    list.clone(),
                    inits,
                    None,
                    None,
                    None,
                    UUID4::new(),
                    trade,
                    None,
                    None,
                );
                risk.borrow_mut()
                    .execute(TradingCommand::SubmitOrderList(command));
                assert_eq!(handle.projection().revision(), 3);

                for id in &ids {
                    let order = cache.borrow().order_owned(id).unwrap();
                    assert_eq!(order.status(), OrderStatus::Accepted);
                    assert_eq!(order.order_list_id(), Some(list.id));
                    assert_eq!(
                        cache.borrow().position_id(id),
                        Some(&PositionId::from(format!("P-{id}").as_str()))
                    );
                }
            }

            if amend {
                use nautilus_model::events::{OrderEventAny, OrderPendingUpdate};
                let replace = |oversized: bool| {
                    let mut changes = Vec::new();

                    for &id in ids.iter().skip(1).take(usize::from(updates)) {
                        let venue = cache.borrow().order(&id).unwrap().venue_order_id();
                        let command_id = UUID4::new();
                        let pending = OrderPendingUpdate::new(
                            lane.trader_id,
                            lane.strategy_id,
                            instrument,
                            id,
                            Some(account),
                            UUID4::new(),
                            trade,
                            trade,
                            false,
                            venue,
                            None,
                            Some(command_id),
                        );
                        cache
                            .borrow_mut()
                            .update_order(&OrderEventAny::PendingUpdate(pending))
                            .unwrap();
                        changes.push(ModifyOrder::new(
                            lane.trader_id,
                            None,
                            lane.strategy_id,
                            instrument,
                            id,
                            venue,
                            (oversized && id == ids[2]).then_some(Quantity::from(100)),
                            Some(Price::from("97.00")),
                            None,
                            command_id,
                            trade,
                            None,
                            None,
                            None,
                        ));
                    }
                    let command = if batch {
                        TradingCommand::ModifyOrders(BatchModifyOrders::new(
                            lane.trader_id,
                            None,
                            lane.strategy_id,
                            instrument,
                            changes,
                            UUID4::new(),
                            trade,
                            None,
                            None,
                            None,
                        ))
                    } else {
                        TradingCommand::ModifyOrder(changes.pop().unwrap())
                    };
                    risk.borrow_mut().execute(command);
                };

                if batch {
                    let before = handle.projection().revision();
                    replace(true);
                    assert_eq!(handle.projection().revision(), before);

                    for id in &ids[1..] {
                        let order = cache.borrow().order_owned(id).unwrap();
                        assert!(matches!(order.last_event(), OrderEventAny::ModifyDenied(_)));
                        assert_eq!(order.status(), OrderStatus::Accepted);
                        assert_eq!(order.price(), Some(Price::from("99.00")));
                        assert_eq!(order.quantity(), Quantity::from(1));
                    }
                }
                replace(false);

                for id in ids.iter().skip(1).take(usize::from(updates)) {
                    let order = cache.borrow().order_owned(id).unwrap();
                    assert_eq!(order.status(), OrderStatus::Accepted);
                    assert_eq!(order.price(), Some(Price::from("97.00")));
                    let key = lane.financial_order_id(instrument, *id).unwrap();
                    assert_eq!(
                        handle
                            .projection()
                            .reserved_bond_order(&key)
                            .unwrap()
                            .limit
                            .clean_percent,
                        Decimal::from(97)
                    );
                }
            }
            let cancel = |id| {
                CancelOrder::new(
                    lane.trader_id,
                    None,
                    lane.strategy_id,
                    instrument,
                    id,
                    cache.borrow().order(&id).unwrap().venue_order_id(),
                    UUID4::new(),
                    trade,
                    None,
                    None,
                    None,
                )
            };
            let command = if batch {
                TradingCommand::CancelOrders(BatchCancelOrders::new(
                    lane.trader_id,
                    None,
                    lane.strategy_id,
                    instrument,
                    vec![cancel(ids[1]), cancel(ids[2])],
                    UUID4::new(),
                    trade,
                    None,
                    None,
                    None,
                ))
            } else {
                TradingCommand::CancelOrder(cancel(ids[1]))
            };
            exec.borrow().execute(command);
            assert_eq!(
                cache.borrow().order(&ids[1]).unwrap().status(),
                OrderStatus::Canceled
            );
            assert_eq!(
                handle.replay_book().unwrap().best_ask_size(),
                Some(Quantity::from(1))
            );
            assert_eq!(
                cache.borrow().order(&ids[0]).unwrap().status(),
                OrderStatus::Accepted
            );
            assert!(
                cache
                    .borrow()
                    .positions(None, None, None, Some(&account), None)
                    .is_empty()
            );
            assert_eq!(
                cache.borrow().order(&ids[2]).unwrap().status(),
                if batch {
                    OrderStatus::Canceled
                } else {
                    OrderStatus::Accepted
                }
            );
            assert_eq!(
                handle.projection().revision(),
                u64::from(updates) + if batch { 5 } else { 4 }
            );
        });
        engine
            .kernel
            .clock
            .borrow_mut()
            .set_time_alert_ns(
                "test-bond-strategy-route",
                trade,
                Some(TimeEventCallback::from(callback)),
                Some(false),
            )
            .unwrap();
        engine
            .run(
                Some(start),
                Some(if l1 { 7_u64 } else { 6_u64 }.into()),
                None,
                false,
            )
            .unwrap();
        assert!(module.replay_book().unwrap().best_ask_size().is_none());
        assert_eq!(
            module.replay_book().unwrap().sequence,
            if l1 || mode == 0 { 4 } else { 5 }
        );
        {
            let mut portfolio = engine.kernel.portfolio.borrow_mut();
            let expected = if mode == 0 {
                Decimal::ONE
            } else {
                Decimal::from(2)
            };
            let position = engine
                .kernel
                .cache
                .borrow()
                .position_id(&ClientOrderId::from("O-FILL"))
                .copied()
                .unwrap();
            assert_eq!(
                portfolio.available_bond_quantity(&instrument, &account),
                Some(expected)
            );
            assert_eq!(
                portfolio.closable_bond_positions(
                    &instrument,
                    &account,
                    &StrategyId::from("BOND-001")
                ),
                Some(vec![(position, expected)])
            );
            assert_eq!(portfolio.net_position(&instrument), expected);
            assert_eq!(
                portfolio
                    .net_position_for_account(&instrument, Some(&account))
                    .unwrap(),
                expected
            );
            assert!(!portfolio.is_completely_net_flat());
            assert!(
                portfolio
                    .net_exposure(&instrument, None, Some(&account), None)
                    .is_none()
            );
            assert!(portfolio.total_pnl(&instrument).is_none());
            assert!(portfolio.equity(&venue, Some(&account)).is_empty());
            assert!(portfolio.build_snapshot(&account).is_none());
            assert!(
                portfolio
                    .try_analyzer()
                    .unwrap()
                    .account_balances
                    .is_empty()
            );
        }
        let cache = engine.kernel.cache.borrow();
        assert_eq!(
            cache
                .order(&ClientOrderId::from("O-FILL"))
                .unwrap()
                .status(),
            OrderStatus::Filled
        );
        assert_eq!(
            cache
                .order(&ClientOrderId::from("O-EXPIRE"))
                .unwrap()
                .status(),
            if batch {
                OrderStatus::Canceled
            } else {
                OrderStatus::Expired
            }
        );
        assert!(
            cache
                .positions(None, None, None, Some(&account), None)
                .is_empty()
        );
        assert_eq!(
            cache
                .account_for_venue(&venue)
                .unwrap()
                .balance(Some(currency))
                .unwrap()
                .total,
            Money::from(if mode == 0 {
                "3202.66 RUB"
            } else {
                "2397.32 RUB"
            })
        );
        assert_eq!(
            module.projection().revision(),
            u64::from(updates) + if mode == 0 { 7 } else { 9 }
        );
        assert_eq!(
            module.order_notifications_since(0).unwrap().len(),
            usize::from(updates) + if mode == 0 { 6 } else { 7 }
        );
        drop(cache);

        // A restarted strategy must observe its ledger even with an empty
        // generic position cache. Another strategy must still exit immediately.
        for (owner, open) in [("BOND-001", true), ("OTHER-001", false)] {
            let strategy_id = StrategyId::from(owner);
            let mut strategy = TestStrategy::new(StrategyConfig {
                strategy_id: Some(strategy_id),
                market_exit_max_attempts: 2,
                ..Default::default()
            });
            let clock = Rc::new(RefCell::new(VirtualClock::new()));
            clock
                .borrow_mut()
                .register_default_handler(TimeEventCallback::from(|_: TimeEvent| {}));
            strategy
                .core
                .register(
                    engine.trader_id(),
                    clock,
                    engine.kernel.cache.clone(),
                    engine.kernel.portfolio.clone(),
                )
                .unwrap();
            strategy.initialize().unwrap();
            strategy.start().unwrap();
            assert_eq!(
                strategy.portfolio().dated_positions(&strategy_id).len(),
                usize::from(open)
            );
            strategy
                .close_all_positions(
                    instrument,
                    Some(PositionSide::Short),
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                )
                .unwrap();
            let result =
                strategy.close_all_positions(instrument, None, None, None, None, None, None, None);
            assert_eq!(result.is_err(), open);
            strategy.market_exit().unwrap();
            let event = TimeEvent::new(
                Ustr::from(&format!("MARKET_EXIT_CHECK:{owner}")),
                UUID4::new(),
                7.into(),
                7.into(),
            );
            strategy.check_market_exit(event.clone());
            assert_eq!(strategy.is_exiting(), open);

            if open {
                strategy.check_market_exit(event);
                assert!(!strategy.is_exiting());
                assert_eq!(strategy.portfolio().dated_positions(&strategy_id).len(), 1);
            }
        }
    }

    #[rstest]
    fn moex_cash_schedule_native_bond_gateway_checks_risk_and_commits_execution() {
        use nautilus_common::messages::execution::{
            CancelOrder, SubmitOrder, bond::BondCommandLane,
        };
        use nautilus_model::{
            data::order::BookOrder,
            events::OrderInitialized,
            financial::{
                DatedTerms, ExactMoney, FinancialScope, MarginRates, MoneyTerms,
                PublishedBondQuote, QuoteConvention, TermsBook,
            },
            identifiers::{Symbol, TradeId},
            instruments::Bond,
            orderbook::OrderBook,
        };
        use rust_decimal::Decimal;

        use crate::modules::dated_bond_settlement::{
            DynamicBondSettlementModule, NativeBondExecution,
        };
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let account = AccountId::from("MOEX-001");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("OFZ.MOEX");
        let start = UnixNanos::from(1_u64);
        let trade = UnixNanos::from(2_u64);
        let settlement = UnixNanos::from(5_u64);
        let terms = DatedTerms {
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
        };
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let bond = Bond::new(
            instrument,
            Symbol::from("OFZ"),
            start,
            100_u64.into(),
            start,
            start,
            2,
            &book,
        )
        .unwrap();
        let opening = ExactMoney {
            currency,
            amount_nanos: 3_000_000_000_000,
        };
        let fee = ExactMoney {
            currency,
            amount_nanos: 1_000_000_000,
        };
        let quote = PublishedBondQuote {
            instrument,
            terms_id: "bond".into(),
            trade_at: trade,
            settlement_at: settlement,
            available_at: trade,
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let module = Rc::new(
            DynamicBondSettlementModule::new(
                venue,
                account,
                "native-gateway".into(),
                opening,
                vec![terms],
                engine.kernel.clock.clone(),
            )
            .unwrap(),
        );
        let config = SimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Cash)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("3000 RUB")])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
            .build()
            .unwrap();
        engine.add_venue(config).unwrap();
        let lane = BondCommandLane {
            scope: FinancialScope {
                dataset: "native-gateway".into(),
                environment: "backtest".into(),
                account: account.to_string(),
            },
            trader_id: engine.config.trader_id(),
            strategy_id: StrategyId::from("BOND-001"),
            client_id: None,
        };
        let make_submit = |id: &str, position: &str, quantity: u32| {
            let client_order_id = ClientOrderId::from(id);
            let init = OrderInitialized {
                trader_id: lane.trader_id,
                strategy_id: lane.strategy_id,
                instrument_id: instrument,
                client_order_id,
                order_side: OrderSide::Buy,
                order_type: OrderType::Limit,
                quantity: Quantity::from(u64::from(quantity)),
                time_in_force: TimeInForce::Gtd,
                price: Some(Price::from("99.00")),
                expire_time: Some(4_u64.into()),
                ts_event: trade,
                ts_init: trade,
                ..Default::default()
            };
            SubmitOrder::new(
                lane.trader_id,
                None,
                lane.strategy_id,
                instrument,
                client_order_id,
                init,
                None,
                Some(PositionId::from(position)),
                None,
                UUID4::new(),
                trade,
                None,
                None,
            )
        };
        let oversized = make_submit("too-large", "p-large", 2);
        let buy = make_submit("buy", "p-buy", 1);
        let cancel = make_submit("cancel", "p-cancel", 1);
        let risk = engine.kernel.risk_engine.clone();
        let handle = module.clone();
        let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
            let mut risk = risk.borrow_mut();
            risk.set_max_notional_per_order(instrument, Decimal::from(1000));
            let rejected = handle
                .submit_native_order(
                    &mut risk,
                    &lane,
                    &oversized,
                    &bond,
                    quote.clone(),
                    fee,
                    "c".repeat(64),
                )
                .unwrap_err();
            assert!(format!("{rejected:#}").contains("maximum monetary notional"));
            assert_eq!(handle.projection().revision(), 0);
            let accepted = handle
                .submit_native_order(
                    &mut risk,
                    &lane,
                    &buy,
                    &bond,
                    quote.clone(),
                    fee,
                    "c".repeat(64),
                )
                .unwrap();
            assert!(matches!(accepted.event, OrderEventAny::Accepted(_)));
            let second = handle
                .submit_native_order(
                    &mut risk,
                    &lane,
                    &cancel,
                    &bond,
                    quote.clone(),
                    fee,
                    "c".repeat(64),
                )
                .unwrap();
            let OrderEventAny::Accepted(second) = second.event else {
                panic!("missing acceptance");
            };
            drop(risk);
            let cancellation = CancelOrder::new(
                lane.trader_id,
                None,
                lane.strategy_id,
                instrument,
                cancel.client_order_id,
                Some(second.venue_order_id),
                UUID4::new(),
                trade,
                None,
                None,
                None,
            );
            let mut wrong = cancellation.clone();
            wrong.venue_order_id = Some(VenueOrderId::new("incorrect"));
            assert!(
                handle
                    .cancel_native_order(&lane, &wrong, "d".repeat(64))
                    .is_err()
            );
            let canceled = handle
                .cancel_native_order(&lane, &cancellation, "d".repeat(64))
                .unwrap();
            assert!(matches!(canceled.event, OrderEventAny::Canceled(_)));
            let mut depth = OrderBook::new(instrument, BookType::L3_MBO);
            depth.add(
                BookOrder::new(OrderSide::Buy, Price::from("97.00"), Quantity::from(1), 1),
                0,
                1,
                trade,
            );
            depth.add(
                BookOrder::new(OrderSide::Sell, Price::from("98.00"), Quantity::from(2), 2),
                0,
                2,
                trade,
            );
            let execution = NativeBondExecution {
                command_id: UUID4::new(),
                instrument,
                client_order_id: buy.client_order_id,
                trade_id: TradeId::new("trade-1"),
                quote: PublishedBondQuote {
                    clean_percent: Decimal::from(98),
                    ..quote.clone()
                },
                commission: fee,
                source_sha256: "e".repeat(64),
                max_age_ns: 0,
            };
            let filled = handle
                .match_native_order(&lane, &mut depth, execution.clone())
                .unwrap()
                .unwrap();
            assert!(matches!(filled.event, OrderEventAny::Filled(_)));
            assert_eq!(
                filled.dirty_consideration.unwrap().amount_nanos,
                796_340_000_000
            );
            assert_eq!(depth.best_ask_size(), Some(Quantity::from(1)));
            assert!(
                handle
                    .match_native_order(&lane, &mut depth, execution)
                    .is_err()
            );
            assert_eq!(depth.best_ask_size(), Some(Quantity::from(1)));
            assert_eq!(handle.projection().revision(), 4);
        });
        engine
            .kernel
            .clock
            .borrow_mut()
            .set_time_alert_ns(
                "test-native-bond-gateway",
                trade,
                Some(TimeEventCallback::from(callback)),
                Some(false),
            )
            .unwrap();
        engine
            .run(Some(start), Some(6_u64.into()), None, false)
            .unwrap();
        let ledger = module.projection();
        assert_eq!(ledger.revision(), 5);
        assert_eq!(ledger.balance(currency), Some(2_202_660_000_000));
        assert_eq!(ledger.reserved_bond_cash(currency).unwrap(), 0);
        let events = module.order_notifications_since(0).unwrap();
        assert_eq!(events.len(), 4);
        assert!(matches!(events[0].event, OrderEventAny::Accepted(_)));
        assert!(matches!(events[1].event, OrderEventAny::Accepted(_)));
        assert!(matches!(events[2].event, OrderEventAny::Canceled(_)));
        assert!(matches!(events[3].event, OrderEventAny::Filled(_)));
        let cache = engine.kernel.cache.borrow();
        assert_eq!(
            cache
                .account_for_venue(&venue)
                .unwrap()
                .balance(Some(currency))
                .unwrap()
                .total,
            Money::from("2202.66 RUB")
        );
    }

    #[rstest]
    #[case(false)]
    #[case(true)]
    fn moex_cash_schedule_automatic_bond_equity_without_market_data(#[case] future_only: bool) {
        use nautilus_model::{
            financial::{
                DatedTerms, ExactMoney, FinancialAction, FinancialEvent, FinancialScope,
                MarginRates, MoneyTerms, PublishedBondQuote, QuoteConvention, TermsBook,
            },
            identifiers::Symbol,
            instruments::Bond,
        };
        use nautilus_portfolio::bond::BondMark;
        use rust_decimal::Decimal;

        use crate::modules::dated_bond_settlement::DynamicBondSettlementModule;
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let account = AccountId::from("MOEX-001");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("OFZ.MOEX");
        let day = 86_400_000_000_000_u64;
        let start = UnixNanos::from(day + 1);
        let trade = UnixNanos::from(day + 2);
        let middle = UnixNanos::from(2 * day);
        let settlement = UnixNanos::from(2 * day + 1);
        let end = UnixNanos::from(3 * day);
        let terms = DatedTerms {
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
        };
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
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
        let opening = ExactMoney {
            currency,
            amount_nanos: 2_000_000_000_000,
        };
        let fee = ExactMoney {
            currency,
            amount_nanos: 1_000_000_000,
        };
        let quote = PublishedBondQuote {
            instrument,
            terms_id: "bond".into(),
            trade_at: trade,
            settlement_at: settlement,
            available_at: trade,
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let mark = |at| BondMark {
            bond: bond.clone(),
            quote: PublishedBondQuote {
                trade_at: at,
                settlement_at: at,
                available_at: at,
                clean_percent: Decimal::from(100),
                accrued_per_bond: Decimal::from(15),
                ..quote.clone()
            },
        };
        let marks = if future_only {
            vec![mark(end)]
        } else {
            vec![mark(end), mark(middle)]
        };
        let module = Rc::new(
            DynamicBondSettlementModule::new(
                venue,
                account,
                "auto-equity".into(),
                opening,
                vec![terms],
                engine.kernel.clock.clone(),
            )
            .unwrap()
            .with_equity_sampling(marks, 0)
            .unwrap(),
        );
        let config = SimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Cash)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("2000 RUB")])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
            .build()
            .unwrap();
        engine.add_venue(config).unwrap();
        let scope = FinancialScope {
            dataset: "auto-equity".into(),
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let event = |id: &str, sequence: u64, action: FinancialAction| FinancialEvent {
            scope: scope.clone(),
            event_id: id.into(),
            source_sha256: "c".repeat(64),
            effective_at: trade,
            available_at: trade,
            sequence,
            expected_revision: sequence - 1,
            action,
        };

        for _ in 0..2 {
            let events = [
                event(
                    "order",
                    1,
                    FinancialAction::ReserveBondOrder {
                        order_id: "o".into(),
                        position_id: "p".into(),
                        bond: bond.clone(),
                        limit: quote.clone(),
                        delta: Decimal::ONE,
                        fee_bound: fee,
                        expires_at: Some(middle),
                    },
                ),
                event(
                    "execution",
                    2,
                    FinancialAction::ExecuteReservedBondOrder {
                        order_id: "o".into(),
                        trade_id: "trade".into(),
                        quote: quote.clone(),
                        commission: fee,
                    },
                ),
            ];
            let handle = module.clone();
            let reader = engine.kernel.portfolio.borrow().clone_shallow();
            let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
                assert!(reader.is_net_flat(&instrument));

                for event in &events {
                    handle.apply_command(event.clone()).unwrap();
                }
                assert_eq!(reader.net_position(&instrument), Decimal::ONE);
                assert_eq!(
                    reader
                        .net_position_for_account(&instrument, Some(&account))
                        .unwrap(),
                    Decimal::ONE
                );
                assert!(
                    !reader
                        .is_completely_net_flat_for_account(Some(&account))
                        .unwrap()
                );
                assert!(
                    reader
                        .net_exposure(&instrument, None, Some(&account), None)
                        .is_none()
                );
            });
            engine
                .kernel
                .clock
                .borrow_mut()
                .set_time_alert_ns(
                    "test-bond-trade",
                    trade,
                    Some(TimeEventCallback::from(callback)),
                    Some(false),
                )
                .unwrap();
            let result = engine.run(Some(start), Some(end), None, false);
            if future_only {
                let error = result.unwrap_err();
                assert!(
                    format!("{error:#}").contains("no visible bond mark"),
                    "{error:#}"
                );
                assert_eq!(module.projection().revision(), 2);
                return;
            }
            result.unwrap();
            let ledger = module.projection();
            assert_eq!(ledger.revision(), 3);
            assert_eq!(ledger.balance(currency), Some(1_194_660_000_000));
            {
                let mut portfolio = engine.kernel.portfolio.borrow_mut();
                assert_eq!(portfolio.net_position(&instrument), Decimal::ONE);
                let samples = portfolio.snapshots(&account);
                assert_eq!(samples.len(), 3);
                assert!(samples[0].is_registration);
                assert_eq!(samples[0].ts_event, start);
                assert_eq!(samples[1].ts_event, middle);
                assert_eq!(samples[2].ts_event, end);
                assert_eq!(samples[0].total_equity, vec![Money::from("2000 RUB")]);
                assert_eq!(samples[1].total_equity, vec![Money::from("2009.66 RUB")]);
                assert_eq!(samples[2].total_equity, samples[1].total_equity);
                assert_eq!(
                    portfolio.equity(&venue, Some(&account))[&currency],
                    Money::from("2009.66 RUB")
                );
                assert_eq!(
                    portfolio.mark_values(&venue, None)[&currency],
                    Money::from("815 RUB")
                );
                assert_eq!(
                    portfolio.net_exposure(&instrument, None, Some(&account), None),
                    Some(Money::from("815 RUB"))
                );
                assert_eq!(
                    portfolio.realized_pnl(&instrument),
                    Some(Money::from("-1 RUB"))
                );
                assert_eq!(
                    portfolio.unrealized_pnl(&instrument),
                    Some(Money::from("10.66 RUB"))
                );
                assert_eq!(
                    portfolio.total_pnl(&instrument),
                    Some(Money::from("9.66 RUB"))
                );
                let analyzer = portfolio.try_analyzer().unwrap();
                assert!((analyzer.total_pnl(Some(&currency), None).unwrap() - 9.66).abs() < 1e-8);
                assert!(!analyzer.portfolio_returns().is_empty());
            }
            engine.reset().unwrap();
            assert_eq!(module.projection().revision(), 0);
            assert!(
                engine
                    .kernel
                    .portfolio
                    .borrow()
                    .snapshots(&account)
                    .is_empty()
            );
        }
    }

    #[rstest]
    fn moex_cash_schedule_dynamic_bond_deadlines_rearm_without_market_data() {
        use nautilus_model::{
            financial::{
                DatedTerms, ExactMoney, FinancialAction, FinancialEvent, FinancialScope,
                MarginRates, MoneyTerms, PublishedBondQuote, QuoteConvention, TermsBook,
            },
            identifiers::Symbol,
            instruments::Bond,
        };
        use rust_decimal::Decimal;

        use crate::modules::dated_bond_settlement::DynamicBondSettlementModule;
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let account = AccountId::from("MOEX-001");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("OFZ.MOEX");
        let terms = DatedTerms {
            id: "bond".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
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
        };
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let bond = Bond::new(
            instrument,
            Symbol::from("OFZ"),
            1_u64.into(),
            100_u64.into(),
            1_u64.into(),
            1_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let opening = ExactMoney {
            currency,
            amount_nanos: 2_000_000_000_000,
        };
        let fee = ExactMoney {
            currency,
            amount_nanos: 1_000_000_000,
        };
        let module = Rc::new(
            DynamicBondSettlementModule::new(
                venue,
                account,
                "dynamic".into(),
                opening,
                vec![terms],
                engine.kernel.clock.clone(),
            )
            .unwrap(),
        );
        let config = SimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Cash)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("2000 RUB")])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
            .build()
            .unwrap();
        engine.add_venue(config).unwrap();
        let quote = PublishedBondQuote {
            instrument,
            terms_id: "bond".into(),
            trade_at: 1_u64.into(),
            settlement_at: 5_u64.into(),
            available_at: 1_u64.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let scope = FinancialScope {
            dataset: "dynamic".into(),
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let event = |id: &str, sequence: u64, action: FinancialAction| FinancialEvent {
            scope: scope.clone(),
            event_id: id.into(),
            source_sha256: "c".repeat(64),
            effective_at: 1_u64.into(),
            available_at: 1_u64.into(),
            sequence,
            expected_revision: sequence - 1,
            action,
        };

        for _ in 0..2 {
            BacktestEngine::set_all_clocks_time(&engine.collect_all_clocks(), 1_u64.into());
            module
                .apply_command(event(
                    "expiry",
                    1,
                    FinancialAction::ReserveBondOrder {
                        order_id: "expires".into(),
                        position_id: "unused".into(),
                        bond: bond.clone(),
                        limit: quote.clone(),
                        delta: Decimal::ONE,
                        fee_bound: fee,
                        expires_at: Some(3_u64.into()),
                    },
                ))
                .unwrap();
            module
                .apply_command(event(
                    "order",
                    2,
                    FinancialAction::ReserveBondOrder {
                        order_id: "filled".into(),
                        position_id: "position".into(),
                        bond: bond.clone(),
                        limit: quote.clone(),
                        delta: Decimal::ONE,
                        fee_bound: fee,
                        expires_at: Some(4_u64.into()),
                    },
                ))
                .unwrap();
            module
                .apply_command(event(
                    "execution",
                    3,
                    FinancialAction::ExecuteReservedBondOrder {
                        order_id: "filled".into(),
                        trade_id: "trade".into(),
                        quote: quote.clone(),
                        commission: fee,
                    },
                ))
                .unwrap();
            assert_eq!(module.projection().next_bond_deadline(), Some(3_u64.into()));
            engine
                .run(Some(1_u64.into()), Some(6_u64.into()), None, false)
                .unwrap();
            let ledger = module.projection();
            assert_eq!(ledger.revision(), 5);
            assert!(ledger.reserved_bond_order("expires").is_none());
            assert_eq!(ledger.next_bond_deadline(), None);
            assert_eq!(
                ledger.position("position").unwrap().quantity(),
                Decimal::ONE
            );
            assert_eq!(ledger.balance(currency), Some(1_194_660_000_000));
            {
                let cache = engine.kernel.cache.borrow();
                let account = cache.account_for_venue(&venue).unwrap();
                assert_eq!(
                    account.balance(Some(currency)).unwrap().total,
                    Money::from("1194.66 RUB")
                );
            }
            let at = engine.kernel.clock.borrow().timestamp_ns();
            let mark = BondMark {
                bond: bond.clone(),
                quote: PublishedBondQuote {
                    trade_at: at,
                    settlement_at: at,
                    available_at: at,
                    clean_percent: Decimal::from(100),
                    accrued_per_bond: Decimal::from(15),
                    ..quote.clone()
                },
            };
            let snapshot = module
                .portfolio_snapshot(&engine.kernel.portfolio.borrow(), &[mark], 0)
                .unwrap();
            assert_eq!(snapshot.equity_nanos, 2_009_660_000_000);
            assert_eq!(snapshot.available_cash_nanos, 1_194_660_000_000);
            assert_eq!(snapshot.exposures[0].settled_quantity, Decimal::ONE);
            assert_eq!(
                engine.kernel.portfolio.borrow().net_position(&instrument),
                Decimal::ONE
            );
            engine.reset().unwrap();
            assert!(engine.kernel.portfolio.borrow().is_net_flat(&instrument));
            assert_eq!(module.projection().revision(), 0);
        }
    }

    #[rstest::rstest]
    fn moex_mixed_cash_transfers_reconcile_after_reset_and_reject_altered_history() {
        use nautilus_model::financial::{CashReason, ExactMoney};

        use crate::modules::{
            dated_cash::DatedCashAdjustment,
            dated_mixed::{DatedMixedModule, MixedReplayAction, MixedReplayConfig, MixedSample},
        };

        let currency = Currency::RUB();
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let day = 86_400_000_000_000_u64;
        let time = |index: u64| UnixNanos::from(day * index + 1);
        let adjustment = |id: &str, when, amount, reason| {
            MixedReplayAction::CashAdjustment(DatedCashAdjustment {
                event_id: id.into(),
                source_sha256: "a".repeat(64),
                effective_at: time(when),
                available_at: time(1),
                reason,
                amount: money(amount),
            })
        };
        let config = MixedReplayConfig {
            venue: Venue::from("MOEX"),
            dataset: "mixed-transfers".into(),
            opening: money(1000),
            terms: vec![],
            clearing: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                adjustment("deposit", 2, 200, CashReason::Transfer),
                adjustment("withdrawal", 3, -50, CashReason::Transfer),
                adjustment("tax", 3, -12, CashReason::Tax),
            ],
            samples: (2..=3)
                .map(|d| MixedSample {
                    at: time(d),
                    marks: vec![],
                })
                .collect(),
        };
        let mut duplicate = config.clone();
        duplicate.actions.push(config.actions[0].clone());
        assert!(DatedMixedModule::new(duplicate).is_err());
        let mut invalid = config.clone();
        invalid
            .actions
            .push(adjustment("invalid", 3, 10, CashReason::Tax));
        assert!(DatedMixedModule::new(invalid).is_err());
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let module = engine.install_mixed_replay(config).unwrap();
        for _ in 0..2 {
            engine
                .run(Some(time(1)), Some(time(3)), None, false)
                .unwrap();
            let report = engine.mixed_run_reports().remove(0);
            let metrics = report.performance().unwrap().unwrap();
            assert_eq!(metrics.closing_equity_nanos, money(1138).amount_nanos);
            assert_eq!(metrics.pnl_nanos, money(-12).amount_nanos);
            assert!((metrics.total_return + 0.01).abs() < 1e-12);
            assert_eq!(metrics.max_drawdown_nanos, money(12).amount_nanos);
            let analyzer = engine.kernel.portfolio.borrow().try_analyzer().unwrap();
            assert_eq!(analyzer.account_balances[&currency], Money::from("988 RUB"));
            assert!(
                (analyzer.portfolio_returns().last_key_value().unwrap().1 + 0.01).abs() < 1e-12
            );

            let (bytes, digest) = module.capture_core_checkpoint(time(3)).unwrap();
            module
                .verify_core_checkpoint(&bytes, &digest, 3, time(3))
                .unwrap();
            let mut changed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            changed["samples"][1]["net_transfers_nanos"] = serde_json::json!(200_000_000_001_i64);
            let bytes = serde_json::to_vec(&changed).unwrap();
            let digest = blake3::hash(&bytes).to_hex().to_string();
            let err = module
                .verify_core_checkpoint(&bytes, &digest, 3, time(3))
                .unwrap_err();
            assert!(
                err.to_string().contains("transfer sample mismatch"),
                "{err}"
            );
            engine.reset().unwrap();
        }
    }

    #[rstest::rstest]
    #[case::current(false)]
    #[case::carried(true)]
    fn moex_mixed_json_replay_samples_and_resets_without_market_data(#[case] carried: bool) {
        use nautilus_model::financial::{
            DatedTerms, ExactMoney, FinancialAction, FinancialEvent, FinancialScope, MarginRates,
            MoneyTerms, PositionTreatment, QuoteConvention, VariationFormula,
        };
        use nautilus_portfolio::{futures::FuturesMark, mixed::MixedMark};
        use rust_decimal::Decimal;

        use crate::modules::dated_mixed::{
            HistoricalMixedReplayConfig, MixedReplayAction, MixedSample,
        };
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let currency: Currency = "RUB".parse().unwrap();
        let venue = Venue::from("MOEX");
        let instrument = InstrumentId::from("STOCK.MOEX");
        let day = 86_400_000_000_000_u64;
        let start = UnixNanos::from(day);
        let trade = UnixNanos::from(day + 1);
        let end = UnixNanos::from(day * 2);
        let scope = FinancialScope {
            dataset: "mixed-json".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let wire = HistoricalMixedReplayConfig {
            schema: "nautilus-historical-mixed-replay/v1".into(),
            venue,
            dataset: scope.dataset.clone(),
            opening_cash_nanos: "1000000000000".into(),
            terms: vec![DatedTerms {
                id: "stock".into(),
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
                    price_increment: Decimal::ONE,
                    quotation: QuoteConvention::CurrencyPerUnit,
                    margin: MarginRates::default(),
                },
            }],
            actions: vec![MixedReplayAction::Financial(FinancialEvent {
                scope,
                event_id: "stock-fill".into(),
                source_sha256: "b".repeat(64),
                effective_at: trade,
                available_at: trade,
                sequence: 1,
                expected_revision: 0,
                action: FinancialAction::Fill {
                    position_id: "stock".into(),
                    instrument,
                    terms_id: "stock".into(),
                    treatment: PositionTreatment::Spot,
                    trade_id: "trade".into(),
                    delta: Decimal::ONE,
                    price: Decimal::from(100),
                    accrued_per_bond: None,
                    commission: ExactMoney {
                        currency,
                        amount_nanos: 0,
                    },
                },
            })],
            clearing: Vec::new(),
            samples: vec![MixedSample {
                at: end,
                marks: vec![MixedMark::Other(FuturesMark {
                    instrument,
                    terms_id: "stock".into(),
                    source_sha256: "c".repeat(64),
                    observed_at: if carried {
                        UnixNanos::from(day * 2 - 1)
                    } else {
                        end
                    },
                    available_at: end,
                    price: Decimal::from(120),
                    formula: VariationFormula::PriceDifferenceCurrentPointValue,
                })],
            }],
            max_mark_age_ns: u64::from(carried),
        };
        let mut invalid = wire.clone();
        invalid.schema = "unsupported".into();
        assert!(
            engine
                .add_historical_mixed_replay_json(&serde_json::to_string(&invalid).unwrap())
                .is_err()
        );
        let json = serde_json::to_string(&wire).unwrap();
        engine.add_historical_mixed_replay_json(&json).unwrap();
        for pass in 0..2 {
            engine.run(Some(start), Some(end), None, false).unwrap();
            let report: serde_json::Value =
                serde_json::from_str(&engine.mixed_run_reports_json().unwrap()).unwrap();
            let r = &report["accounts"][0];
            assert_eq!(r["complete"], true);
            assert_eq!(r["revision"], "1");
            assert_eq!(r["samples"][1]["cash_nanos"], "900000000000");
            assert_eq!(r["samples"][1]["equity_nanos"], "1020000000000");
            assert_eq!(r["performance"]["pnl_nanos"], "20000000000");
            let account = AccountId::from("MOEX-001");
            {
                let portfolio = engine.kernel.portfolio.borrow();
                assert_eq!(portfolio.net_position(&instrument), Decimal::ONE);
                assert!(portfolio.is_net_long(&instrument));
                assert!(!portfolio.is_completely_net_flat());
                assert_eq!(
                    portfolio
                        .net_position_for_account(&instrument, Some(&account))
                        .unwrap(),
                    Decimal::ONE
                );
                assert!(
                    portfolio
                        .is_completely_net_flat_for_account(Some(&AccountId::from("OTHER-001")))
                        .unwrap()
                );
                let samples = portfolio.snapshots(&account);
                assert_eq!(samples.len(), 2);
                assert!(samples[0].is_registration);
                assert!(!samples[0].is_stale);
                assert_eq!(samples[1].is_stale, carried);
                assert_eq!(
                    samples[1].stale_instruments,
                    if carried { vec![instrument] } else { vec![] }
                );
                let exact = engine.mixed_run_reports().remove(0).samples;
                assert!(
                    portfolio
                        .record_mixed_snapshot(&exact[1], &wire.samples[0].marks)
                        .is_err()
                );
                assert!(
                    portfolio
                        .restore_mixed_snapshots(&[(&exact[0], &[])])
                        .is_err()
                );
                assert_eq!(portfolio.snapshots(&account).len(), 2);
                assert_eq!(samples[1].balances[0].total, Money::from("900 RUB"));
                assert_eq!(samples[1].total_equity, vec![Money::from("1020 RUB")]);
                let analyzer = portfolio.try_analyzer().unwrap();
                assert!((analyzer.total_pnl(Some(&currency), None).unwrap() - 20.0).abs() < 1e-8);
                assert!(!analyzer.portfolio_returns().is_empty());
            }

            if pass == 1 {
                let mut exact = engine.mixed_run_reports().remove(0).samples;
                let final_mark = &wire.samples[0].marks;
                let mut restored = engine.kernel.portfolio.borrow_mut();
                let expected = restored.snapshots(&account)[1].total_equity.clone();
                restored.reset();
                exact[1].collateral.cash.amount_nanos += 1;
                assert!(
                    restored
                        .restore_mixed_snapshots(&[(&exact[0], &[]), (&exact[1], final_mark)])
                        .is_err()
                );
                assert!(restored.snapshots(&account).is_empty());
                exact[1].collateral.cash.amount_nanos -= 1;
                exact[1].at = UnixNanos::from(day * 2 + 1);
                assert!(
                    restored
                        .restore_mixed_snapshots(&[(&exact[0], &[]), (&exact[1], final_mark)])
                        .is_err()
                );
                assert!(restored.snapshots(&account).is_empty());
                let mut altered = exact[1].clone();
                altered.at = end;
                altered
                    .instrument_values
                    .as_mut()
                    .unwrap()
                    .get_mut(&instrument)
                    .unwrap()
                    .unrealized_nanos += 1;
                assert!(
                    restored
                        .restore_mixed_snapshots(&[(&exact[0], &[]), (&altered, final_mark)])
                        .is_err()
                );
                assert!(restored.snapshots(&account).is_empty());
                assert!(restored.total_pnl(&instrument).is_none());
                exact[1].at = end;
                restored
                    .restore_mixed_snapshots(&[(&exact[0], &[]), (&exact[1], final_mark)])
                    .unwrap();
                assert_eq!(
                    restored.realized_pnl(&instrument),
                    Some(Money::from("0 RUB"))
                );
                assert_eq!(
                    restored.unrealized_pnl(&instrument),
                    Some(Money::from("20 RUB"))
                );
                assert_eq!(restored.total_pnl(&instrument), Some(Money::from("20 RUB")));
                let exposure = Money::from("120 RUB");
                assert_eq!(
                    restored.net_exposure(&instrument, None, None, None),
                    Some(exposure)
                );
                assert_eq!(
                    restored
                        .net_exposures(&instrument.venue, Some(&account), None)
                        .unwrap()[&currency],
                    exposure
                );
                assert_eq!(
                    restored.mark_values(&instrument.venue, None)[&currency],
                    exposure
                );
                assert_eq!(
                    restored.equity(&instrument.venue, None)[&currency],
                    Money::from("1020 RUB")
                );
                assert!(
                    restored
                        .total_pnl_for_account(
                            &instrument,
                            None,
                            Some(&account),
                            Some(Currency::USD())
                        )
                        .is_none()
                );
                let totals = restored.total_pnls(&venue, Some(&account), None).unwrap();
                assert_eq!(totals[&currency], Money::from("20 RUB"));
                let latest = restored.build_snapshot(&account).unwrap();
                assert_eq!(latest.is_stale, carried);
                assert_eq!(latest.total_equity, expected);
            }
            engine.reset().unwrap();
            assert!(engine.kernel.portfolio.borrow().is_completely_net_flat());
            assert!(
                engine
                    .kernel
                    .portfolio
                    .borrow()
                    .snapshots(&account)
                    .is_empty()
            );
            assert!(engine.mixed_run_reports()[0].samples.is_empty());
        }
    }

    #[rstest::rstest]
    #[case::isolated(false)]
    #[case::shared_currencies(true)]
    fn moex_mixed_foreign_orders_reconcile_native_wallet_and_report_locks_on_reset(
        #[case] other_venue: bool,
    ) {
        use nautilus_model::{
            data::{OrderBookDelta, order::BookOrder},
            enums::BookAction,
            financial::{
                CashOrderIntent, DatedTerms, ExactMoney, MarginRates, MoneyTerms,
                PositionTreatment, QuoteConvention, Side, VariationFormula,
            },
        };
        use nautilus_portfolio::{
            futures::{FuturesFxMark, FuturesMark},
            mixed::MixedMark,
        };
        use rust_decimal::Decimal;

        use crate::modules::dated_mixed::{
            HistoricalMixedReplayConfig, MixedAutoMatchPolicy, MixedFxConversion,
            MixedReplayAction, MixedSample,
        };
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();

        if other_venue {
            let other = SimulatedVenueConfig::builder()
                .venue(Venue::from("OTHER"))
                .oms_type(OmsType::Netting)
                .account_type(AccountType::Margin)
                .book_type(BookType::L1_MBP)
                .starting_balances(vec![Money::from("50 USD"), Money::from("5 RUB")])
                .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                .build()
                .unwrap();
            engine.add_venue(other).unwrap();
        }
        let venue = Venue::from("MOEX");
        let rub: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let stock = InstrumentId::from("USDSTOCK.MOEX");
        let day = 86_400_000_000_000_u64;
        let at = |offset: u64| UnixNanos::from(day + offset);
        let money = |currency, amount: i128| ExactMoney {
            currency,
            amount_nanos: amount * 1_000_000_000,
        };
        let delta = |seq: u64, price: &str, offset: u64| {
            MixedReplayAction::MarketDelta(OrderBookDelta::new(
                stock,
                BookAction::Add,
                BookOrder::new(OrderSide::Sell, Price::from(price), Quantity::from(1), seq),
                0,
                seq,
                at(offset),
                at(offset),
            ))
        };
        let sample = |offset: u64, price: Option<i64>| {
            let time = at(offset);
            let mut marks = vec![MixedMark::Fx(FuturesFxMark {
                currency: usd,
                source_sha256: "d".repeat(64),
                observed_at: if other_venue { at(offset - 1) } else { time },
                available_at: time,
                rub_per_unit: Decimal::from(90),
            })];

            if let Some(price) = price {
                marks.push(MixedMark::Other(FuturesMark {
                    instrument: stock,
                    terms_id: "stock".into(),
                    source_sha256: "d".repeat(64),
                    observed_at: time,
                    available_at: time,
                    price: Decimal::from(price),
                    formula: VariationFormula::PriceDifferenceCurrentPointValue,
                }));
            }
            MixedSample { at: time, marks }
        };
        let wire = HistoricalMixedReplayConfig {
            schema: "nautilus-historical-mixed-replay/v1".into(),
            venue,
            dataset: "mixed-foreign-engine".into(),
            opening_cash_nanos: "1000000000000".into(),
            terms: vec![DatedTerms {
                id: "stock".into(),
                instrument: stock,
                effective_from: at(0),
                effective_to: None,
                available_at: at(0),
                source_sha256: "a".repeat(64),
                supersedes: None,
                money: MoneyTerms {
                    currency: usd,
                    lot_size: Decimal::ONE,
                    quantity_increment: Decimal::ONE,
                    price_increment: Decimal::ONE,
                    quotation: QuoteConvention::CurrencyPerUnit,
                    margin: MarginRates::default(),
                },
            }],
            actions: vec![
                MixedReplayAction::FxConversion(MixedFxConversion {
                    id: "buy-usd".into(),
                    at: at(1),
                    available_at: at(1),
                    source_sha256: "b".repeat(64),
                    foreign: money(usd, 10),
                    rub_per_unit: Decimal::from(90),
                    commission: money(rub, 0),
                }),
                MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                    instrument: stock,
                    at: at(2),
                    fee_per_unit: money(usd, 1),
                    source_sha256: "c".repeat(64),
                    max_age_ns: 1,
                }),
                MixedReplayAction::ReserveCash(CashOrderIntent {
                    id: "buy".into(),
                    position_id: "stock".into(),
                    instrument: stock,
                    terms_id: "stock".into(),
                    source_sha256: "a".repeat(64),
                    treatment: PositionTreatment::Spot,
                    side: Side::Buy,
                    quantity: Decimal::from(2),
                    limit: Decimal::from(4),
                    fee_bound: money(usd, 2),
                    at: at(2),
                    expires_at: at(8),
                }),
                delta(1, "3", 3),
                delta(2, "5", 4),
                delta(3, "4", 5),
            ],
            clearing: vec![],
            samples: vec![sample(2, None), sample(3, Some(3)), sample(8, Some(4))],
            max_mark_age_ns: u64::from(other_venue),
        };
        engine
            .add_historical_mixed_replay_json(&serde_json::to_string(&wire).unwrap())
            .unwrap();
        let mut prior = None;
        for _ in 0..2 {
            engine.run(Some(at(0)), Some(at(8)), None, false).unwrap();
            let report: serde_json::Value =
                serde_json::from_str(&engine.mixed_run_reports_json().unwrap()).unwrap();
            let account = &report["accounts"][0];
            assert_eq!(account["complete"], true);
            assert_eq!(account["revision"], "3");
            let samples = account["samples"].as_array().unwrap();
            assert_eq!(samples.len(), 4);
            for (index, total, locked) in [
                (0, "0", None),
                (1, "10000000000", Some("10000000000")),
                (2, "6000000000", Some("5000000000")),
                (3, "1000000000", None),
            ] {
                assert_eq!(samples[index]["foreign_cash"][0]["currency"], "USD");
                assert_eq!(samples[index]["foreign_cash"][0]["amount_nanos"], total);
                let reserves = samples[index]["foreign_cash_reserves"].as_array().unwrap();
                if let Some(locked) = locked {
                    assert_eq!(reserves.len(), 1);
                    assert_eq!(reserves[0]["currency"], "USD");
                    assert_eq!(reserves[0]["amount_nanos"], locked);
                } else {
                    assert!(reserves.is_empty());
                }
            }
            assert_eq!(samples[1]["equity_nanos"], "1000000000000");
            assert_eq!(samples[3]["equity_nanos"], "910000000000");
            {
                let cache = engine.kernel.cache.borrow();
                let native = cache.account_for_venue(&venue).unwrap();
                let balance = native.balance(Some(usd)).unwrap();
                assert_eq!(balance.total, Money::from("1 USD"));
                assert_eq!(balance.free, balance.total);
                assert!(balance.locked.is_zero());
                assert_eq!(
                    native.balance(Some(rub)).unwrap().total,
                    Money::from("100 RUB")
                );
            }

            {
                let portfolio = engine.kernel.portfolio.borrow();
                let snapshots = portfolio.snapshots(&AccountId::from("MOEX-001"));
                assert_eq!(snapshots.len(), 4);
                assert_eq!(snapshots[1].balances[1].locked, Money::from("10 USD"));
                assert_eq!(snapshots[2].balances[1].locked, Money::from("5 USD"));
                assert_eq!(snapshots[3].total_equity, vec![Money::from("910 RUB")]);
                let analyzer = portfolio.try_analyzer().unwrap();
                assert_eq!(snapshots[3].is_stale, other_venue);

                if other_venue {
                    assert_eq!(snapshots[3].stale_currencies, vec![usd]);
                    assert_eq!(analyzer.account_balances[&usd], Money::from("50 USD"));
                    assert_eq!(
                        analyzer.account_balances_starting[&usd],
                        Money::from("50 USD")
                    );
                    assert_eq!(analyzer.account_balances[&rub], Money::from("915 RUB"));
                } else {
                    assert_eq!(analyzer.currencies(), vec![&rub]);
                }
                assert!((analyzer.total_pnl(Some(&rub), None).unwrap() + 90.0).abs() < 1e-8);
            }

            if let Some(previous) = &prior {
                assert_eq!(previous, &report);
            }
            prior = Some(report);
            engine.reset().unwrap();
            assert!(engine.mixed_run_reports()[0].samples.is_empty());
        }
    }

    #[rstest]
    #[case(false, false, false)]
    #[case(true, false, false)]
    #[case(false, true, false)]
    #[case(false, true, true)]
    fn moex_cash_schedule_futures_equity_without_market_data(
        #[case] future_only: bool,
        #[case] funded: bool,
        #[case] insufficient: bool,
    ) {
        use nautilus_model::financial::{
            CashReason, DatedTerms, ExactMoney, FuturesClearingMark, FuturesClearingSession,
            MarginRates, MoneyTerms, QuoteConvention, VariationFormula,
        };
        use nautilus_portfolio::futures::FuturesMark;
        use rust_decimal::Decimal;

        use crate::modules::dated_futures_clearing::{
            DatedFuturesClearingModule, ScheduledFuturesFill,
        };
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let account = AccountId::from("MOEX-001");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("FUT.MOEX");
        let day = 86_400_000_000_000_u64;
        let start = UnixNanos::from(day + 1);
        let trade = UnixNanos::from(day + 2);
        let middle = UnixNanos::from(2 * day);
        let clearing = UnixNanos::from(2 * day + 1);
        let end = UnixNanos::from(3 * day);
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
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
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        };
        let fill = ScheduledFuturesFill {
            id: "open".into(),
            source_sha256: "b".repeat(64),
            at: trade,
            available_at: trade,
            position_id: "long".into(),
            instrument,
            terms_id: "future".into(),
            formula,
            delta: Decimal::ONE,
            price: Decimal::from(100),
            commission: money(0),
        };
        let session = FuturesClearingSession {
            id: "day".into(),
            at: clearing,
            marks: vec![FuturesClearingMark {
                perpetual: None,
                instrument,
                terms_id: "future".into(),
                source_sha256: "a".repeat(64),
                available_at: clearing,
                price: Decimal::from(110),
                formula,
            }],
        };
        let mark = |at, price| FuturesMark {
            instrument,
            terms_id: "future".into(),
            source_sha256: "c".repeat(64),
            observed_at: at,
            available_at: at,
            price: Decimal::from(price),
            formula,
        };
        let marks = if future_only {
            vec![mark(end, 120_i64)]
        } else {
            vec![mark(middle, 110_i64), mark(end, 105_i64)]
        };
        let module = DatedFuturesClearingModule::new(
            venue,
            account,
            "futures-equity".into(),
            money(1000),
            vec![terms],
            vec![fill],
            vec![session],
        )
        .unwrap()
        .with_equity_sampling(marks, 0)
        .unwrap();
        let module = if funded {
            use crate::modules::dated_cash::DatedCashAdjustment;
            let adjustment = |id: &str, at, amount| DatedCashAdjustment {
                event_id: id.into(),
                effective_at: at,
                available_at: start,
                source_sha256: "c".repeat(64),
                reason: CashReason::Transfer,
                amount: money(amount),
            };
            let mut withdrawal = adjustment("withdrawal", end, -150);
            if insufficient {
                withdrawal.effective_at = middle;
                withdrawal.amount.amount_nanos = -1_050_000_000_001;
            }
            module
                .with_cash_adjustments(vec![adjustment("deposit", middle, 200), withdrawal])
                .unwrap()
        } else {
            module
        };
        let module = Rc::new(module);
        let final_equity = if funded { 1100 } else { 1050 };
        engine
            .add_venue(
                SimulatedVenueConfig::builder()
                    .venue(venue)
                    .oms_type(OmsType::Netting)
                    .account_type(AccountType::Margin)
                    .book_type(BookType::L1_MBP)
                    .starting_balances(vec![Money::from("1000 RUB")])
                    .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                    .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
                    .build()
                    .unwrap(),
            )
            .unwrap();

        for _ in 0..2 {
            let result = engine.run(Some(start), Some(end), None, false);
            if insufficient {
                let error = result.unwrap_err();
                assert!(
                    format!("{error:#}").contains("cash movement exceeds free futures collateral"),
                    "{error:#}"
                );
                let projection = module.projection();
                assert_eq!(projection.balance(currency), Some(money(1000).amount_nanos));
                assert_eq!(projection.net_transfers_at(currency, middle).unwrap(), None);
                let cache = engine.kernel.cache.borrow();
                let wallet = cache.account(&account).unwrap();
                assert_eq!(
                    wallet.balance(Some(currency)).unwrap().total,
                    Money::from("1000 RUB")
                );
                return;
            }

            if future_only {
                let error = result.unwrap_err();
                assert!(
                    format!("{error:#}").contains("no visible futures valuation mark"),
                    "{error:#}"
                );
                return;
            }
            result.unwrap();
            assert_eq!(
                module.projection().balance(currency),
                Some(money(if funded { 1150 } else { 1100 }).amount_nanos)
            );
            {
                let portfolio = engine.kernel.portfolio.borrow();
                let expected = Some((currency, money(100).amount_nanos));
                assert_eq!(portfolio.posted_variation_margin(&account, None), expected);
                assert_eq!(
                    portfolio.posted_variation_margin(&account, Some(instrument)),
                    expected
                );
                assert_eq!(
                    portfolio.posted_variation_margin(
                        &account,
                        Some(InstrumentId::from("UNKNOWN.MOEX"))
                    ),
                    None
                );
                let samples = portfolio.snapshots(&account);
                assert_eq!(samples.len(), 3);
                assert!(samples[0].is_registration);
                assert_eq!(samples[0].ts_event, start);
                assert_eq!(samples[1].ts_event, middle);
                assert_eq!(samples[2].ts_event, end);
                assert_eq!(samples[0].total_equity, vec![Money::from("1000 RUB")]);
                assert_eq!(
                    samples[1].total_equity,
                    vec![Money::from(if funded { "1300 RUB" } else { "1100 RUB" })]
                );
                assert_eq!(
                    samples[2].total_equity,
                    vec![Money::from(if funded { "1100 RUB" } else { "1050 RUB" })]
                );
                let analyzer = portfolio.try_analyzer().unwrap();
                assert!((analyzer.total_pnl(Some(&currency), None).unwrap() - 50.0).abs() < 1e-8);
                assert!(!analyzer.portfolio_returns().is_empty());
                if funded {
                    let values: Vec<_> = analyzer.portfolio_returns().values().copied().collect();
                    assert_eq!(values.len(), 2);
                    assert!((values[0] - 0.1).abs() < 1e-12);
                    assert!((values[1] + 50.0 / 1300.0).abs() < 1e-12);
                }
            }
            let reports = engine.futures_run_reports().unwrap();
            assert_eq!(reports.len(), 1);
            let report = &reports[0];
            assert_eq!(report.at, end);
            assert!(!report.cash_default && !report.failed);
            assert_eq!(report.cash_debt_nanos, 0);
            let exact = report.valuation.as_ref().unwrap();
            assert_eq!(exact.equity_nanos, money(final_equity).amount_nanos);
            assert_eq!(exact.unrealized_nanos, money(-50).amount_nanos);
            assert_eq!(
                exact.exposures[0].gross_notional_nanos,
                money(1050).amount_nanos
            );
            let drawdown = report.sampled_drawdown.as_ref().unwrap();
            assert_eq!(drawdown.samples, 3);
            assert_eq!(drawdown.peak_equity_nanos, money(1100).amount_nanos);
            assert_eq!(drawdown.max_drawdown_nanos, money(50).amount_nanos);
            let json = engine.futures_run_reports_json().unwrap();
            let wire: serde_json::Value = serde_json::from_str(&json).unwrap();
            assert_eq!(wire["schema"], "nautilus-futures-run-report/v1");
            assert_eq!(
                wire["accounts"][0]["valuation"]["equity_nanos"],
                money(final_equity).amount_nanos.to_string()
            );
            assert_eq!(
                wire["accounts"][0]["sampled_drawdown"]["max_drawdown_nanos"],
                "50000000000"
            );
            assert_eq!(
                wire["accounts"][0]["valuation"]["exposures"][0]["gross_quantity"],
                "1"
            );
            assert_eq!(engine.futures_run_reports_json().unwrap(), json);
            engine.reset().unwrap();
            assert!(
                engine
                    .kernel
                    .portfolio
                    .borrow()
                    .snapshots(&account)
                    .is_empty()
            );
            assert_eq!(module.projection().revision(), 0);
        }
    }

    #[rstest]
    #[case(false, false)]
    #[case(true, false)]
    #[case(false, true)]
    fn moex_cash_schedule_futures_margin_call_cancels_pending_orders(
        #[case] liquidate: bool,
        #[case] default: bool,
    ) {
        use nautilus_model::financial::{
            DatedTerms, ExactMoney, FuturesCashMarginStatus, FuturesClearingMark,
            FuturesClearingSession, FuturesOrderIntent, MarginRates, MoneyTerms, QuoteConvention,
            Side, VariationFormula,
        };
        use rust_decimal::Decimal;

        use crate::modules::dated_futures_clearing::{
            DatedFuturesClearingModule, ScheduledFuturesFill, ScheduledFuturesOrderAction,
        };
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let account = AccountId::from("MOEX-001");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        };
        let order = |id: &str, position_id: &str, side| FuturesOrderIntent {
            id: id.into(),
            position_id: position_id.into(),
            instrument,
            terms_id: "future".into(),
            source_sha256: "a".repeat(64),
            formula,
            side,
            quantity: Decimal::ONE,
            limit: Decimal::from(100),
            fee_bound: money(0),
            at: 2_u64.into(),
            expires_at: 9_u64.into(),
        };
        let fill = ScheduledFuturesFill {
            id: "short-fill".into(),
            source_sha256: "b".repeat(64),
            at: 3_u64.into(),
            available_at: 3_u64.into(),
            position_id: "short".into(),
            instrument,
            terms_id: "future".into(),
            formula,
            delta: -Decimal::ONE,
            price: Decimal::from(100),
            commission: money(0),
        };
        let session = FuturesClearingSession {
            id: "stress".into(),
            at: 4_u64.into(),
            marks: vec![FuturesClearingMark {
                perpetual: None,
                instrument,
                terms_id: "future".into(),
                source_sha256: "a".repeat(64),
                available_at: 4_u64.into(),
                price: Decimal::from(if default { 160 } else { 140 }),
                formula,
            }],
        };
        let mut fills = vec![fill];
        let mut liquidation_ids = std::collections::BTreeSet::new();

        if liquidate {
            fills.push(ScheduledFuturesFill {
                id: "forced-close".into(),
                source_sha256: "c".repeat(64),
                at: 5_u64.into(),
                available_at: 5_u64.into(),
                position_id: "short".into(),
                instrument,
                terms_id: "future".into(),
                formula,
                delta: Decimal::ONE,
                price: Decimal::from(140),
                commission: money(1),
            });
            liquidation_ids.insert("forced-close".into());
        }
        let module = Rc::new(
            DatedFuturesClearingModule::new(
                venue,
                account,
                "margin-call".into(),
                money(500),
                vec![terms],
                fills,
                vec![session],
            )
            .unwrap()
            .with_order_schedule_and_liquidations(
                vec![
                    ScheduledFuturesOrderAction::Reserve(order("open", "short", Side::Sell)),
                    ScheduledFuturesOrderAction::Reserve(order("pending", "other", Side::Buy)),
                ],
                std::collections::BTreeMap::from([("short-fill".into(), "open".into())]),
                liquidation_ids,
            )
            .unwrap()
            .with_margin_call_cancellation(),
        );
        engine
            .add_venue(
                SimulatedVenueConfig::builder()
                    .venue(venue)
                    .oms_type(OmsType::Netting)
                    .account_type(AccountType::Margin)
                    .book_type(BookType::L1_MBP)
                    .starting_balances(vec![Money::from("500 RUB")])
                    .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                    .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
                    .build()
                    .unwrap(),
            )
            .unwrap();

        for _ in 0..2 {
            let result = engine.run(Some(1_u64.into()), Some(10_u64.into()), None, false);
            if default {
                assert!(format!("{:#}", result.unwrap_err()).contains("futures cash default"));
                let outcome = module
                    .cash_default()
                    .expect("retain actual default journal");
                assert_eq!(outcome.at, UnixNanos::from(4_u64));
                assert_eq!(outcome.acknowledged_revision, 1);
                assert_eq!(outcome.projection.revision(), 2);
                assert_eq!(outcome.collateral.cash, money(-100));
                assert_eq!(
                    outcome.collateral.cash_status(),
                    FuturesCashMarginStatus::NegativeCash
                );
                assert_eq!(outcome.collateral.order_reserve, money(0));
                assert_eq!(
                    outcome.projection.position("short").unwrap().quantity(),
                    -Decimal::ONE
                );
                assert_eq!(outcome.margin_calls.len(), 1);
                assert_eq!(
                    outcome.margin_calls[0].canceled_orders,
                    vec!["pending".to_string()]
                );
                let reports = engine.futures_run_reports().unwrap();
                assert_eq!(reports.len(), 1);
                let report = &reports[0];
                assert!(report.cash_default && report.failed);
                assert_eq!(report.at, UnixNanos::from(4_u64));
                assert_eq!(report.cash_debt_nanos, money(100).amount_nanos);
                assert_eq!(report.acknowledged_revision, 1);
                assert_eq!(report.revision, 2);
                assert_eq!(report.residual[0].quantity, -Decimal::ONE);
                assert!(report.valuation.is_none() && report.valuation_error.is_some());
                assert!(report.sampled_drawdown.is_none());
                let wire: serde_json::Value =
                    serde_json::from_str(&engine.futures_run_reports_json().unwrap()).unwrap();
                let account = &wire["accounts"][0];
                assert_eq!(account["cash_default"], true);
                assert_eq!(account["cash_debt_nanos"], "100000000000");
                assert_eq!(account["collateral"]["status"], "negative_cash");
                assert_eq!(account["collateral"]["cash_nanos"], "-100000000000");
                assert_eq!(account["at_ns"], "4");
                assert_eq!(account["acknowledged_revision"], "1");
                assert_eq!(account["revision"], "2");
                assert_eq!(account["residual"][0]["quantity"], "-1");
                assert_eq!(account["margin_calls"][0]["canceled_orders"][0], "pending");
                assert!(account["valuation"].is_null());
                assert!(account["valuation_error"].is_string());
                // Native wallet and committed journal remain at the last
                // acknowledged boundary, not a fictional zero-cash settlement.
                assert_eq!(module.projection().revision(), 1);
                {
                    let cache = engine.kernel.cache.borrow();
                    let native = cache.account_for_venue(&venue).unwrap();
                    assert_eq!(
                        native.balance(Some(currency)).unwrap().total,
                        Money::from("500 RUB")
                    );
                }
                engine.reset().unwrap();
                assert!(module.cash_default().is_none());
                assert_eq!(module.projection().revision(), 0);
                continue;
            }
            result.unwrap();
            assert!(module.cash_default().is_none());
            let calls = module.margin_calls();
            assert_eq!(calls.len(), 1);
            let call = &calls[0];
            assert_eq!(call.at, UnixNanos::from(4_u64));
            assert_eq!(call.status, FuturesCashMarginStatus::MaintenanceDeficit);
            assert_eq!(call.collateral_before_cancel.cash, money(100));
            assert_eq!(call.collateral_before_cancel.order_reserve, money(150));
            assert_eq!(call.collateral_after_cancel.order_reserve, money(0));
            assert_eq!(
                call.collateral_after_cancel.position_maintenance,
                money(120)
            );
            assert_eq!(call.canceled_orders, vec!["pending".to_string()]);
            assert_eq!(
                module.projection().position("short").unwrap().quantity(),
                if liquidate {
                    Decimal::ZERO
                } else {
                    -Decimal::ONE
                }
            );
            {
                let cache = engine.kernel.cache.borrow();
                let native = cache.account_for_venue(&venue).unwrap();
                let balance = native.balance(Some(currency)).unwrap();
                if liquidate {
                    assert_eq!(balance.total, Money::from("99 RUB"));
                    assert!(balance.locked.is_zero());
                    assert_eq!(balance.free, balance.total);
                } else {
                    assert_eq!(balance.total, Money::from("100 RUB"));
                    assert_eq!(balance.locked, balance.total);
                    assert!(balance.free.is_zero());
                }
            }
            engine.reset().unwrap();
            assert!(module.margin_calls().is_empty());
        }
    }

    #[rstest]
    #[case(false, false, false, false, false)]
    #[case(true, false, false, false, false)]
    #[case(true, true, false, false, false)]
    #[case(true, false, true, true, false)]
    #[case(true, false, true, false, false)]
    #[case(true, true, true, false, false)]
    #[case(true, false, true, true, true)]
    #[case(true, false, true, false, true)]
    #[case(true, true, true, false, true)]
    fn moex_cash_schedule_historical_futures_json_configuration(
        #[case] terminal: bool,
        #[case] short: bool,
        #[case] physical: bool,
        #[case] marked: bool,
        #[case] fx: bool,
    ) {
        use nautilus_model::financial::{
            DatedTerms, DeliveryConvention, DeliveryTarget, ExactMoney, FuturesClearingMark,
            FuturesClearingSession, MarginRates, MoneyTerms, PhysicalDelivery, PositionTreatment,
            QuoteConvention, VariationFormula,
        };
        use nautilus_portfolio::futures::FuturesFxMark;
        use rust_decimal::Decimal;

        use crate::modules::dated_futures_clearing::{
            HistoricalFuturesMark, HistoricalFuturesReplayConfig, HistoricalFuturesSamplingConfig,
            ScheduledFuturesExpiry, ScheduledFuturesFill,
        };
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        };
        let fill = |id: &str, at: u64, delta: i64, price: i64| ScheduledFuturesFill {
            id: id.into(),
            source_sha256: "b".repeat(64),
            at: at.into(),
            available_at: at.into(),
            position_id: "long".into(),
            instrument,
            terms_id: "future".into(),
            formula,
            delta: Decimal::from(delta),
            price: Decimal::from(price),
            commission: money(2),
        };
        let security = InstrumentId::from("SHARE.MOEX");
        let foreign: Currency = "CNY".parse().unwrap();
        let mut terms_inventory = vec![terms];
        if physical && !fx {
            terms_inventory.push(DatedTerms {
                id: "share".into(),
                instrument: security,
                effective_from: 1_u64.into(),
                effective_to: None,
                available_at: 1_u64.into(),
                source_sha256: "c".repeat(64),
                supersedes: None,
                money: MoneyTerms {
                    currency,
                    lot_size: Decimal::ONE,
                    quantity_increment: Decimal::ONE,
                    price_increment: Decimal::ONE,
                    quotation: QuoteConvention::CurrencyPerUnit,
                    margin: MarginRates::default(),
                },
            });
        }
        let delivery = physical.then(|| PhysicalDelivery {
            target: if fx {
                DeliveryTarget::Currency { currency: foreign }
            } else {
                DeliveryTarget::Position {
                    position_id: "delivered-share".into(),
                    instrument: security,
                    terms_id: "share".into(),
                    treatment: PositionTreatment::Spot,
                    expiry: None,
                }
            },
            convention: DeliveryConvention::StrikeBasis,
            units_per_contract: Decimal::TEN,
            basis_price: Decimal::from(120),
            underlying_point_value: Decimal::ONE,
        });
        let direction = if short { -1 } else { 1 };
        let mut fills = vec![fill("open", 2, direction, 100)];
        if !terminal {
            fills.push(fill("close", 5, -direction, 120));
        }
        let config = HistoricalFuturesReplayConfig {
            schema: "nautilus-historical-futures-replay/v1".into(),
            venue,
            dataset: "json-fixture".into(),
            opening_cash_nanos: money(if physical { 2000 } else { 1000 })
                .amount_nanos
                .to_string(),
            terms: terms_inventory,
            fills,
            option_fills: vec![],
            option_settlements: vec![],
            expiry_settlements: if terminal {
                vec![ScheduledFuturesExpiry {
                    id: "final".into(),
                    instrument,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    at: 5_u64.into(),
                    available_at: 5_u64.into(),
                    price: Decimal::from(120),
                    formula,
                    fee_per_contract: Decimal::from(2),
                    delivery,
                }]
            } else {
                vec![]
            },
            sessions: vec![FuturesClearingSession {
                id: "day".into(),
                at: 3_u64.into(),
                marks: vec![FuturesClearingMark {
                    perpetual: None,
                    instrument,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    available_at: 3_u64.into(),
                    price: Decimal::from(110),
                    formula,
                }],
            }],
            cash_adjustments: vec![],
            order_actions: vec![],
            fill_orders: std::collections::BTreeMap::new(),
            liquidation_fills: std::collections::BTreeSet::new(),
            cancel_on_margin_call: true,
            equity_sampling: marked.then(|| HistoricalFuturesSamplingConfig {
                marks: if fx {
                    vec![]
                } else {
                    vec![HistoricalFuturesMark {
                        instrument: security,
                        terms_id: "share".into(),
                        source_sha256: "d".repeat(64),
                        observed_at: 6_u64.into(),
                        available_at: 6_u64.into(),
                        price: Decimal::from(125),
                        formula,
                    }]
                },
                fx_marks: if fx {
                    vec![FuturesFxMark {
                        currency: foreign,
                        source_sha256: "d".repeat(64),
                        observed_at: 6_u64.into(),
                        available_at: 6_u64.into(),
                        rub_per_unit: Decimal::from(125),
                    }]
                } else {
                    vec![]
                },
                max_age_ns: 0,
            }),
        };
        let json = serde_json::to_string(&config).unwrap();
        let mut bad = config.clone();
        bad.schema = "unsupported".into();
        assert!(
            engine
                .add_historical_futures_replay_json(&serde_json::to_string(&bad).unwrap())
                .is_err()
        );

        if terminal {
            let mut bad = config.clone();
            bad.fills.push(fill("late", 5, -direction, 120));
            assert!(engine.add_historical_futures_replay(bad).is_err());
            let mut bad = config.clone();
            bad.expiry_settlements[0].available_at = 6_u64.into();
            assert!(engine.add_historical_futures_replay(bad).is_err());
        }

        if fx && marked {
            let mut bad = config.clone();
            bad.equity_sampling.as_mut().unwrap().fx_marks[0].rub_per_unit = Decimal::ZERO;
            assert!(engine.add_historical_futures_replay(bad).is_err());
        }
        let mut bad = config;
        bad.opening_cash_nanos = "-1".into();
        assert!(engine.add_historical_futures_replay(bad).is_err());
        assert!(engine.list_venues().is_empty());
        engine.add_historical_futures_replay_json(&json).unwrap();
        assert_eq!(engine.list_venues(), vec![venue]);
        assert!(engine.add_historical_futures_replay_json(&json).is_err());
        for _ in 0..2 {
            let result = engine.run(Some(1_u64.into()), Some(6_u64.into()), None, false);
            if physical && short {
                assert!(format!("{:#}", result.unwrap_err()).contains(if fx {
                    "insufficient owned currency"
                } else {
                    "insufficient owned securities"
                }));

                if fx {
                    let cache = engine.kernel.cache.borrow();
                    let account = cache.account_for_venue(&venue).unwrap();
                    assert_eq!(
                        account.balance(Some(foreign)).unwrap().total,
                        Money::zero(foreign)
                    );
                }
                engine.reset().unwrap();
                continue;
            }
            result.unwrap();
            let wire: serde_json::Value =
                serde_json::from_str(&engine.futures_run_reports_json().unwrap()).unwrap();
            let report = &wire["accounts"][0];
            assert_eq!(report["account"], "MOEX-001");
            assert_eq!(report["revision"], "3");
            let expected = if physical {
                "996000000000"
            } else if short {
                "796000000000"
            } else {
                "1196000000000"
            };
            assert_eq!(report["collateral"]["cash_nanos"], expected);
            if fx {
                let cash = &report["foreign_cash"][0];
                assert_eq!(cash["currency"], "CNY");
                assert_eq!(cash["amount_nanos"], "10000000000");
                assert!(report["delivered_positions"].as_array().unwrap().is_empty());
                {
                    let cache = engine.kernel.cache.borrow();
                    let account = cache.account_for_venue(&venue).unwrap();
                    let balance = account.balance(Some(foreign)).unwrap();
                    assert_eq!(balance.total, Money::from("10 CNY"));
                    assert_eq!(balance.free, balance.total);
                    assert!(balance.locked.is_zero());
                }

                if marked {
                    assert_eq!(report["valuation"]["equity_nanos"], "2246000000000");
                    assert_eq!(
                        report["valuation"]["foreign_cash_value_nanos"],
                        "1250000000000"
                    );
                    assert_eq!(report["valuation"]["available_cash_nanos"], expected);
                } else {
                    assert!(report["valuation"].is_null());
                    assert!(report["valuation_error"].is_string());
                }
            } else if physical {
                let delivered = &report["delivered_positions"][0];
                assert_eq!(delivered["instrument"], "SHARE.MOEX");
                assert_eq!(delivered["quantity"], "10");
                assert_eq!(delivered["basis_nanos"], "1200000000000");
                if marked {
                    assert_eq!(report["valuation"]["equity_nanos"], "2246000000000");
                    assert_eq!(
                        report["valuation"]["delivered_security_value_nanos"],
                        "1250000000000"
                    );
                    assert_eq!(report["valuation"]["available_cash_nanos"], expected);
                    assert_eq!(report["valuation"]["unrealized_nanos"], "50000000000");
                } else {
                    assert!(report["valuation"].is_null());
                    assert!(report["valuation_error"].is_string());
                }
            } else {
                assert_eq!(report["valuation"]["equity_nanos"], expected);
                assert!(report["delivered_positions"].as_array().unwrap().is_empty());
            }
            assert_eq!(report["collateral"]["position_initial_nanos"], "0");
            assert_eq!(report["collateral"]["position_maintenance_nanos"], "0");
            assert_eq!(report["residual"].as_array().unwrap().len(), 0);
            engine.reset().unwrap();
        }
    }

    type OptionCashLifecycleCase = (bool, bool, bool, bool, i128, bool, u64, u64);

    #[rstest]
    #[case((false, false, false, true, 1045, false, 0, 6))]
    #[case((false, true, false, true, 945, false, 0, 6))]
    #[case((false, false, true, true, 977, false, 0, 6))]
    #[case((true, false, false, true, 1045, false, 0, 6))]
    #[case((true, true, false, true, 945, false, 0, 6))]
    #[case((true, false, true, true, 977, false, 0, 6))]
    #[case((false, false, false, false, 0, false, 0, 6))]
    #[case((false, false, false, true, 1045, true, 0, 6))]
    #[case((false, true, false, true, 945, true, 0, 6))]
    #[case((true, false, false, true, 1045, true, 0, 6))]
    #[case((true, true, false, true, 945, true, 0, 6))]
    #[case((false, false, false, true, 1045, true, 7, 4))]
    #[case((false, true, false, true, 945, true, 7, 4))]
    #[case((false, false, false, true, 1045, true, 3, 4))]
    #[case((false, true, false, true, 945, true, 3, 4))]
    #[case((false, false, false, true, 1045, false, 7, 6))]
    #[case((false, true, false, true, 945, false, 7, 6))]
    #[case((false, false, false, true, 1045, false, 7, 8))]
    #[case((false, true, false, true, 945, false, 7, 8))]
    #[case((false, false, false, true, 1045, false, 5, 6))]
    #[case((false, false, false, true, 0, false, 7, 8))]
    fn moex_cash_schedule_historical_option_cash_lifecycle(#[case] input: OptionCashLifecycleCase) {
        use nautilus_model::financial::{
            DatedTerms, ExactMoney, ExerciseAction, ExerciseStyle, FuturesClearingMark,
            FuturesClearingSession, MarginRates, MoneyTerms, OptionKind, PositionTreatment,
            QuoteConvention, SettlementMode, TerminalContract, TerminalSettlement,
            VariationFormula,
        };
        use rust_decimal::Decimal;

        use crate::modules::dated_futures_clearing::{
            HistoricalFuturesMark, HistoricalFuturesReplayConfig, HistoricalFuturesSamplingConfig,
            ScheduledDeferredPremium, ScheduledOptionFill, ScheduledOptionSettlement,
        };

        let (margined, short, lapse, confirmed, expected_cash, pre_expiry, payment_at, end) = input;
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("OPT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let treatment = if margined {
            PositionTreatment::MarginedOption(formula)
        } else {
            PositionTreatment::PremiumOption
        };
        let terms = DatedTerms {
            id: "option".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: if margined {
                    QuoteConvention::Points {
                        tick_value: Decimal::ONE,
                    }
                } else {
                    QuoteConvention::CurrencyPerUnit
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(100)),
                    initial_sell: Some(Decimal::from(200)),
                    maintenance_buy: Some(Decimal::from(80)),
                    maintenance_sell: Some(Decimal::from(150)),
                },
            },
        };
        let fill = ScheduledOptionFill {
            id: "trade".into(),
            instrument,
            position_id: "option-cycle".into(),
            terms_id: "option".into(),
            source_sha256: "b".repeat(64),
            at: 2_u64.into(),
            cutoff: 5_u64.into(),
            treatment,
            delta: Decimal::from(if short { -1 } else { 1 }),
            price: Decimal::from(20),
            commission: money(2),
            deferred_premium: (payment_at != 0).then(|| ScheduledDeferredPremium {
                claim_id: "premium-1".into(),
                payment_at: payment_at.into(),
                source_sha256: "d".repeat(64),
            }),
        };
        let terminal = ScheduledOptionSettlement {
            at: 5_u64.into(),
            available_at: 5_u64.into(),
            source_sha256: "a".repeat(64),
            instruction: TerminalSettlement {
                position_id: "option-cycle".into(),
                instrument,
                terms_id: "option".into(),
                authorization_id: "exchange-final".into(),
                settlement_at: 5_u64.into(),
                mode: SettlementMode::Cash,
                settlement_fee_per_contract: Decimal::ONE,
                contract: TerminalContract::Option {
                    kind: OptionKind::Call,
                    style: ExerciseStyle::European,
                    action: if lapse {
                        ExerciseAction::Lapse
                    } else if short {
                        ExerciseAction::Assignment
                    } else {
                        ExerciseAction::Exercise
                    },
                    decision_at: 5_u64.into(),
                    cutoff: 5_u64.into(),
                    strike: Decimal::from(100),
                    settlement_price: Decimal::from(if lapse { 90 } else { 170 }),
                    units_per_contract: Decimal::ONE,
                    underlying_point_value: Decimal::ONE,
                    exercise_fee_per_contract: Decimal::from(2),
                },
                delivery: None,
            },
        };
        let config = HistoricalFuturesReplayConfig {
            schema: "nautilus-historical-futures-replay/v1".into(),
            venue,
            dataset: "option-lifecycle".into(),
            opening_cash_nanos: money(if payment_at != 0 && expected_cash == 0 {
                21
            } else {
                1000
            })
            .amount_nanos
            .to_string(),
            terms: vec![terms],
            fills: vec![],
            expiry_settlements: vec![],
            cash_adjustments: vec![],
            order_actions: vec![],
            option_fills: vec![fill],
            option_settlements: if confirmed { vec![terminal] } else { vec![] },
            sessions: if margined {
                vec![FuturesClearingSession {
                    id: "day".into(),
                    at: 3_u64.into(),
                    marks: vec![FuturesClearingMark {
                        perpetual: None,
                        instrument,
                        terms_id: "option".into(),
                        source_sha256: "a".repeat(64),
                        available_at: 3_u64.into(),
                        price: Decimal::from(30),
                        formula,
                    }],
                }]
            } else {
                vec![]
            },
            fill_orders: std::collections::BTreeMap::new(),
            liquidation_fills: std::collections::BTreeSet::new(),
            cancel_on_margin_call: false,
            equity_sampling: None,
        };
        let mut bad = config.clone();
        bad.option_fills[0].at = 5_u64.into();
        assert!(engine.add_historical_futures_replay(bad).is_err());
        if payment_at != 0 {
            let mut bad = config.clone();
            bad.option_fills[0]
                .deferred_premium
                .as_mut()
                .unwrap()
                .payment_at = 2_u64.into();
            assert!(engine.add_historical_futures_replay(bad).is_err());
            let mut bad = config.clone();
            bad.option_fills[0].treatment = PositionTreatment::MarginedOption(formula);
            assert!(engine.add_historical_futures_replay(bad).is_err());
        }
        assert!(engine.list_venues().is_empty());
        // Independently value the open option before expiry. A premium option
        // is a signed asset/liability, not just its unrealized PnL.
        if pre_expiry {
            let mut partial = config;
            partial.equity_sampling = Some(HistoricalFuturesSamplingConfig {
                marks: vec![HistoricalFuturesMark {
                    instrument,
                    terms_id: "option".into(),
                    source_sha256: "c".repeat(64),
                    observed_at: 4_u64.into(),
                    available_at: 4_u64.into(),
                    price: Decimal::from(35),
                    formula,
                }],
                fx_marks: vec![],
                max_age_ns: 0,
            });
            engine.add_historical_futures_replay(partial).unwrap();
            engine
                .run(Some(1_u64.into()), Some(4_u64.into()), None, false)
                .unwrap();
            let wire: serde_json::Value =
                serde_json::from_str(&engine.futures_run_reports_json().unwrap()).unwrap();
            let report = &wire["accounts"][0];
            let equity = money(if short { 983 } else { 1013 })
                .amount_nanos
                .to_string();
            assert_eq!(
                report["valuation"]["equity_nanos"].as_str(),
                Some(equity.as_str())
            );
            let premium_value = money(if margined {
                0
            } else if short {
                -35
            } else {
                35
            })
            .amount_nanos
            .to_string();
            assert_eq!(
                report["valuation"]["premium_option_value_nanos"].as_str(),
                Some(premium_value.as_str())
            );
            assert_eq!(report["open_options"].as_array().unwrap().len(), 1);
            assert_eq!(
                engine
                    .kernel
                    .portfolio
                    .borrow()
                    .posted_option_cash(&AccountId::from("MOEX-001"), instrument),
                None
            );

            if payment_at != 0 {
                let pending = payment_at > 4;
                let cash = if pending {
                    998
                } else if short {
                    1018
                } else {
                    978
                };
                let reserve = if pending && !short { 20 } else { 0 };
                assert_eq!(
                    report["collateral"]["cash_nanos"],
                    money(cash).amount_nanos.to_string()
                );
                assert_eq!(
                    report["collateral"]["premium_reserve_nanos"],
                    money(reserve).amount_nanos.to_string()
                );
                assert_eq!(
                    report["valuation"]["premium_payable_nanos"],
                    money(reserve).amount_nanos.to_string()
                );
                assert_eq!(
                    report["valuation"]["premium_receivable_nanos"],
                    money(if pending && short { 20 } else { 0 })
                        .amount_nanos
                        .to_string()
                );
                assert_eq!(
                    report["pending_premiums"].as_array().unwrap().len(),
                    usize::from(pending)
                );
                {
                    let cache = engine.kernel.cache.borrow();
                    let account = cache.account_for_venue(&venue).unwrap();
                    let wallet = account.balance(Some(currency)).unwrap();
                    assert_eq!(
                        wallet.locked,
                        Money::from(format!("{} RUB", if short { 200 } else { reserve }).as_str())
                    );
                }
            }
            engine.reset().unwrap();
            return;
        }
        engine
            .add_historical_futures_replay_json(&serde_json::to_string(&config).unwrap())
            .unwrap();

        for _ in 0..2 {
            let result = engine.run(Some(1_u64.into()), Some(end.into()), None, false);
            if payment_at != 0 && expected_cash == 0 {
                let error = format!("{:#}", result.unwrap_err());
                assert!(
                    error.contains("insufficient cash after financial reserves"),
                    "{error}"
                );
                let cache = engine.kernel.cache.borrow();
                let account = cache.account_for_venue(&venue).unwrap();
                let balance = account.balance(Some(currency)).unwrap();
                assert_eq!(balance.total, Money::from("21 RUB"));
                assert!(balance.locked.is_zero());
            } else if !confirmed {
                assert!(
                    format!("{:#}", result.unwrap_err()).contains("open option reached cutoff")
                );
            } else {
                result.unwrap();
                let wire: serde_json::Value =
                    serde_json::from_str(&engine.futures_run_reports_json().unwrap()).unwrap();
                let report = &wire["accounts"][0];
                let payoff = if lapse { 0 } else { 70 };
                let basis = if margined { 30 } else { 0 };
                let settlement = (payoff - basis) * if short { -1 } else { 1 };
                let account = AccountId::from("MOEX-001");
                {
                    let portfolio = engine.kernel.portfolio.borrow();
                    assert_eq!(
                        portfolio.posted_option_cash(&account, instrument),
                        Some((currency, money(settlement).amount_nanos))
                    );
                    assert_eq!(
                        portfolio.posted_variation_margin(&account, Some(instrument)),
                        margined
                            .then(|| (currency, money(if short { -10 } else { 10 }).amount_nanos))
                    );
                }
                let expected = money(expected_cash).amount_nanos.to_string();
                let pending = payment_at > end;
                let cash = if pending {
                    expected_cash + if short { -20 } else { 20 }
                } else {
                    expected_cash
                };
                assert_eq!(
                    report["collateral"]["cash_nanos"],
                    money(cash).amount_nanos.to_string()
                );
                assert_eq!(
                    report["valuation"]["equity_nanos"].as_str(),
                    Some(expected.as_str())
                );
                assert_eq!(
                    report["pending_premiums"].as_array().unwrap().len(),
                    usize::from(pending)
                );
                assert_eq!(
                    report["collateral"]["premium_reserve_nanos"],
                    money(if pending && !short { 20 } else { 0 })
                        .amount_nanos
                        .to_string()
                );
                assert_eq!(
                    report["valuation"]["premium_receivable_nanos"],
                    money(if pending && short { 20 } else { 0 })
                        .amount_nanos
                        .to_string()
                );
                assert_eq!(
                    report["valuation"]["premium_payable_nanos"],
                    money(if pending && !short { 20 } else { 0 })
                        .amount_nanos
                        .to_string()
                );
                assert_eq!(report["collateral"]["position_initial_nanos"], "0");
                assert_eq!(report["collateral"]["position_maintenance_nanos"], "0");
                assert!(report["open_options"].as_array().unwrap().is_empty());
                assert_eq!(
                    report["revision"],
                    if margined || (payment_at != 0 && !pending) {
                        "3"
                    } else {
                        "2"
                    }
                );
            }
            engine.reset().unwrap();
        }
    }

    #[rstest]
    #[case(false, false, false, false, false, 875, 1045)]
    #[case(false, false, true, true, false, 915, 1005)]
    #[case(false, false, false, true, false, 0, 0)]
    #[case(true, false, false, false, false, 1055, 1055)]
    #[case(true, true, false, false, false, 1055, 1055)]
    #[case(true, true, false, true, false, 935, 935)]
    #[case(true, false, false, false, true, 1055, 1055)]
    fn moex_cash_schedule_historical_option_physical_delivery(
        #[case] futures: bool,
        #[case] futures_basis: bool,
        #[case] put: bool,
        #[case] short: bool,
        #[case] margined: bool,
        #[case] expected_cash: i128,
        #[case] expected_equity: i128,
    ) {
        use nautilus_model::financial::{
            DatedTerms, DeliveryConvention, DeliveryTarget, ExactMoney, ExerciseAction,
            ExerciseStyle, FuturesClearingMark, FuturesClearingSession, MarginRates, MoneyTerms,
            OptionKind, PhysicalDelivery, PositionTreatment, QuoteConvention, SettlementMode,
            TerminalContract, TerminalSettlement, VariationFormula,
        };
        use rust_decimal::Decimal;

        use crate::modules::dated_futures_clearing::{
            HistoricalFuturesMark, HistoricalFuturesReplayConfig, HistoricalFuturesSamplingConfig,
            ScheduledFuturesExpiry, ScheduledOptionFill, ScheduledOptionSettlement,
        };
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("OPT.MOEX");
        let underlying = InstrumentId::from(if futures { "FUT.MOEX" } else { "SHARE.MOEX" });
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let rates = MarginRates {
            initial_buy: Some(Decimal::from(100)),
            initial_sell: Some(Decimal::from(200)),
            maintenance_buy: Some(Decimal::from(80)),
            maintenance_sell: Some(Decimal::from(150)),
        };
        let option_treatment = if margined {
            PositionTreatment::MarginedOption(formula)
        } else {
            PositionTreatment::PremiumOption
        };
        let target_treatment = if futures {
            PositionTreatment::Futures(formula)
        } else {
            PositionTreatment::Spot
        };
        let terms = |id: &str, instrument: InstrumentId, points: bool| DatedTerms {
            id: id.into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: if points {
                    QuoteConvention::Points {
                        tick_value: Decimal::ONE,
                    }
                } else {
                    QuoteConvention::CurrencyPerUnit
                },
                margin: rates,
            },
        };
        let underlying_price = if put { 90 } else { 170 };
        let mut sessions = Vec::new();
        if margined {
            sessions.push(FuturesClearingSession {
                id: "option-day".into(),
                at: 3_u64.into(),
                marks: vec![FuturesClearingMark {
                    perpetual: None,
                    instrument,
                    terms_id: "option".into(),
                    source_sha256: "a".repeat(64),
                    available_at: 3_u64.into(),
                    price: Decimal::from(30),
                    formula,
                }],
            });
        }

        if futures {
            sessions.push(FuturesClearingSession {
                id: "future-day".into(),
                at: 6_u64.into(),
                marks: vec![FuturesClearingMark {
                    perpetual: None,
                    instrument: underlying,
                    terms_id: "underlying".into(),
                    source_sha256: "a".repeat(64),
                    available_at: 6_u64.into(),
                    price: Decimal::from(175),
                    formula,
                }],
            });
        }
        let config = HistoricalFuturesReplayConfig {
            schema: "nautilus-historical-futures-replay/v1".into(),
            venue,
            dataset: "physical-option".into(),
            opening_cash_nanos: money(1000).amount_nanos.to_string(),
            terms: vec![
                terms("option", instrument, margined),
                terms("underlying", underlying, futures),
            ],
            fills: vec![],
            cash_adjustments: vec![],
            order_actions: vec![],
            sessions,
            fill_orders: std::collections::BTreeMap::new(),
            liquidation_fills: std::collections::BTreeSet::new(),
            cancel_on_margin_call: true,
            expiry_settlements: if futures {
                vec![ScheduledFuturesExpiry {
                    id: "future-expiry".into(),
                    instrument: underlying,
                    terms_id: "underlying".into(),
                    source_sha256: "a".repeat(64),
                    at: 8_u64.into(),
                    available_at: 8_u64.into(),
                    price: Decimal::from(180),
                    formula,
                    fee_per_contract: Decimal::ZERO,
                    delivery: None,
                }]
            } else {
                vec![]
            },
            option_fills: vec![ScheduledOptionFill {
                id: "trade".into(),
                instrument,
                position_id: "option-cycle".into(),
                terms_id: "option".into(),
                source_sha256: "b".repeat(64),
                at: 2_u64.into(),
                cutoff: 5_u64.into(),
                treatment: option_treatment,
                delta: Decimal::from(if short { -1 } else { 1 }),
                price: Decimal::from(20),
                commission: money(2),
                deferred_premium: None,
            }],
            option_settlements: vec![ScheduledOptionSettlement {
                at: 5_u64.into(),
                available_at: 5_u64.into(),
                source_sha256: "a".repeat(64),
                instruction: TerminalSettlement {
                    position_id: "option-cycle".into(),
                    instrument,
                    terms_id: "option".into(),
                    authorization_id: "exchange-exercise".into(),
                    settlement_at: 5_u64.into(),
                    mode: SettlementMode::Security(underlying),
                    settlement_fee_per_contract: Decimal::ONE,
                    contract: TerminalContract::Option {
                        kind: if put {
                            OptionKind::Put
                        } else {
                            OptionKind::Call
                        },
                        style: ExerciseStyle::European,
                        action: if short {
                            ExerciseAction::Assignment
                        } else {
                            ExerciseAction::Exercise
                        },
                        decision_at: 5_u64.into(),
                        cutoff: 5_u64.into(),
                        strike: Decimal::from(100),
                        settlement_price: Decimal::from(underlying_price),
                        units_per_contract: Decimal::ONE,
                        underlying_point_value: Decimal::ONE,
                        exercise_fee_per_contract: Decimal::from(2),
                    },
                    delivery: Some(PhysicalDelivery {
                        target: DeliveryTarget::Position {
                            position_id: "delivery-cycle".into(),
                            instrument: underlying,
                            terms_id: "underlying".into(),
                            treatment: target_treatment,
                            expiry: futures.then(|| UnixNanos::from(8_u64)),
                        },
                        convention: if futures_basis {
                            DeliveryConvention::FuturesBasis
                        } else {
                            DeliveryConvention::StrikeBasis
                        },
                        units_per_contract: Decimal::ONE,
                        basis_price: Decimal::from(if futures_basis {
                            underlying_price
                        } else {
                            100
                        }),
                        underlying_point_value: Decimal::ONE,
                    }),
                },
            }],
            equity_sampling: if futures {
                None
            } else {
                Some(HistoricalFuturesSamplingConfig {
                    marks: vec![HistoricalFuturesMark {
                        instrument: underlying,
                        terms_id: "underlying".into(),
                        source_sha256: "c".repeat(64),
                        observed_at: 9_u64.into(),
                        available_at: 9_u64.into(),
                        price: Decimal::from(underlying_price),
                        formula,
                    }],
                    fx_marks: vec![],
                    max_age_ns: 0,
                })
            },
        };

        if futures {
            let mut invalid = config.clone();
            invalid.expiry_settlements.clear();
            assert!(engine.add_historical_futures_replay(invalid).is_err());
        }
        let mut invalid = config.clone();
        invalid.option_settlements[0]
            .instruction
            .delivery
            .as_mut()
            .unwrap()
            .units_per_contract = Decimal::from(2);
        assert!(engine.add_historical_futures_replay(invalid).is_err());
        assert!(engine.list_venues().is_empty());
        engine
            .add_historical_futures_replay_json(&serde_json::to_string(&config).unwrap())
            .unwrap();

        for _ in 0..2 {
            let result = engine.run(Some(1_u64.into()), Some(9_u64.into()), None, false);

            if !futures && short && !put {
                assert!(
                    format!("{:#}", result.unwrap_err()).contains("insufficient owned securities")
                );
            } else {
                result.unwrap();
                let wire: serde_json::Value =
                    serde_json::from_str(&engine.futures_run_reports_json().unwrap()).unwrap();
                let report = &wire["accounts"][0];
                assert_eq!(
                    report["collateral"]["cash_nanos"],
                    money(expected_cash).amount_nanos.to_string()
                );
                assert_eq!(
                    report["valuation"]["equity_nanos"],
                    money(expected_equity).amount_nanos.to_string()
                );
                assert!(report["open_options"].as_array().unwrap().is_empty());
                assert!(report["residual"].as_array().unwrap().is_empty());
                assert_eq!(report["collateral"]["position_initial_nanos"], "0");
                if futures {
                    assert!(report["delivered_positions"].as_array().unwrap().is_empty());
                    assert_eq!(report["revision"], if margined { "5" } else { "4" });
                } else {
                    assert_eq!(
                        report["delivered_positions"][0]["position_id"],
                        "delivery-cycle"
                    );
                    assert_eq!(report["delivered_positions"][0]["quantity"], "1");
                    assert_eq!(
                        report["delivered_positions"][0]["basis_nanos"],
                        "100000000000"
                    );
                }
            }
            engine.reset().unwrap();
        }
    }

    #[rstest]
    fn moex_cash_schedule_futures_clearing_replays_wallet_and_resets() {
        use nautilus_model::financial::{
            DatedTerms, ExactMoney, FuturesClearingMark, FuturesClearingSession, MarginRates,
            MoneyTerms, QuoteConvention, VariationFormula,
        };
        use rust_decimal::Decimal;

        use crate::modules::dated_futures_clearing::{
            DatedFuturesClearingModule, ScheduledFuturesFill,
        };
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let account = AccountId::from("MOEX-001");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |amount: i128| ExactMoney {
            currency,
            amount_nanos: amount * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        };
        let fill = |id: &str, at: u64, delta: i64, price: i64| ScheduledFuturesFill {
            id: id.into(),
            source_sha256: "b".repeat(64),
            at: at.into(),
            available_at: at.into(),
            position_id: "long".into(),
            instrument,
            terms_id: "future".into(),
            formula,
            delta: Decimal::from(delta),
            price: Decimal::from(price),
            commission: money(0),
        };
        let session = FuturesClearingSession {
            id: "day".into(),
            at: 3_u64.into(),
            marks: vec![FuturesClearingMark {
                perpetual: None,
                instrument,
                terms_id: "future".into(),
                source_sha256: "a".repeat(64),
                available_at: 3_u64.into(),
                price: Decimal::from(110),
                formula,
            }],
        };
        let module = Rc::new(
            DatedFuturesClearingModule::new(
                venue,
                account,
                "futures-test".into(),
                money(1000),
                vec![terms],
                vec![fill("open", 2, 1, 100), fill("close", 5, -1, 120)],
                vec![session],
            )
            .unwrap(),
        );
        engine
            .add_venue(
                SimulatedVenueConfig::builder()
                    .venue(venue)
                    .oms_type(OmsType::Netting)
                    .account_type(AccountType::Margin)
                    .book_type(BookType::L1_MBP)
                    .starting_balances(vec![Money::from("1000 RUB")])
                    .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                    .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
                    .build()
                    .unwrap(),
            )
            .unwrap();

        for _ in 0..2 {
            let cache = engine.kernel.cache.clone();
            let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
                let cache = cache.borrow();
                let native = cache.account_for_venue(&venue).unwrap();
                let balance = native.balance(Some(currency)).unwrap();
                assert_eq!(balance.total, Money::from("1100 RUB"));
                assert_eq!(balance.locked, Money::from("150 RUB"));
                assert_eq!(balance.free, Money::from("950 RUB"));
            });
            engine
                .kernel
                .clock
                .borrow_mut()
                .set_time_alert_ns(
                    "test-futures-margin-lock",
                    4_u64.into(),
                    Some(TimeEventCallback::from(callback)),
                    Some(false),
                )
                .unwrap();
            engine
                .run(Some(1_u64.into()), Some(6_u64.into()), None, false)
                .unwrap();
            assert_eq!(module.applied_count(), 1);
            let report = module.last_clearing().unwrap();
            assert_eq!(report.variation, money(100));
            assert_eq!(report.initial_margin, money(150));
            assert_eq!(module.projection().revision(), 3);
            assert_eq!(
                module.projection().position("long").unwrap().quantity(),
                Decimal::ZERO
            );
            {
                let cache = engine.kernel.cache.borrow();
                assert!(
                    cache
                        .positions(None, None, None, Some(&account), None)
                        .is_empty()
                );
                let native = cache.account_for_venue(&venue).unwrap();
                let balance = native.balance(Some(currency)).unwrap();
                assert_eq!(balance.total, Money::from("1200 RUB"));
                assert_eq!(balance.free, balance.total);
                assert!(balance.locked.is_zero());
            }
            engine.reset().unwrap();
            assert_eq!(module.applied_count(), 0);
            assert_eq!(module.projection().revision(), 0);
        }
    }

    #[rstest]
    fn moex_cash_schedule_futures_native_commands_reserve_and_release_wallet() {
        use nautilus_common::messages::execution::{SubmitOrder, futures::FuturesCommandLane};
        use nautilus_model::financial::{
            DatedTerms, ExactMoney, FuturesClearingMark, FuturesClearingSession, MarginRates,
            MoneyTerms, QuoteConvention, TermsBook, VariationFormula,
        };
        use rust_decimal::Decimal;

        use crate::modules::dated_futures_clearing::{
            DatedFuturesClearingModule, ScheduledFuturesFill, ScheduledFuturesOrderAction,
        };
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let account = AccountId::from("MOEX-001");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |amount: i128| ExactMoney {
            currency,
            amount_nanos: amount * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        };
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let lane = FuturesCommandLane {
            trader_id: engine.config.trader_id(),
            strategy_id: StrategyId::from("FUTURES-001"),
            client_id: None,
        };
        let submit =
            |id: &str, position: &str, at: u64, expiry: u64, side: OrderSide, price: &str| {
                let client_order_id = ClientOrderId::from(id);
                let at = UnixNanos::from(at);
                let order = OrderTestBuilder::new(OrderType::Limit)
                    .trader_id(lane.trader_id)
                    .strategy_id(lane.strategy_id)
                    .instrument_id(instrument)
                    .client_order_id(client_order_id)
                    .side(side)
                    .quantity(Quantity::from(1))
                    .price(Price::from(price))
                    .time_in_force(TimeInForce::Gtd)
                    .expire_time(expiry.into())
                    .ts_init(at)
                    .build();
                let command = SubmitOrder::new(
                    lane.trader_id,
                    None,
                    lane.strategy_id,
                    instrument,
                    client_order_id,
                    order.init_event().clone(),
                    None,
                    Some(PositionId::from(position)),
                    None,
                    UUID4::new(),
                    at,
                    None,
                    None,
                );
                lane.submit_intent(&command, &book, formula, money(5), at)
                    .unwrap()
            };
        let buy = submit("BUY", "P", 2, 9, OrderSide::Buy, "100");
        let sell = submit("SELL", "P", 6, 9, OrderSide::Sell, "120");
        let expires = submit("EXPIRE", "OTHER", 2, 4, OrderSide::Sell, "100");
        let position_id = buy.position_id.clone();
        let links = std::collections::BTreeMap::from([
            ("open".to_string(), buy.id.clone()),
            ("close".to_string(), sell.id.clone()),
        ]);
        let actions = vec![
            ScheduledFuturesOrderAction::Reserve(buy),
            ScheduledFuturesOrderAction::Reserve(expires),
            ScheduledFuturesOrderAction::Reserve(sell),
        ];
        let fill = |id: &str, at: u64, delta: i64, price: i64| ScheduledFuturesFill {
            id: id.into(),
            source_sha256: "b".repeat(64),
            at: at.into(),
            available_at: at.into(),
            position_id: position_id.clone(),
            instrument,
            terms_id: "future".into(),
            formula,
            delta: Decimal::from(delta),
            price: Decimal::from(price),
            commission: money(0),
        };
        let session = FuturesClearingSession {
            id: "day".into(),
            at: 5_u64.into(),
            marks: vec![FuturesClearingMark {
                perpetual: None,
                instrument,
                terms_id: "future".into(),
                source_sha256: "a".repeat(64),
                available_at: 5_u64.into(),
                price: Decimal::from(110),
                formula,
            }],
        };
        let module = Rc::new(
            DatedFuturesClearingModule::new(
                venue,
                account,
                "futures-test".into(),
                money(1000),
                vec![terms],
                vec![fill("open", 4, 1, 100), fill("close", 8, -1, 120)],
                vec![session],
            )
            .unwrap()
            .with_order_schedule(actions, links)
            .unwrap(),
        );
        engine
            .add_venue(
                SimulatedVenueConfig::builder()
                    .venue(venue)
                    .oms_type(OmsType::Netting)
                    .account_type(AccountType::Margin)
                    .book_type(BookType::L1_MBP)
                    .starting_balances(vec![Money::from("1000 RUB")])
                    .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                    .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
                    .build()
                    .unwrap(),
            )
            .unwrap();

        for _ in 0..2 {
            for (at, total, locked) in [
                (3_u64, "1000 RUB", "340 RUB"),
                (7_u64, "1100 RUB", "335 RUB"),
            ] {
                let cache = engine.kernel.cache.clone();
                let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
                    let cache = cache.borrow();
                    let native = cache.account_for_venue(&venue).unwrap();
                    let balance = native.balance(Some(currency)).unwrap();
                    assert_eq!(balance.total, Money::from(total));
                    assert_eq!(balance.locked, Money::from(locked));
                    assert_eq!(
                        balance.free.checked_add(balance.locked),
                        Some(balance.total)
                    );
                });
                engine
                    .kernel
                    .clock
                    .borrow_mut()
                    .set_time_alert_ns(
                        &format!("test-futures-margin-lock-{at}"),
                        at.into(),
                        Some(TimeEventCallback::from(callback)),
                        Some(false),
                    )
                    .unwrap();
            }
            engine
                .run(Some(1_u64.into()), Some(10_u64.into()), None, false)
                .unwrap();
            assert_eq!(module.applied_count(), 1);
            let report = module.last_clearing().unwrap();
            assert_eq!(report.variation, money(100));
            assert_eq!(report.initial_margin, money(150));
            assert_eq!(module.projection().revision(), 3);
            assert_eq!(
                module
                    .projection()
                    .position(&position_id)
                    .unwrap()
                    .quantity(),
                Decimal::ZERO
            );
            {
                let cache = engine.kernel.cache.borrow();
                assert!(
                    cache
                        .positions(None, None, None, Some(&account), None)
                        .is_empty()
                );
                let native = cache.account_for_venue(&venue).unwrap();
                let balance = native.balance(Some(currency)).unwrap();
                assert_eq!(balance.total, Money::from("1200 RUB"));
                assert_eq!(balance.free, balance.total);
                assert!(balance.locked.is_zero());
            }
            engine.reset().unwrap();
            assert_eq!(module.applied_count(), 0);
            assert_eq!(module.projection().revision(), 0);
        }
    }

    #[rstest]
    #[case(false, true, true, false, false)]
    #[case(true, true, true, false, false)]
    #[case(true, false, true, false, false)]
    #[case(true, true, false, false, false)]
    #[case::same_time_priority(false, true, true, true, false)]
    #[case::paused_liquidation(true, true, true, false, true)]
    fn moex_cash_schedule_futures_l3_matching_updates_wallet_and_depth(
        #[case] liquidate: bool,
        #[case] has_bid: bool,
        #[case] has_evidence: bool,
        #[case] same_time_priority: bool,
        #[case] paused: bool,
    ) {
        #[derive(Debug)]
        struct Evidence {
            currency: Currency,
            has_evidence: bool,
        }
        impl FuturesReplayEvidence for Evidence {
            fn execution(
                &self,
                order: &FuturesOrderIntent,
                preview: &FuturesFillPreview,
                at: UnixNanos,
            ) -> anyhow::Result<Option<FuturesReplayFillEvidence>> {
                anyhow::ensure!(
                    preview.quantity == Quantity::from(1),
                    "unexpected replay fill quantity"
                );
                anyhow::ensure!(
                    preview.price.as_decimal() == order.limit,
                    "unexpected replay fill price"
                );
                Ok(Some(FuturesReplayFillEvidence {
                    trade_id: format!("matched-{}", preview.source_sequence),
                    source_sha256: "b".repeat(64),
                    available_at: at,
                    commission: ExactMoney {
                        currency: self.currency,
                        amount_nanos: 0,
                    },
                }))
            }
            fn liquidation(
                &self,
                _position_id: &str,
                preview: &FuturesFillPreview,
                at: UnixNanos,
            ) -> anyhow::Result<Option<FuturesReplayFillEvidence>> {
                anyhow::ensure!(
                    preview.quantity == Quantity::from(1),
                    "unexpected replay fill quantity"
                );
                anyhow::ensure!(
                    preview.side == OrderSide::Sell,
                    "unexpected liquidation side"
                );
                anyhow::ensure!(
                    preview.price == Price::from("60"),
                    "unexpected liquidation price"
                );

                if !self.has_evidence {
                    return Ok(None);
                }
                Ok(Some(FuturesReplayFillEvidence {
                    trade_id: format!("forced-{}", preview.source_sequence),
                    source_sha256: "c".repeat(64),
                    available_at: at,
                    commission: ExactMoney {
                        currency: self.currency,
                        amount_nanos: 0,
                    },
                }))
            }
        }

        use nautilus_common::messages::execution::{SubmitOrder, futures::FuturesCommandLane};
        use nautilus_execution::matching_engine::bond::FuturesFillPreview;
        use nautilus_model::{
            data::{OrderBookDelta, order::BookOrder},
            enums::BookAction,
            financial::{
                DatedTerms, ExactMoney, FuturesClearingMark, FuturesClearingSession,
                FuturesOrderIntent, MarginRates, MoneyTerms, QuoteConvention, TermsBook,
                VariationFormula,
            },
            instruments::FuturesContract,
        };
        use rust_decimal::Decimal;

        use crate::modules::dated_futures_clearing::{
            DatedFuturesClearingModule, FuturesLiquidationStop, FuturesReplayEvidence,
            FuturesReplayFillEvidence, ScheduledFuturesOrderAction,
        };
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let account = AccountId::from("MOEX-001");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |amount: i128| ExactMoney {
            currency,
            amount_nanos: amount * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        };
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let lane = FuturesCommandLane {
            trader_id: engine.config.trader_id(),
            strategy_id: StrategyId::from("FUTURES-001"),
            client_id: None,
        };
        let submit =
            |id: &str, position: &str, at: u64, expiry: u64, side: OrderSide, price: &str| {
                let client_order_id = ClientOrderId::from(id);
                let at = UnixNanos::from(at);
                let order = OrderTestBuilder::new(OrderType::Limit)
                    .trader_id(lane.trader_id)
                    .strategy_id(lane.strategy_id)
                    .instrument_id(instrument)
                    .client_order_id(client_order_id)
                    .side(side)
                    .quantity(Quantity::from(1))
                    .price(Price::from(price))
                    .time_in_force(TimeInForce::Gtd)
                    .expire_time(expiry.into())
                    .ts_init(at)
                    .build();
                let command = SubmitOrder::new(
                    lane.trader_id,
                    None,
                    lane.strategy_id,
                    instrument,
                    client_order_id,
                    order.init_event().clone(),
                    None,
                    Some(PositionId::from(position)),
                    None,
                    UUID4::new(),
                    at,
                    None,
                    None,
                );
                lane.submit_intent(&command, &book, formula, money(5), at)
                    .unwrap()
            };
        let buy = submit("BUY", "P", 2, 9, OrderSide::Buy, "100");
        let sell = submit("SELL", "P", 6, 9, OrderSide::Sell, "120");
        let expires = submit("EXPIRE", "OTHER", 2, 4, OrderSide::Sell, "100");
        let position_id = buy.position_id.clone();
        let mut actions = vec![
            ScheduledFuturesOrderAction::Reserve(buy),
            ScheduledFuturesOrderAction::Reserve(expires),
        ];

        if same_time_priority {
            // BUY arrived before AAA at the same price and time. Only one lot is available.
            actions.push(ScheduledFuturesOrderAction::Reserve(submit(
                "AAA",
                "LATER",
                2,
                4,
                OrderSide::Buy,
                "100",
            )));
        }

        if !liquidate {
            actions.push(ScheduledFuturesOrderAction::Reserve(sell));
        }
        let session = FuturesClearingSession {
            id: "day".into(),
            at: 5_u64.into(),
            marks: vec![FuturesClearingMark {
                perpetual: None,
                instrument,
                terms_id: "future".into(),
                source_sha256: "a".repeat(64),
                available_at: 5_u64.into(),
                price: Decimal::from(if liquidate { 55 } else { 110 }),
                formula,
            }],
        };
        let module = DatedFuturesClearingModule::new(
            venue,
            account,
            "futures-test".into(),
            money(if liquidate { 500 } else { 1000 }),
            vec![terms],
            vec![],
            vec![session],
        )
        .unwrap()
        .with_order_schedule(actions, std::collections::BTreeMap::new())
        .unwrap()
        .with_market_matching(
            instrument,
            0,
            Rc::new(Evidence {
                currency,
                has_evidence,
            }),
        )
        .unwrap();
        let module = Rc::new(if liquidate {
            module.with_market_liquidation().unwrap()
        } else {
            module
        });
        engine
            .add_venue(
                SimulatedVenueConfig::builder()
                    .venue(venue)
                    .oms_type(OmsType::Netting)
                    .account_type(AccountType::Margin)
                    .book_type(BookType::L3_MBO)
                    .starting_balances(vec![Money::from(if liquidate {
                        "500 RUB"
                    } else {
                        "1000 RUB"
                    })])
                    .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                    .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
                    .build()
                    .unwrap(),
            )
            .unwrap();
        let contract = FuturesContract::builder()
            .instrument_id(instrument)
            .raw_symbol(Symbol::from("FUT"))
            .asset_class(AssetClass::Index)
            .underlying(ustr::Ustr::from("INDEX"))
            .activation_ns(1_u64.into())
            .expiration_ns(100_u64.into())
            .currency(currency)
            .price_precision(0)
            .price_increment(Price::from("1"))
            .multiplier(Quantity::from(1))
            .lot_size(Quantity::from(1))
            .ts_event(1_u64.into())
            .ts_init(1_u64.into())
            .build()
            .unwrap();
        engine
            .register_futures_market_replay(module.clone(), contract)
            .unwrap();
        let ask = BookOrder::new(OrderSide::Sell, Price::from("100"), Quantity::from(1), 1);
        let bid = BookOrder::new(
            OrderSide::Buy,
            Price::from(if liquidate { "60" } else { "120" }),
            Quantity::from(1),
            2,
        );
        let mut data = vec![
            Data::BookDelta(OrderBookDelta::new(
                instrument,
                BookAction::Add,
                ask,
                0,
                1,
                4_u64.into(),
                4_u64.into(),
            )),
            Data::BookDelta(OrderBookDelta::new(
                instrument,
                BookAction::Update,
                ask,
                0,
                2,
                6_u64.into(),
                6_u64.into(),
            )),
            Data::BookDelta(OrderBookDelta::new(
                instrument,
                BookAction::Delete,
                ask,
                0,
                3,
                7_u64.into(),
                7_u64.into(),
            )),
        ];

        if has_bid {
            data.extend([
                Data::BookDelta(OrderBookDelta::new(
                    instrument,
                    BookAction::Add,
                    bid,
                    0,
                    4,
                    8_u64.into(),
                    8_u64.into(),
                )),
                Data::BookDelta(OrderBookDelta::new(
                    instrument,
                    BookAction::Update,
                    bid,
                    0,
                    5,
                    9_u64.into(),
                    9_u64.into(),
                )),
            ]);
        }

        if paused {
            data.push(Data::InstrumentStatus(InstrumentStatus::new(
                instrument,
                MarketStatusAction::Pause,
                7_u64.into(),
                7_u64.into(),
                None,
                None,
                None,
                None,
                None,
            )));
        }
        engine.add_data(data, None, true, true).unwrap();
        let incomplete = liquidate && (paused || !has_bid || !has_evidence);
        for _ in 0..2 {
            for (at, total, locked) in if liquidate {
                [(3_u64, "500 RUB", "340 RUB"), (7_u64, "50 RUB", "50 RUB")]
            } else {
                [
                    (
                        3_u64,
                        "1000 RUB",
                        if same_time_priority {
                            "495 RUB"
                        } else {
                            "340 RUB"
                        },
                    ),
                    (7_u64, "1100 RUB", "335 RUB"),
                ]
            } {
                let cache = engine.kernel.cache.clone();
                let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
                    let cache = cache.borrow();
                    let native = cache.account_for_venue(&venue).unwrap();
                    let balance = native.balance(Some(currency)).unwrap();
                    assert_eq!(balance.total, Money::from(total));
                    assert_eq!(balance.locked, Money::from(locked));
                    assert_eq!(
                        balance.free.checked_add(balance.locked),
                        Some(balance.total)
                    );
                });
                engine
                    .kernel
                    .clock
                    .borrow_mut()
                    .set_time_alert_ns(
                        &format!("test-futures-margin-lock-{at}"),
                        at.into(),
                        Some(TimeEventCallback::from(callback)),
                        Some(false),
                    )
                    .unwrap();
            }
            engine
                .run(Some(1_u64.into()), Some(10_u64.into()), None, false)
                .unwrap();
            let depth = module.executable_book().unwrap();
            assert_eq!(depth.sequence, if has_bid { 5 } else { 3 });
            assert!(depth.best_ask_size().is_none());
            assert_eq!(
                depth.best_bid_size(),
                if incomplete && has_bid {
                    Some(Quantity::from(1))
                } else {
                    None
                }
            );
            assert_eq!(module.applied_count(), 1);
            let report = module.last_clearing().unwrap();
            assert_eq!(report.variation, money(if liquidate { -450 } else { 100 }));
            assert_eq!(report.initial_margin, money(150));
            assert_eq!(
                module.projection().revision(),
                if incomplete { 2 } else { 3 }
            );
            assert_eq!(
                module
                    .projection()
                    .position(&position_id)
                    .unwrap()
                    .quantity(),
                if incomplete {
                    Decimal::ONE
                } else {
                    Decimal::ZERO
                }
            );

            if liquidate {
                let report = module.liquidation_report().unwrap();
                let expected = if paused {
                    FuturesLiquidationStop::AwaitingMarketUpdate
                } else if !has_bid {
                    FuturesLiquidationStop::InsufficientExecutableDepth
                } else if !has_evidence {
                    FuturesLiquidationStop::MissingExecutionEvidence
                } else {
                    FuturesLiquidationStop::MaintenanceRestored
                };
                assert_eq!(report.stop, expected);
                assert_eq!(report.collateral_before.cash, money(50));
                assert_eq!(
                    report.collateral_after.cash,
                    money(if incomplete { 50 } else { 100 })
                );
                assert_eq!(report.executed_slices, usize::from(!incomplete));
                assert_eq!(report.residual.len(), usize::from(incomplete));
                if incomplete {
                    assert_eq!(report.residual[0].position_id, position_id);
                    assert_eq!(report.residual[0].quantity, Decimal::ONE);
                    assert_eq!(report.residual[0].blocked_by, Some(expected));
                    assert_eq!(report.collateral_after.position_maintenance, money(100));
                }
            } else {
                assert!(module.liquidation_report().is_none());
            }
            {
                let cache = engine.kernel.cache.borrow();
                assert!(
                    cache
                        .positions(None, None, None, Some(&account), None)
                        .is_empty()
                );
                let native = cache.account_for_venue(&venue).unwrap();
                let balance = native.balance(Some(currency)).unwrap();
                assert_eq!(
                    balance.total,
                    Money::from(if incomplete {
                        "50 RUB"
                    } else if liquidate {
                        "100 RUB"
                    } else {
                        "1200 RUB"
                    })
                );

                if incomplete {
                    assert_eq!(balance.locked, balance.total);
                    assert!(balance.free.is_zero());
                } else {
                    assert_eq!(balance.free, balance.total);
                    assert!(balance.locked.is_zero());
                }
            }
            engine.reset().unwrap();
            assert!(module.liquidation_report().is_none());
            assert_eq!(module.applied_count(), 0);
            assert_eq!(module.projection().revision(), 0);
            assert_eq!(module.executable_book().unwrap().update_count, 0);
        }
    }

    #[rstest]
    #[case(false, false)]
    #[case(true, false)]
    #[case(true, true)]
    fn moex_cash_schedule_futures_runtime_commands_match_and_expire(
        #[case] mirror: bool,
        #[case] routed: bool,
    ) {
        #[derive(Debug)]
        struct Evidence {
            currency: Currency,
        }
        impl FuturesReplayEvidence for Evidence {
            fn execution(
                &self,
                order: &FuturesOrderIntent,
                preview: &FuturesFillPreview,
                at: UnixNanos,
            ) -> anyhow::Result<Option<FuturesReplayFillEvidence>> {
                anyhow::ensure!(
                    preview.quantity == Quantity::from(1),
                    "unexpected replay fill quantity"
                );
                anyhow::ensure!(
                    preview.price.as_decimal() == order.limit,
                    "unexpected replay fill price"
                );
                Ok(Some(FuturesReplayFillEvidence {
                    trade_id: format!("matched-{}", preview.source_sequence),
                    source_sha256: "b".repeat(64),
                    available_at: at,
                    commission: ExactMoney {
                        currency: self.currency,
                        amount_nanos: 0,
                    },
                }))
            }
        }

        use nautilus_common::messages::execution::{
            CancelOrder, SubmitOrder, TradingCommand, futures::FuturesCommandLane,
        };
        use nautilus_execution::matching_engine::bond::FuturesFillPreview;
        use nautilus_model::{
            data::{OrderBookDelta, order::BookOrder},
            enums::BookAction,
            financial::{
                DatedTerms, ExactMoney, FuturesClearingMark, FuturesClearingSession,
                FuturesOrderIntent, MarginRates, MoneyTerms, QuoteConvention, TermsBook,
                VariationFormula,
            },
            instruments::FuturesContract,
        };
        use rust_decimal::Decimal;

        use crate::modules::dated_futures_clearing::{
            DatedFuturesClearingModule, FuturesReplayEvidence, FuturesReplayFillEvidence,
            FuturesStrategyFeePolicy, FuturesStrategyReplayConfig, HistoricalFuturesReplayConfig,
        };
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let account = AccountId::from("MOEX-001");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = move |amount: i128| ExactMoney {
            currency,
            amount_nanos: amount * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        };
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let lane = FuturesCommandLane {
            trader_id: engine.config.trader_id(),
            strategy_id: StrategyId::from("FUTURES-001"),
            client_id: None,
        };
        let submit =
            |id: &str, position: &str, at: u64, expiry: u64, side: OrderSide, price: &str| {
                let client_order_id = ClientOrderId::from(id);
                let at = UnixNanos::from(at);
                let order = OrderTestBuilder::new(OrderType::Limit)
                    .trader_id(lane.trader_id)
                    .strategy_id(lane.strategy_id)
                    .instrument_id(instrument)
                    .client_order_id(client_order_id)
                    .side(side)
                    .quantity(Quantity::from(1))
                    .price(Price::from(price))
                    .time_in_force(TimeInForce::Gtd)
                    .expire_time(expiry.into())
                    .ts_init(at)
                    .build();
                let command = SubmitOrder::new(
                    lane.trader_id,
                    None,
                    lane.strategy_id,
                    instrument,
                    client_order_id,
                    order.init_event().clone(),
                    None,
                    Some(PositionId::from(position)),
                    None,
                    UUID4::new(),
                    at,
                    None,
                    None,
                );
                (command, order)
            };
        let (buy, buy_order) = submit("BUY", "P", 2, 9, OrderSide::Buy, "100");
        let (sell, sell_order) = submit("SELL", "P", 6, 9, OrderSide::Sell, "120");
        let (expires, expires_order) = submit("EXPIRE", "OTHER", 2, 4, OrderSide::Sell, "100");
        let (canceled, canceled_order) = submit("CANCEL", "THIRD", 2, 9, OrderSide::Buy, "90");
        let position_id = lane
            .submit_intent(&buy, &book, formula, money(5), 2_u64.into())
            .unwrap()
            .position_id;
        let cancel = CancelOrder::new(
            lane.trader_id,
            None,
            lane.strategy_id,
            instrument,
            canceled.client_order_id,
            None,
            UUID4::new(),
            3_u64.into(),
            None,
            None,
            None,
        );
        let session = FuturesClearingSession {
            id: "day".into(),
            at: 5_u64.into(),
            marks: vec![FuturesClearingMark {
                perpetual: None,
                instrument,
                terms_id: "future".into(),
                source_sha256: "a".repeat(64),
                available_at: 5_u64.into(),
                price: Decimal::from(110),
                formula,
            }],
        };
        let contract = FuturesContract::builder()
            .instrument_id(instrument)
            .raw_symbol(Symbol::from("FUT"))
            .asset_class(AssetClass::Index)
            .underlying(ustr::Ustr::from("INDEX"))
            .activation_ns(1_u64.into())
            .expiration_ns(100_u64.into())
            .currency(currency)
            .price_precision(0)
            .price_increment(Price::from("1"))
            .multiplier(Quantity::from(1))
            .lot_size(Quantity::from(1))
            .ts_event(1_u64.into())
            .ts_init(1_u64.into())
            .build()
            .unwrap();
        let (module, runtime) = if routed {
            let config = FuturesStrategyReplayConfig {
                schema: "nautilus-futures-strategy-replay/v1".into(),
                historical: HistoricalFuturesReplayConfig {
                    schema: "nautilus-historical-futures-replay/v1".into(),
                    venue,
                    dataset: "futures-test".into(),
                    opening_cash_nanos: money(1000).amount_nanos.to_string(),
                    terms: vec![terms],
                    fills: vec![],
                    option_fills: vec![],
                    option_settlements: vec![],
                    sessions: vec![session],
                    expiry_settlements: vec![],
                    cash_adjustments: vec![],
                    order_actions: vec![],
                    fill_orders: std::collections::BTreeMap::new(),
                    liquidation_fills: std::collections::BTreeSet::new(),
                    cancel_on_margin_call: false,
                    equity_sampling: None,
                },
                strategy_id: lane.strategy_id,
                client_id: lane.client_id,
                max_depth_age_ns: 0,
                fee_policy: FuturesStrategyFeePolicy {
                    source_sha256: "b".repeat(64),
                    available_at: 1_u64.into(),
                    effective_from: 1_u64.into(),
                    effective_to: 100_u64.into(),
                    commission_per_contract: money(5),
                    formula,
                },
                partial: true,
                liquidate: false,
            };
            let mut invalid = config.clone();
            invalid.fee_policy.commission_per_contract = money(-1);
            assert!(
                engine
                    .add_futures_strategy_replay(invalid, contract.clone())
                    .is_err()
            );
            assert!(engine.list_venues().is_empty());
            let json = serde_json::to_string(&config).unwrap();
            engine
                .add_futures_strategy_replay_json(&json, contract)
                .unwrap();
            let module = engine
                .venues
                .get(&venue)
                .unwrap()
                .borrow()
                .futures_replay_module()
                .unwrap();
            (module, None)
        } else {
            let module = Rc::new(
                DatedFuturesClearingModule::new(
                    venue,
                    account,
                    "futures-test".into(),
                    money(1000),
                    vec![terms],
                    vec![],
                    vec![session],
                )
                .unwrap()
                .with_market_matching(instrument, 0, Rc::new(Evidence { currency }))
                .unwrap(),
            );
            engine
                .add_venue(
                    SimulatedVenueConfig::builder()
                        .venue(venue)
                        .oms_type(OmsType::Netting)
                        .account_type(AccountType::Margin)
                        .book_type(BookType::L3_MBO)
                        .starting_balances(vec![Money::from("1000 RUB")])
                        .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                        .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
                        .build()
                        .unwrap(),
                )
                .unwrap();
            let runtime = if mirror {
                engine
                    .register_futures_runtime_with_cache(module.clone(), contract, lane)
                    .unwrap()
            } else {
                engine
                    .register_futures_runtime(module.clone(), contract, lane)
                    .unwrap()
            };
            (module, Some(runtime))
        };
        let ask = BookOrder::new(OrderSide::Sell, Price::from("100"), Quantity::from(1), 1);
        let bid = BookOrder::new(OrderSide::Buy, Price::from("120"), Quantity::from(1), 2);
        engine
            .add_data(
                vec![
                    Data::BookDelta(OrderBookDelta::new(
                        instrument,
                        BookAction::Add,
                        ask,
                        0,
                        1,
                        4_u64.into(),
                        4_u64.into(),
                    )),
                    Data::BookDelta(OrderBookDelta::new(
                        instrument,
                        BookAction::Update,
                        ask,
                        0,
                        2,
                        6_u64.into(),
                        6_u64.into(),
                    )),
                    Data::BookDelta(OrderBookDelta::new(
                        instrument,
                        BookAction::Delete,
                        ask,
                        0,
                        3,
                        7_u64.into(),
                        7_u64.into(),
                    )),
                    Data::BookDelta(OrderBookDelta::new(
                        instrument,
                        BookAction::Add,
                        bid,
                        0,
                        4,
                        8_u64.into(),
                        8_u64.into(),
                    )),
                    Data::BookDelta(OrderBookDelta::new(
                        instrument,
                        BookAction::Update,
                        bid,
                        0,
                        5,
                        9_u64.into(),
                        9_u64.into(),
                    )),
                ],
                None,
                true,
                true,
            )
            .unwrap();

        if let Some(runtime) = &runtime {
            assert!(runtime.submit(&buy, formula, money(5)).is_err());
        }
        let published = Rc::new(RefCell::new(Vec::new()));
        let received = published.clone();
        msgbus::subscribe_order_events(
            get_event_order_topic(StrategyId::from("FUTURES-001")).into(),
            TypedHandler::from(move |event: &OrderEventAny| {
                received.borrow_mut().push(event.clone());
            }),
            Some(0),
        );
        let mut previous_notifications = None;
        let expected_causes = [
            Some(buy.command_id),
            Some(expires.command_id),
            Some(canceled.command_id),
            Some(cancel.command_id),
            None, // GTD expiry
            None, // market data fill
            Some(sell.command_id),
            None, // market data fill
        ];

        for _ in 0..2 {
            let buy = buy.clone();
            let expires = expires.clone();
            let canceled = canceled.clone();
            let commands = runtime.clone();
            let cache = engine.kernel.cache.clone();
            let initial_orders = [
                buy_order.clone(),
                expires_order.clone(),
                canceled_order.clone(),
            ];
            let risk = engine.kernel.risk_engine.clone();
            let open: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
                if mirror {
                    for (order, command) in initial_orders.iter().zip([&buy, &expires, &canceled]) {
                        cache
                            .borrow_mut()
                            .add_order(order.clone(), command.position_id, None, false)
                            .unwrap();
                    }
                }

                if let Some(commands) = &commands {
                    commands.submit(&buy, formula, money(5)).unwrap();
                    commands.submit(&expires, formula, money(5)).unwrap();
                    commands.submit(&canceled, formula, money(5)).unwrap();
                    assert!(commands.submit(&buy, formula, money(5)).is_err());
                } else {
                    for command in [&buy, &expires, &canceled] {
                        risk.borrow_mut()
                            .execute(TradingCommand::SubmitOrder(command.clone()));
                    }
                }
            });
            engine
                .kernel
                .clock
                .borrow_mut()
                .set_time_alert_ns(
                    "test-futures-runtime-open",
                    2_u64.into(),
                    Some(TimeEventCallback::from(open)),
                    Some(false),
                )
                .unwrap();
            let cancel = cancel.clone();
            let commands = runtime.clone();
            let execution = engine.kernel.exec_engine.clone();
            let cancel_callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
                if let Some(commands) = &commands {
                    commands.cancel(&cancel).unwrap();
                    assert!(commands.cancel(&cancel).is_err());
                } else {
                    execution
                        .borrow()
                        .execute(TradingCommand::CancelOrder(cancel.clone()));
                }
            });
            engine
                .kernel
                .clock
                .borrow_mut()
                .set_time_alert_ns(
                    "test-futures-runtime-cancel",
                    3_u64.into(),
                    Some(TimeEventCallback::from(cancel_callback)),
                    Some(false),
                )
                .unwrap();
            let sell = sell.clone();
            let sell_order = sell_order.clone();
            let cache = engine.kernel.cache.clone();
            let commands = runtime.clone();
            let risk = engine.kernel.risk_engine.clone();
            let close: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
                if mirror {
                    cache
                        .borrow_mut()
                        .add_order(sell_order.clone(), sell.position_id, None, false)
                        .unwrap();
                }

                if let Some(commands) = &commands {
                    commands.submit(&sell, formula, money(5)).unwrap();
                } else {
                    risk.borrow_mut()
                        .execute(TradingCommand::SubmitOrder(sell.clone()));
                }
            });
            engine
                .kernel
                .clock
                .borrow_mut()
                .set_time_alert_ns(
                    "test-futures-runtime-close",
                    6_u64.into(),
                    Some(TimeEventCallback::from(close)),
                    Some(false),
                )
                .unwrap();

            {
                let (at, total, locked) = (
                    7_u64,
                    if routed { "1095 RUB" } else { "1100 RUB" },
                    "335 RUB",
                );
                let cache = engine.kernel.cache.clone();
                let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
                    let cache = cache.borrow();
                    let native = cache.account_for_venue(&venue).unwrap();
                    let balance = native.balance(Some(currency)).unwrap();
                    assert_eq!(balance.total, Money::from(total));
                    assert_eq!(balance.locked, Money::from(locked));
                    assert_eq!(
                        balance.free.checked_add(balance.locked),
                        Some(balance.total)
                    );
                });
                engine
                    .kernel
                    .clock
                    .borrow_mut()
                    .set_time_alert_ns(
                        &format!("test-futures-margin-lock-{at}"),
                        at.into(),
                        Some(TimeEventCallback::from(callback)),
                        Some(false),
                    )
                    .unwrap();
            }
            engine
                .run(Some(1_u64.into()), Some(10_u64.into()), None, false)
                .unwrap();
            let depth = module.executable_book().unwrap();
            assert_eq!(depth.sequence, 5);
            assert!(depth.best_bid_size().is_none() && depth.best_ask_size().is_none());
            let notifications = module.order_notifications_since(0).unwrap();
            assert_eq!(notifications.len(), 8);
            assert_eq!(
                notifications
                    .iter()
                    .map(|n| n.event.causation_id())
                    .collect::<Vec<_>>(),
                expected_causes
            );

            if mirror {
                assert_eq!(
                    *published.borrow(),
                    notifications
                        .iter()
                        .map(|n| n.event.clone())
                        .collect::<Vec<_>>()
                );
            } else {
                assert!(published.borrow().is_empty());
            }
            published.borrow_mut().clear();
            assert!(matches!(
                &notifications[0].event,
                OrderEventAny::Accepted(_)
            ));
            assert!(matches!(
                &notifications[3].event,
                OrderEventAny::Canceled(_)
            ));
            assert!(matches!(&notifications[4].event, OrderEventAny::Expired(_)));
            assert!(matches!(&notifications[5].event, OrderEventAny::Filled(_)));
            assert!(matches!(
                &notifications[6].event,
                OrderEventAny::Accepted(_)
            ));
            assert!(matches!(&notifications[7].event, OrderEventAny::Filled(_)));
            assert_eq!(
                notifications.iter().map(|n| n.sequence).collect::<Vec<_>>(),
                (1..=8).collect::<Vec<_>>()
            );
            assert_eq!(
                module.order_notifications_since(7).unwrap(),
                notifications[7..]
            );
            assert!(module.order_notifications_since(9).is_err());

            if let Some(previous) = &previous_notifications {
                assert_eq!(previous, &notifications);
            }
            previous_notifications = Some(notifications);
            assert_eq!(module.applied_count(), 1);
            let report = module.last_clearing().unwrap();
            assert_eq!(report.variation, money(100));
            assert_eq!(report.initial_margin, money(150));
            assert_eq!(module.projection().revision(), 3);
            assert_eq!(
                module
                    .projection()
                    .position(&position_id)
                    .unwrap()
                    .quantity(),
                Decimal::ZERO
            );
            {
                let cache = engine.kernel.cache.borrow();
                assert!(
                    cache
                        .positions(None, None, None, Some(&account), None)
                        .is_empty()
                );

                if mirror {
                    use nautilus_model::enums::OrderStatus;

                    for (id, status) in [
                        ("BUY", OrderStatus::Filled),
                        ("SELL", OrderStatus::Filled),
                        ("EXPIRE", OrderStatus::Expired),
                        ("CANCEL", OrderStatus::Canceled),
                    ] {
                        assert_eq!(
                            cache.order(&ClientOrderId::from(id)).unwrap().status(),
                            status
                        );
                    }
                }
                let native = cache.account_for_venue(&venue).unwrap();
                let balance = native.balance(Some(currency)).unwrap();
                assert_eq!(
                    balance.total,
                    Money::from(if routed { "1190 RUB" } else { "1200 RUB" })
                );
                assert_eq!(balance.free, balance.total);
                assert!(balance.locked.is_zero());
            }
            engine.reset().unwrap();
            assert_eq!(module.applied_count(), 0);
            assert_eq!(module.projection().revision(), 0);
            assert_eq!(module.executable_book().unwrap().update_count, 0);
            assert!(module.order_notifications_since(0).unwrap().is_empty());
        }
    }

    #[rstest]
    fn moex_cash_schedule_runs_without_market_data_and_resets() {
        use nautilus_model::financial::{CashReason, ExactMoney};

        use crate::modules::dated_cash::{DatedCashAdjustment, DatedCashModule};
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let event = DatedCashAdjustment {
            event_id: "tax-1".into(),
            source_sha256: "a".repeat(64),
            effective_at: 3_u64.into(),
            available_at: 1_u64.into(),
            reason: CashReason::Tax,
            amount: ExactMoney {
                currency,
                amount_nanos: -10_000_000_000,
            },
        };
        let module =
            Rc::new(DatedCashModule::new(venue, AccountId::from("MOEX-001"), vec![event]).unwrap());
        let config = SimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Cash)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("100 RUB")])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .modules(vec![SimulationModuleHandle::from_rc(module.clone())])
            .build()
            .unwrap();
        engine.add_venue(config).unwrap();
        for _ in 0..2 {
            engine
                .run(Some(1_u64.into()), Some(5_u64.into()), None, false)
                .unwrap();
            assert_eq!(module.applied_count(), 1);
            {
                let cache = engine.kernel.cache.borrow();
                let account = cache.account_for_venue(&venue).unwrap();
                assert_eq!(
                    account.balance(Some(currency)).unwrap().total,
                    Money::from("90 RUB")
                );
            }
            engine.reset().unwrap();
            assert_eq!(module.applied_count(), 0);
        }
    }

    #[rstest]
    fn test_end_drains_diagnostics_callbacks() {
        let trace = Rc::new(RefCell::new(Vec::new()));
        register_actor(TurnActor);

        let module = TestSimulationModule {
            callback_trace: trace.clone(),
            ..Default::default()
        };

        let mut engine = create_engine_with_modules(vec![SimulationModuleHandle::new(module)]);
        engine
            .run(Some(0.into()), Some(1.into()), None, true)
            .unwrap();
        trace.borrow_mut().clear();
        engine.end().unwrap();

        assert_eq!(*trace.borrow(), ["published", "delivered"]);
    }

    #[rstest]
    #[case(false, false, 0, &[])]
    #[case(false, true, 1, &["SIM"])]
    #[case(true, true, 1, &["BINANCE", "SIM"])]
    fn test_run_venue_modules_settles_only_when_enabled(
        #[case] first_enabled: bool,
        #[case] second_enabled: bool,
        #[case] expected_ns: u64,
        #[case] expected_callbacks: &[&str],
    ) {
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let process_count = Rc::new(Cell::new(0));
        let callback_trace = Rc::new(RefCell::new(Vec::new()));
        register_actor(TurnActor);

        for (venue, enabled) in [
            (Venue::from("BINANCE"), first_enabled),
            (Venue::from("SIM"), second_enabled),
        ] {
            let modules = enabled
                .then(|| {
                    SimulationModuleHandle::new(TestSimulationModule {
                        process_count: Rc::clone(&process_count),
                        callback_trace: Rc::clone(&callback_trace),
                        ..Default::default()
                    })
                })
                .into_iter()
                .collect();
            let venue_config = SimulatedVenueConfig::builder()
                .venue(venue)
                .oms_type(OmsType::Netting)
                .account_type(AccountType::Margin)
                .book_type(BookType::L1_MBP)
                .starting_balances(vec![Money::from("1_000_000 USDT")])
                .modules(modules)
                .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                .build()
                .unwrap();
            engine.add_venue(venue_config).unwrap();
        }

        engine
            .run_venue_modules(UnixNanos::from(1), SettlementScope::All)
            .unwrap();

        assert_eq!(
            engine.kernel.clock.borrow().timestamp_ns(),
            UnixNanos::from(expected_ns)
        );
        assert_eq!(
            process_count.get(),
            u32::from(first_enabled) + u32::from(second_enabled)
        );
        assert_eq!(*callback_trace.borrow(), expected_callbacks);
    }

    #[rstest]
    #[case(false, false, 0)]
    #[case(false, true, 1)]
    #[case(true, true, 1)]
    fn test_run_venue_liquidations_settles_only_when_enabled(
        #[case] first_enabled: bool,
        #[case] second_enabled: bool,
        #[case] expected_ns: u64,
    ) {
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();

        for (venue, enabled) in [
            (Venue::from("BINANCE"), first_enabled),
            (Venue::from("SIM"), second_enabled),
        ] {
            let venue_config = SimulatedVenueConfig::builder()
                .venue(venue)
                .oms_type(OmsType::Netting)
                .account_type(AccountType::Margin)
                .book_type(BookType::L1_MBP)
                .starting_balances(vec![Money::from("1_000_000 USDT")])
                .liquidation_enabled(enabled)
                .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                .build()
                .unwrap();
            engine.add_venue(venue_config).unwrap();
        }

        engine
            .run_venue_liquidations(UnixNanos::from(1), SettlementScope::All)
            .unwrap();

        assert_eq!(
            engine.kernel.clock.borrow().timestamp_ns(),
            UnixNanos::from(expected_ns)
        );
    }

    #[cfg(feature = "defi")]
    #[rstest]
    fn test_unsupported_liquidation_precision_aborts_and_requires_reset(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let config = BacktestEngineConfig {
            bypass_logging: true,
            run_analysis: false,
            ..Default::default()
        };

        #[cfg(feature = "streaming")]
        let directory = tempfile::tempdir().unwrap();

        #[cfg(feature = "streaming")]
        let config = {
            use nautilus_system::config::{RotationConfig, StreamingConfig};

            BacktestEngineConfig {
                instance_id: Some(UUID4::new()),
                streaming: Some(StreamingConfig::new(
                    directory.path().to_string_lossy().into_owned(),
                    None,
                    1_000,
                    false,
                    RotationConfig::NoRotation,
                )),
                ..config
            }
        };

        #[cfg(feature = "streaming")]
        let quote_directory = directory
            .path()
            .join("backtest")
            .join(config.instance_id.unwrap().to_string())
            .join("quotes");

        let mut engine = BacktestEngine::new(config).unwrap();

        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt);
        let id = instrument.id();
        let account_id = AccountId::from(format!("{}-001", id.venue).as_str());
        let mut currency = instrument.settlement_currency();
        currency.precision = 18;
        let balance = Money::from_decimal(1000.into(), currency).unwrap();
        let config = SimulatedVenueConfig::builder()
            .venue(id.venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![balance])
            .liquidation_enabled(true)
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        engine.add_venue(config).unwrap();
        engine.add_instrument(&instrument).unwrap();
        let order = OrderTestBuilder::new(OrderType::Market)
            .trader_id(engine.trader_id())
            .instrument_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .build();
        let fill = OrderFilledTestBuilder::new(&order, &instrument)
            .account_id(account_id)
            .build();
        let position = Position::new(&instrument, fill.into());
        engine
            .kernel
            .cache
            .borrow_mut()
            .add_position(&position, OmsType::Netting)
            .unwrap();

        let quotes = [1, 2].map(|ts: u64| {
            Data::Quote(QuoteTick::new(
                id,
                Price::from("1000.00"),
                Price::from("1001.00"),
                Quantity::from("1.000"),
                Quantity::from("1.000"),
                ts.into(),
                ts.into(),
            ))
        });

        engine.add_data(quotes.to_vec(), None, true, true).unwrap();

        let error = engine.run(None, None, None, false).unwrap_err().to_string();
        let finished = engine.run_finished();

        #[cfg(feature = "streaming")]
        let (sealed_file, sealed_quotes) = {
            let files = std::fs::read_dir(&quote_directory)
                .unwrap()
                .collect::<std::io::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(files.len(), 1);
            let path = files[0].path();
            assert_eq!(
                path.extension().and_then(|ext| ext.to_str()),
                Some("feather")
            );
            let bytes = std::fs::read(&path).unwrap();
            (path, bytes)
        };

        assert_eq!(
            error,
            format!(
                "Cannot check liquidation balance for {account_id} ({currency}): Fixed-point precision 18 exceeds maximum float precision 16"
            ),
        );
        assert!(finished.is_some());
        assert!(engine.force_stop);
        assert_eq!(engine.last_liquidation_ns, None);
        assert_eq!(
            engine.run(None, None, None, false).unwrap_err().to_string(),
            error
        );
        assert_eq!(engine.end().unwrap_err().to_string(), error);
        assert_eq!(engine.run_finished(), finished);

        engine.reset().unwrap();
        assert!(engine.terminal_error.is_none());

        #[cfg(feature = "streaming")]
        {
            engine.run(None, None, None, false).unwrap();
            let files = std::fs::read_dir(&quote_directory)
                .unwrap()
                .collect::<std::io::Result<Vec<_>>>()
                .unwrap();

            assert_eq!(files.len(), 2);
            assert!(files.iter().all(|file| {
                file.path().extension().and_then(|ext| ext.to_str()) == Some("feather")
            }));
            assert_eq!(std::fs::read(sealed_file).unwrap(), sealed_quotes);
        }
    }

    #[cfg(feature = "defi")]
    #[rstest]
    fn test_liquidation_plans_all_venues_before_emitting_orders(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let ts = UnixNanos::from(1);
        let (handler, events) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
        msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);

        for (venue, precision) in [(Venue::from("SIM1"), 16), (Venue::from("SIM2"), 18)] {
            let mut contract = crypto_perpetual_ethusdt.clone();
            contract.id = InstrumentId::new(contract.id.symbol, venue);
            let instrument = InstrumentAny::CryptoPerpetual(contract);
            let id = instrument.id();
            let settlement = instrument.settlement_currency();
            let mut currency = settlement;
            currency.precision = precision;
            let total = Money::from_decimal(1000.into(), settlement).unwrap();
            let balance = AccountBalance::new(total, Money::zero(settlement), total);
            let maintenance = Money::from_decimal(2000.into(), currency).unwrap();
            let margin = MarginBalance::new(Money::zero(currency), maintenance, Some(id));
            let config = SimulatedVenueConfig::builder()
                .venue(venue)
                .oms_type(OmsType::Netting)
                .account_type(AccountType::Margin)
                .book_type(BookType::L1_MBP)
                .starting_balances(vec![total])
                .liquidation_enabled(true)
                .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
                .build()
                .unwrap();
            engine.add_venue(config).unwrap();
            engine.add_instrument(&instrument).unwrap();
            let account_id = AccountId::from(format!("{venue}-001").as_str());

            let state = AccountState::new(
                account_id,
                AccountType::Margin,
                vec![balance],
                vec![margin],
                false,
                UUID4::new(),
                ts,
                ts,
                None,
            );

            let account = AccountAny::Margin(MarginAccount::new(state, false));
            let size = Quantity::from("1.000");
            let price = Price::from("1000.00");
            let order = OrderTestBuilder::new(OrderType::Market)
                .trader_id(engine.trader_id())
                .instrument_id(id)
                .client_order_id(ClientOrderId::from(format!("O-{venue}").as_str()))
                .side(OrderSide::Buy)
                .quantity(size)
                .build();
            let fill = OrderFilledTestBuilder::new(&order, &instrument)
                .account_id(account_id)
                .position_id(PositionId::from(format!("P-{venue}").as_str()))
                .last_px(price)
                .build();
            let position = Position::new(&instrument, fill.into());
            let quote = QuoteTick::new(id, price, price, size, size, ts, ts);

            {
                let mut cache = engine.kernel.cache.borrow_mut();
                cache.add_account(account).unwrap();
                cache.add_position(&position, OmsType::Netting).unwrap();
                cache.add_quote(quote).unwrap();
            }

            engine.venues[&venue]
                .borrow_mut()
                .process_quote_tick(&quote)
                .unwrap();
        }

        let result = engine.run_venue_liquidations(ts, SettlementScope::All);
        let error = format!(
            "Cannot check liquidation maintenance margin for {}.SIM2 ({}): Fixed-point precision 18 exceeds maximum float precision 16",
            crypto_perpetual_ethusdt.id.symbol,
            crypto_perpetual_ethusdt.settlement_currency(),
        );

        assert_eq!(result.unwrap_err().to_string(), error);
        assert!(events.get_messages().is_empty());
        assert_eq!(engine.last_liquidation_ns, None);

        engine.abort_run();
        engine.try_get_result().unwrap();
        assert_eq!(
            engine.get_canonical_result().unwrap_err().to_string(),
            error
        );
    }

    #[rstest]
    fn test_immediate_submit_defers_order_events(crypto_perpetual_ethusdt: CryptoPerpetual) {
        let engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(engine.trader_id())
            .instrument_id(crypto_perpetual_ethusdt.id)
            .client_order_id(ClientOrderId::from("O-IMMEDIATE-SUBMIT"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .price(Price::from("1000.00"))
            .build();
        engine
            .kernel
            .cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(ClientId::from("BINANCE")), false)
            .unwrap();

        send_execution_command(TradingCommand::SubmitOrder(SubmitOrder::new(
            order.trader_id(),
            Some(ClientId::from("BINANCE")),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.init_event().clone(),
            order.exec_algorithm_id(),
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )));

        {
            let cache = engine.kernel.cache.borrow();
            let cached_order = cache.order(&order.client_order_id()).unwrap();
            assert_eq!(cached_order.status(), OrderStatus::Initialized);
            assert_eq!(cached_order.event_count(), 1);
        }

        engine.drain_command_queues().unwrap();

        let cache = engine.kernel.cache.borrow();
        let cached_order = cache.order(&order.client_order_id()).unwrap();
        let events = cached_order.events();
        assert!(matches!(events[1], OrderEventAny::Submitted(_)));
        assert!(matches!(events[2], OrderEventAny::Accepted(_)));
    }

    #[rstest]
    fn test_immediate_modify_submitted_order_defers_updated_event(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(engine.trader_id())
            .instrument_id(crypto_perpetual_ethusdt.id)
            .client_order_id(ClientOrderId::from("O-IMMEDIATE-MODIFY"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .price(Price::from("1000.00"))
            .build();
        let account_id = AccountId::from("BINANCE-001");
        engine
            .kernel
            .cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(ClientId::from("BINANCE")), false)
            .unwrap();
        engine
            .kernel
            .cache
            .borrow_mut()
            .update_order(&TestOrderEventStubs::submitted(&order, account_id))
            .unwrap();

        send_execution_command(TradingCommand::ModifyOrder(ModifyOrder::new(
            order.trader_id(),
            Some(ClientId::from("BINANCE")),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            None,
            Some(Quantity::from("2.000")),
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1),
            None,
            None,
            None,
        )));

        {
            let cache = engine.kernel.cache.borrow();
            let cached_order = cache.order(&order.client_order_id()).unwrap();
            assert_eq!(cached_order.quantity(), Quantity::from("1.000"));
            assert!(matches!(
                cached_order.events().last(),
                Some(OrderEventAny::Submitted(_))
            ));
        }

        engine.drain_command_queues().unwrap();

        let cache = engine.kernel.cache.borrow();
        let order = cache.order(&order.client_order_id()).unwrap();
        assert_eq!(order.quantity(), Quantity::from("2.000"));
        assert!(matches!(
            order.events().last(),
            Some(OrderEventAny::Updated(_))
        ));
    }

    #[rstest]
    fn test_immediate_modifies_preserve_pending_quantity_and_matching_price(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(engine.trader_id())
            .instrument_id(crypto_perpetual_ethusdt.id)
            .client_order_id(ClientOrderId::from("O-IMMEDIATE-MODIFY-FILL"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .price(Price::from("1000.00"))
            .build();
        engine
            .kernel
            .cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(ClientId::from("BINANCE")), false)
            .unwrap();
        send_execution_command(TradingCommand::SubmitOrder(SubmitOrder::new(
            order.trader_id(),
            Some(ClientId::from("BINANCE")),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.init_event().clone(),
            order.exec_algorithm_id(),
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )));
        engine.drain_command_queues().unwrap();

        for (quantity, price) in [
            (Some(Quantity::from("2.000")), None),
            (None, Some(Price::from("1005.00"))),
        ] {
            send_execution_command(TradingCommand::ModifyOrder(ModifyOrder::new(
                order.trader_id(),
                Some(ClientId::from("BINANCE")),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                None,
                quantity,
                price,
                None,
                UUID4::new(),
                UnixNanos::from(1),
                None,
                None,
                None,
            )));
        }
        {
            let cache = engine.kernel.cache.borrow();
            let cached = cache.order(&order.client_order_id()).unwrap();
            assert_eq!(cached.quantity(), Quantity::from("1.000"));
            assert_eq!(cached.price(), Some(Price::from("1000.00")));
            assert_eq!(cached.event_count(), 3);
        }
        engine.drain_command_queues().unwrap();
        {
            let cache = engine.kernel.cache.borrow();
            let cached = cache.order(&order.client_order_id()).unwrap();
            assert_eq!(cached.quantity(), Quantity::from("2.000"));
            assert_eq!(cached.price(), Some(Price::from("1005.00")));
            assert_eq!(cached.event_count(), 5);
        }

        let quote = QuoteTick::new(
            order.instrument_id(),
            Price::from("1003.00"),
            Price::from("1004.00"),
            Quantity::from("3.000"),
            Quantity::from("4.000"),
            UnixNanos::from(2),
            UnixNanos::from(2),
        );
        msgbus::send_quote(
            format!(
                "SimulatedExchange.process_new_quote.{}",
                order.instrument_id().venue
            )
            .into(),
            &quote,
        );
        let cache = engine.kernel.cache.borrow();
        let cached = cache.order(&order.client_order_id()).unwrap();
        assert_eq!(cached.status(), OrderStatus::Filled);
        assert_eq!(cached.quantity(), Quantity::from("2.000"));
        assert_eq!(cached.filled_qty(), Quantity::from("2.000"));
        assert_eq!(cached.leaves_qty(), Quantity::from("0.000"));
        assert_eq!(cached.event_count(), 6);
        let OrderEventAny::Filled(fill) = cached.last_event() else {
            panic!("Expected final fill");
        };
        assert_eq!(fill.last_px, Price::from("1005.00"));
        assert_eq!(fill.last_qty, Quantity::from("2.000"));
        assert_eq!(fill.liquidity_side, LiquiditySide::Maker);
    }

    #[rstest]
    #[case::immediate(false)]
    #[case::queued(true)]
    fn test_batch_reduce_only_modifies_share_position_quantity(
        crypto_perpetual_ethusdt: CryptoPerpetual,
        #[case] use_message_queue: bool,
        #[values(false, true)] first_reduce_only: bool,
    ) {
        let instrument = crypto_perpetual_ethusdt;
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue_config = SimulatedVenueConfig::builder()
            .venue(instrument.id().venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("1_000_000 USDT")])
            .use_message_queue(use_message_queue)
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        engine.add_venue(venue_config).unwrap();
        engine
            .add_instrument(&InstrumentAny::CryptoPerpetual(instrument.clone()))
            .unwrap();
        let exchange = engine.venues.get(&instrument.id().venue).unwrap().clone();
        exchange.borrow_mut().initialize_account();
        msgbus::send_quote(
            format!(
                "SimulatedExchange.process_new_quote.{}",
                instrument.id().venue
            )
            .into(),
            &QuoteTick::new(
                instrument.id(),
                Price::from("1000.00"),
                Price::from("1001.00"),
                Quantity::from("1.000"),
                Quantity::from("1.000"),
                UnixNanos::default(),
                UnixNanos::default(),
            ),
        );
        let opening = OrderTestBuilder::new(OrderType::Market)
            .trader_id(engine.trader_id())
            .instrument_id(instrument.id())
            .client_order_id(ClientOrderId::from("O-OPEN-SHORT"))
            .side(OrderSide::Sell)
            .quantity(Quantity::from("0.500"))
            .build();
        let closing =
            [("O-CLOSE-FIRST", "0.400"), ("O-CLOSE-SECOND", "0.300")].map(|(id, quantity)| {
                OrderTestBuilder::new(OrderType::Limit)
                    .trader_id(engine.trader_id())
                    .instrument_id(instrument.id())
                    .client_order_id(ClientOrderId::from(id))
                    .side(OrderSide::Buy)
                    .quantity(Quantity::from(quantity))
                    .price(Price::from("999.00"))
                    .reduce_only(id != "O-CLOSE-FIRST" || first_reduce_only)
                    .build()
            });

        for order in [&opening, &closing[0], &closing[1]] {
            engine
                .kernel
                .cache
                .borrow_mut()
                .add_order(order.clone(), None, Some(ClientId::from("BINANCE")), false)
                .unwrap();
            send_execution_command(TradingCommand::SubmitOrder(SubmitOrder::new(
                order.trader_id(),
                Some(ClientId::from("BINANCE")),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                order.init_event().clone(),
                order.exec_algorithm_id(),
                None,
                None,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            )));
            engine.drain_command_queues().unwrap();
            exchange.borrow_mut().process(UnixNanos::default());
            engine.drain_command_queues().unwrap();
        }
        {
            let cache = engine.kernel.cache.borrow();
            let position = cache
                .position_for_order(&opening.client_order_id())
                .unwrap();
            assert!(position.is_short());
            assert_eq!(position.quantity, Quantity::from("0.500"));

            for order in &closing {
                let cached = cache.order(&order.client_order_id()).unwrap();
                assert_eq!(cached.status(), OrderStatus::Accepted);
                assert_eq!(cached.quantity(), order.quantity());
                assert_eq!(cached.filled_qty(), Quantity::from("0.000"));
            }
        }
        let modifies = closing
            .iter()
            .map(|order| {
                ModifyOrder::new(
                    order.trader_id(),
                    Some(ClientId::from("BINANCE")),
                    order.strategy_id(),
                    order.instrument_id(),
                    order.client_order_id(),
                    None,
                    None,
                    Some(Price::from("1002.00")),
                    None,
                    UUID4::new(),
                    UnixNanos::from(1),
                    None,
                    None,
                    None,
                )
            })
            .collect();
        exchange.borrow_mut().process(UnixNanos::from(1));
        send_execution_command(TradingCommand::ModifyOrders(BatchModifyOrders::new(
            opening.trader_id(),
            Some(ClientId::from("BINANCE")),
            opening.strategy_id(),
            opening.instrument_id(),
            modifies,
            UUID4::new(),
            UnixNanos::from(1),
            None,
            None,
            None,
        )));
        engine.drain_command_queues().unwrap();
        exchange.borrow_mut().process(UnixNanos::from(1));
        engine.drain_command_queues().unwrap();

        let cache = engine.kernel.cache.borrow();
        let filled = closing
            .each_ref()
            .map(|order| cache.order(&order.client_order_id()).unwrap().filled_qty());
        let position = cache
            .position_for_order(&opening.client_order_id())
            .unwrap();
        assert_eq!(
            (filled, position.side, position.quantity),
            (
                [Quantity::from("0.400"), Quantity::from("0.100")],
                PositionSide::Flat,
                Quantity::from("0.000"),
            ),
        );
    }

    #[rstest]
    fn test_immediate_market_data_dispatches_fill_synchronously(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(engine.trader_id())
            .instrument_id(crypto_perpetual_ethusdt.id)
            .client_order_id(ClientOrderId::from("O-IMMEDIATE-QUOTE-FILL"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .price(Price::from("1000.00"))
            .build();
        engine
            .kernel
            .cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(ClientId::from("BINANCE")), false)
            .unwrap();

        send_execution_command(TradingCommand::SubmitOrder(SubmitOrder::new(
            order.trader_id(),
            Some(ClientId::from("BINANCE")),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.init_event().clone(),
            order.exec_algorithm_id(),
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )));
        engine.drain_command_queues().unwrap();

        let quote = QuoteTick::new(
            order.instrument_id(),
            Price::from("999.00"),
            Price::from("1000.00"),
            Quantity::from("1.000"),
            Quantity::from("1.000"),
            UnixNanos::from(1),
            UnixNanos::from(1),
        );
        msgbus::send_quote(
            format!(
                "SimulatedExchange.process_new_quote.{}",
                order.instrument_id().venue
            )
            .into(),
            &quote,
        );

        let cache = engine.kernel.cache.borrow();
        let cached_order = cache.order(&order.client_order_id()).unwrap();
        assert_eq!(cached_order.status(), OrderStatus::Filled);
        assert!(matches!(
            cached_order.events().last(),
            Some(OrderEventAny::Filled(_))
        ));
    }

    #[rstest]
    fn test_index_references_leave_resting_order_and_execution_book_unchanged(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let id = crypto_perpetual_ethusdt.id;
        let exchange = &engine.venues[&id.venue];

        let bar = |aggregation, source, price, ts| {
            let price = Price::from(price);

            Bar::new(
                BarType::new(
                    id,
                    BarSpecification::new(1, aggregation, source),
                    AggregationSource::External,
                ),
                price,
                price,
                price,
                price,
                Quantity::from("10.000"),
                ts,
                ts,
            )
        };

        let last = bar(BarAggregation::Hour, PriceType::Last, "1010.00", 1.into());
        exchange.borrow_mut().process_bar(last).unwrap();

        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(engine.trader_id())
            .instrument_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .price(Price::from("1000.00"))
            .build();
        let order_id = order.client_order_id();
        engine
            .kernel
            .cache
            .borrow_mut()
            .add_order(order.clone(), None, None, false)
            .unwrap();
        send_execution_command(TradingCommand::SubmitOrder(create_submit_order_command(
            &order,
        )));
        engine.drain_command_queues().unwrap();

        let book_before = {
            let exchange = exchange.borrow();
            let book = exchange.get_book(id).unwrap();

            (
                book.best_bid_price(),
                book.best_ask_price(),
                book.update_count,
            )
        };

        let index = bar(BarAggregation::Minute, PriceType::Index, "990.00", 2.into());
        exchange.borrow_mut().process_bar(index).unwrap();
        let mut processed = AHashSet::new();

        for row in [
            Data::Bar(index),
            Data::IndexPrice(IndexPriceUpdate::new(
                id,
                Price::from("985.00"),
                3.into(),
                3.into(),
            )),
        ] {
            let data = DataRef::from(&row);
            assert!(matches!(
                BacktestEngine::settlement_scope(data),
                SettlementScope::Data(None)
            ));
            BacktestEngine::route_data_to_exchange(
                &engine.venues,
                &mut processed,
                &engine.kernel.clock,
                data,
            )
            .unwrap();
        }

        {
            let exchange = exchange.borrow();
            let book = exchange.get_book(id).unwrap();
            assert_eq!(
                (
                    book.best_bid_price(),
                    book.best_ask_price(),
                    book.update_count
                ),
                book_before,
            );
        }

        assert_eq!(
            engine
                .kernel
                .cache
                .borrow()
                .order(&order_id)
                .unwrap()
                .status(),
            OrderStatus::Accepted,
        );

        let last = bar(BarAggregation::Hour, PriceType::Last, "995.00", 4.into());
        exchange.borrow_mut().process_bar(last).unwrap();
        assert_eq!(
            engine
                .kernel
                .cache
                .borrow()
                .order(&order_id)
                .unwrap()
                .status(),
            OrderStatus::Filled,
        );
    }

    #[rstest]
    fn test_immediate_cancel_of_order_with_deferred_acceptance(
        #[values(
            DeferredAcceptance::Initialized,
            DeferredAcceptance::Released,
            DeferredAcceptance::OcoSibling,
            DeferredAcceptance::BracketChildren
        )]
        scenario: DeferredAcceptance,
        #[values(true, false)] cancel_all: bool,
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let mut engine = create_immediate_engine(&crypto_perpetual_ethusdt);
        let instrument_id = crypto_perpetual_ethusdt.id;
        engine
            .add_strategy(DeferredAcceptanceCancelStrategy::new(
                instrument_id,
                scenario,
                cancel_all,
            ))
            .unwrap();
        let quote = |bid: &str, ask: &str, ts: u64| {
            Data::Quote(QuoteTick::new(
                instrument_id,
                Price::from(bid),
                Price::from(ask),
                Quantity::from("1.000"),
                Quantity::from("1.000"),
                UnixNanos::from(ts),
                UnixNanos::from(ts),
            ))
        };
        engine
            .add_data(
                vec![
                    quote("1000.00", "1001.00", 1),
                    quote("1002.00", "1003.00", 2),
                ],
                None,
                true,
                true,
            )
            .unwrap();

        engine.run(None, None, None, false).unwrap();

        assert!(
            engine.venues[&instrument_id.venue]
                .borrow()
                .get_open_orders(Some(instrument_id))
                .is_empty()
        );
        let cache = engine.kernel.cache.borrow();
        let orders = cache.orders(None, Some(&instrument_id), None, None, None);
        let expected_orders = match scenario {
            DeferredAcceptance::BracketChildren => 3,
            DeferredAcceptance::OcoSibling => 2,
            DeferredAcceptance::Initialized | DeferredAcceptance::Released => 1,
        };
        assert_eq!(orders.len(), expected_orders);

        for order in &orders {
            assert_eq!(order.status(), OrderStatus::Canceled);
            let events = order.events();

            // Parked bracket children are canceled before the venue accepts them
            let matched = if order.parent_order_id().is_some() {
                matches!(
                    events.as_slice(),
                    [
                        OrderEventAny::Initialized(_),
                        OrderEventAny::Submitted(_),
                        OrderEventAny::Canceled(_),
                    ]
                )
            } else {
                matches!(
                    events.as_slice(),
                    [
                        ..,
                        OrderEventAny::Submitted(_),
                        OrderEventAny::Accepted(_),
                        OrderEventAny::Canceled(_),
                    ]
                )
            };
            assert!(matched, "unexpected events {events:?}");
        }
    }

    // Cancels a bracket's parked take-profit, then lets the entry fill on a later quote
    #[derive(Debug)]
    struct CancelParkedChildStrategy {
        core: StrategyCore,
        instrument_id: InstrumentId,
        same_handler: bool,
        quote_count: usize,
        take_profit: Option<ClientOrderId>,
    }

    impl CancelParkedChildStrategy {
        fn new(instrument_id: InstrumentId, same_handler: bool) -> Self {
            Self {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(StrategyId::from("PARKED-CANCEL-001")),
                    ..Default::default()
                }),
                instrument_id,
                same_handler,
                quote_count: 0,
                take_profit: None,
            }
        }
    }

    impl DataActor for CancelParkedChildStrategy {
        fn on_start(&mut self) -> anyhow::Result<()> {
            self.subscribe_quotes(self.instrument_id, None, None);
            Ok(())
        }

        fn on_quote(&mut self, _quote: &QuoteTick) -> anyhow::Result<()> {
            self.quote_count += 1;

            if self.quote_count == 1 {
                let instrument_id = self.instrument_id;
                let orders = self
                    .order()
                    .bracket()
                    .instrument_id(instrument_id)
                    .order_side(OrderSide::Buy)
                    .quantity(Quantity::from("1.000"))
                    .entry_order_type(OrderType::Limit)
                    .entry_price(Price::from("1000.00"))
                    .tp_price(Price::from("1100.00"))
                    .sl_trigger_price(Price::from("800.00"))
                    .call();
                self.take_profit = orders
                    .iter()
                    .find(|order| {
                        order.order_type() == OrderType::Limit && order.parent_order_id().is_some()
                    })
                    .map(Order::client_order_id);
                self.submit_order_list(orders, None, None, None)?;
            }

            let cancel_quote = if self.same_handler { 1 } else { 2 };

            if self.quote_count == cancel_quote {
                self.cancel_order(self.take_profit.unwrap(), None, None)?;
            }
            Ok(())
        }
    }

    nautilus_strategy!(CancelParkedChildStrategy);

    #[rstest]
    fn test_cancel_parked_oto_child_stays_canceled_after_entry_fills(
        #[values(false, true)] use_message_queue: bool,
        #[values(false, true)] same_handler: bool,
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let mut engine =
            create_engine_with_message_queue(&crypto_perpetual_ethusdt, use_message_queue);
        let instrument_id = crypto_perpetual_ethusdt.id;
        engine
            .add_strategy(CancelParkedChildStrategy::new(instrument_id, same_handler))
            .unwrap();
        let quote = |bid: &str, ask: &str, ts: u64| {
            Data::Quote(QuoteTick::new(
                instrument_id,
                Price::from(bid),
                Price::from(ask),
                Quantity::from("1.000"),
                Quantity::from("1.000"),
                UnixNanos::from(ts),
                UnixNanos::from(ts),
            ))
        };
        engine
            .add_data(
                vec![
                    quote("999.00", "1001.00", 1),
                    quote("999.00", "1001.00", 2),
                    quote("999.00", "1000.00", 3),
                ],
                None,
                true,
                true,
            )
            .unwrap();

        engine.run(None, None, None, false).unwrap();

        assert!(
            engine.venues[&instrument_id.venue]
                .borrow()
                .get_open_orders(Some(instrument_id))
                .is_empty()
        );
        let cache = engine.kernel.cache.borrow();
        let orders = cache.orders(None, Some(&instrument_id), None, None, None);
        assert_eq!(orders.len(), 3);

        for order in &orders {
            // Canceling the take-profit also cancels its OUO stop-loss
            let expected = if order.parent_order_id().is_some() {
                OrderStatus::Canceled
            } else {
                OrderStatus::Filled
            };
            assert_eq!(
                order.status(),
                expected,
                "unexpected events {:?}",
                order.events()
            );
        }
    }

    // Submits a bracket whose post-only entry crosses, then starts a market exit
    #[derive(Debug)]
    struct RejectedEntryExitStrategy {
        core: StrategyCore,
        instrument_id: InstrumentId,
        quote_count: usize,
        exits: Rc<Cell<usize>>,
    }

    impl DataActor for RejectedEntryExitStrategy {
        fn on_start(&mut self) -> anyhow::Result<()> {
            self.subscribe_quotes(self.instrument_id, None, None);
            Ok(())
        }

        fn on_quote(&mut self, _quote: &QuoteTick) -> anyhow::Result<()> {
            self.quote_count += 1;

            match self.quote_count {
                1 => {
                    let instrument_id = self.instrument_id;
                    let orders = self
                        .order()
                        .bracket()
                        .instrument_id(instrument_id)
                        .order_side(OrderSide::Buy)
                        .quantity(Quantity::from("1.000"))
                        .entry_order_type(OrderType::Limit)
                        .entry_price(Price::from("1001.00"))
                        .entry_post_only(true)
                        .tp_price(Price::from("1100.00"))
                        .sl_trigger_price(Price::from("800.00"))
                        .call();
                    self.submit_order_list(orders, None, None, None)
                }
                2 => self.market_exit(),
                _ => Ok(()),
            }
        }
    }

    nautilus_strategy!(RejectedEntryExitStrategy, {
        fn post_market_exit(&mut self) {
            self.exits.set(self.exits.get() + 1);
        }
    });

    #[rstest]
    fn test_rejected_oto_parent_rejects_children_and_market_exit_completes(
        #[values(false, true)] use_message_queue: bool,
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let mut engine =
            create_engine_with_message_queue(&crypto_perpetual_ethusdt, use_message_queue);
        let instrument_id = crypto_perpetual_ethusdt.id;
        let exits = Rc::new(Cell::new(0));
        engine
            .add_strategy(RejectedEntryExitStrategy {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(StrategyId::from("REJECTED-ENTRY-001")),
                    ..Default::default()
                }),
                instrument_id,
                quote_count: 0,
                exits: Rc::clone(&exits),
            })
            .unwrap();
        let quotes = [1, 2, 3]
            .into_iter()
            .map(|secs: u64| {
                let ts = UnixNanos::from(secs * 1_000_000_000);
                Data::Quote(QuoteTick::new(
                    instrument_id,
                    Price::from("1000.00"),
                    Price::from("1001.00"),
                    Quantity::from("1.000"),
                    Quantity::from("1.000"),
                    ts,
                    ts,
                ))
            })
            .collect();
        engine.add_data(quotes, None, true, true).unwrap();

        engine.run(None, None, None, false).unwrap();

        let cache = engine.kernel.cache.borrow();
        let orders = cache.orders(None, Some(&instrument_id), None, None, None);
        assert_eq!(orders.len(), 3);

        for order in &orders {
            assert_eq!(
                order.status(),
                OrderStatus::Rejected,
                "unexpected events {:?}",
                order.events()
            );
        }
        assert_eq!(exits.get(), 1);
    }

    // Submits a bracket whose market entry is larger than the top-of-book size
    #[derive(Debug)]
    struct MultiStepEntryStrategy {
        core: StrategyCore,
        instrument_id: InstrumentId,
        submitted: bool,
    }

    impl DataActor for MultiStepEntryStrategy {
        fn on_start(&mut self) -> anyhow::Result<()> {
            self.subscribe_quotes(self.instrument_id, None, None);
            Ok(())
        }

        fn on_quote(&mut self, _quote: &QuoteTick) -> anyhow::Result<()> {
            if self.submitted {
                return Ok(());
            }
            self.submitted = true;
            let orders = self
                .order()
                .bracket()
                .instrument_id(self.instrument_id)
                .order_side(OrderSide::Buy)
                .quantity(Quantity::from("2.000"))
                .tp_price(Price::from("1100.00"))
                .sl_trigger_price(Price::from("800.00"))
                .call();
            self.submit_order_list(orders, None, None, None)
        }
    }

    nautilus_strategy!(MultiStepEntryStrategy);

    #[rstest]
    fn test_full_trigger_market_entry_filling_in_steps_releases_children(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let instrument_id = crypto_perpetual_ethusdt.id;
        let venue_config = SimulatedVenueConfig::builder()
            .venue(instrument_id.venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("1_000_000 USDT")])
            .oto_full_trigger(true)
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        engine.add_venue(venue_config).unwrap();
        engine
            .add_instrument(&InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt))
            .unwrap();
        engine
            .add_strategy(MultiStepEntryStrategy {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(StrategyId::from("MULTI-STEP-001")),
                    ..Default::default()
                }),
                instrument_id,
                submitted: false,
            })
            .unwrap();
        let quotes = [1, 2]
            .into_iter()
            .map(|secs: u64| {
                let ts = UnixNanos::from(secs * 1_000_000_000);
                Data::Quote(QuoteTick::new(
                    instrument_id,
                    Price::from("1000.00"),
                    Price::from("1001.00"),
                    Quantity::from("1.000"),
                    Quantity::from("1.000"),
                    ts,
                    ts,
                ))
            })
            .collect();
        engine.add_data(quotes, None, true, true).unwrap();

        engine.run(None, None, None, false).unwrap();

        let cache = engine.kernel.cache.borrow();
        let orders = cache.orders(None, Some(&instrument_id), None, None, None);
        assert_eq!(orders.len(), 3);

        for order in &orders {
            let fill_count = order
                .events()
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Filled(_)))
                .count();
            let expected = if order.parent_order_id().is_none() {
                assert!(fill_count > 1, "entry filled in {fill_count} step(s)");
                OrderStatus::Filled
            } else {
                OrderStatus::Accepted
            };
            assert_eq!(
                order.status(),
                expected,
                "unexpected events {:?}",
                order.events()
            );
        }
    }

    #[rstest]
    #[case::strategy(&["ROLL"], SettlementScope::Data(None), true)]
    #[case::snapshots(
        &["portfolio_equity_curve.SIM-001", "portfolio_snapshot.SIM-001"],
        SettlementScope::Data(None),
        false
    )]
    #[case::strategy_first(
        &["a_strategy", "portfolio_equity_curve.SIM-001"],
        SettlementScope::Data(None),
        true
    )]
    #[case::strategy_last(
        &["portfolio_equity_curve.SIM-001", "z_strategy"],
        SettlementScope::Data(None),
        true
    )]
    #[case::snapshots_after_bar(&["portfolio_snapshot.SIM-001"], SettlementScope::All, true)]
    fn test_timer_handler_sets_last_ns_to_fire_time(
        #[case] timer_names: &[&str],
        #[case] prior_scope: SettlementScope,
        #[case] settle_all: bool,
    ) {
        let mut engine = create_engine();
        engine.last_ns = UnixNanos::from(30);
        let fired = Rc::new(Cell::new(0));
        let fired_clone = Rc::clone(&fired);
        let callback = TimeEventCallback::RustLocal(Rc::new(move |_| {
            fired_clone.set(fired_clone.get() + 1);
        }));

        for name in timer_names {
            engine
                .kernel
                .clock
                .borrow_mut()
                .set_timer_ns(
                    name,
                    DurationNanos::new(1),
                    Some(UnixNanos::from(20)),
                    None,
                    Some(callback.clone()),
                    Some(true),
                    Some(true),
                )
                .unwrap();
        }

        let clocks = engine.collect_all_clocks();

        for clock in clocks.iter() {
            BacktestEngine::advance_clock_on_accumulator(
                &mut engine.accumulator,
                clock,
                UnixNanos::from(30),
            );
        }

        let settlement_scope = engine
            .run_timer_handlers_at(UnixNanos::from(20), prior_scope)
            .unwrap();

        assert_eq!(fired.get(), timer_names.len());
        assert_eq!(engine.last_ns, UnixNanos::from(20));
        assert_eq!(matches!(settlement_scope, SettlementScope::All), settle_all);
        assert_eq!(
            matches!(settlement_scope, SettlementScope::Data(None)),
            !settle_all,
        );
    }

    #[rstest]
    #[case::complete(false, false, 25)]
    #[case::shutdown(true, false, 20)]
    #[case::shutdown_before_next_timer(true, true, 20)]
    fn test_flush_accumulator_events_sets_last_ns_for_completion(
        #[case] shutdown: bool,
        #[case] process_next: bool,
        #[case] expected_last_ns: u64,
    ) {
        let mut engine = create_engine();
        let last_ns = UnixNanos::from(25);
        let ts_now = UnixNanos::from(30);
        engine.last_ns = last_ns;
        let clocks = engine.collect_all_clocks();
        BacktestEngine::set_all_clocks_time(&clocks, last_ns);
        let fired = Rc::new(Cell::new(false));
        let fired_clone = Rc::clone(&fired);
        let observed_ns = Rc::new(Cell::new(UnixNanos::default()));
        let observed_ns_clone = Rc::clone(&observed_ns);
        let clock = Rc::clone(&engine.kernel.clock);
        let shutdown_requested = engine.kernel.shutdown_flag();
        let callback = TimeEventCallback::RustLocal(Rc::new(move |_| {
            fired_clone.set(true);
            observed_ns_clone.set(clock.borrow().timestamp_ns());
            shutdown_requested.set(shutdown);
        }));
        engine
            .kernel
            .clock
            .borrow_mut()
            .set_timer_ns(
                "ROLL",
                DurationNanos::new(100),
                Some(UnixNanos::from(20)),
                None,
                Some(callback),
                Some(true),
                Some(true),
            )
            .unwrap();

        if process_next {
            engine.end_ns = UnixNanos::from(200);
            assert!(engine.process_next_timer().unwrap());
        } else {
            engine
                .flush_accumulator_events(ts_now, SettlementScope::Data(None))
                .unwrap();
        }

        assert!(fired.get());
        assert_eq!(observed_ns.get(), UnixNanos::from(20));
        assert_eq!(engine.kernel.is_shutdown_requested(), shutdown);
        assert_eq!(engine.last_ns, UnixNanos::from(expected_last_ns));
    }

    // Returns an engine with `instrument` registered and a quote in its book
    fn engine_with_quoted_instrument(instrument: &InstrumentAny) -> BacktestEngine {
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = instrument.id().venue;
        let venue_config = SimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("1_000_000 USDT")])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        engine.add_venue(venue_config).unwrap();
        engine.add_instrument(instrument).unwrap();
        let quote = QuoteTick::new(
            instrument.id(),
            Price::from("1000.00"),
            Price::from("1001.00"),
            Quantity::from("1.000"),
            Quantity::from("1.000"),
            UnixNanos::default(),
            UnixNanos::default(),
        );
        msgbus::send_quote(
            format!("SimulatedExchange.process_new_quote.{venue}").into(),
            &quote,
        );
        engine
    }

    fn assert_original_registration_kept(engine: &BacktestEngine, instrument: &InstrumentAny) {
        let instrument_id = instrument.id();
        let exchange = engine.venues.get(&instrument_id.venue).unwrap().borrow();
        let matching_engine = exchange.get_matching_engine(&instrument_id).unwrap();
        assert_eq!(matching_engine.raw_id, 1);
        assert_eq!(
            exchange.best_bid_price(instrument_id),
            Some(Price::from("1000.00"))
        );
        assert_eq!(
            exchange.best_ask_price(instrument_id),
            Some(Price::from("1001.00"))
        );
        let cache = engine.kernel.cache.borrow();
        let cached = cache.instrument(&instrument_id).unwrap();
        assert_eq!(Instrument::ts_init(cached), Instrument::ts_init(instrument));
        assert_eq!(cached.max_quantity(), instrument.max_quantity());
    }

    #[rstest]
    fn test_readd_identical_instrument_keeps_matching_engine(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt.clone());
        let mut engine = engine_with_quoted_instrument(&instrument);
        let mut restamped = crypto_perpetual_ethusdt;
        restamped.ts_event = UnixNanos::from(5);
        restamped.ts_init = UnixNanos::from(5);

        engine
            .add_instrument(&InstrumentAny::CryptoPerpetual(restamped))
            .unwrap();

        assert_original_registration_kept(&engine, &instrument);
    }

    #[rstest]
    fn test_readd_changed_instrument_is_rejected_and_keeps_matching_engine(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt.clone());
        let mut engine = engine_with_quoted_instrument(&instrument);
        let mut changed = crypto_perpetual_ethusdt;
        changed.max_quantity = Some(Quantity::from("1.000"));

        let result = engine.add_instrument(&InstrumentAny::CryptoPerpetual(changed));

        assert_eq!(
            result.unwrap_err().to_string(),
            "Instrument ETHUSDT-PERP.BINANCE is already registered with a different definition"
        );
        assert_original_registration_kept(&engine, &instrument);
    }

    #[rstest]
    #[case::unchanged("0.01", "0.01", false)]
    #[case::finer("0.10", "0.01", true)]
    #[case::coarser("0.01", "0.10", true)]
    #[case::precision("0.01", "0.001", true)]
    fn test_replay_instrument_updates_perpetual(
        mut crypto_perpetual_ethusdt: CryptoPerpetual,
        #[case] initial_tick: &str,
        #[case] revised_tick: &str,
        #[case] clears_book: bool,
    ) {
        crypto_perpetual_ethusdt.price_increment = Price::from(initial_tick);
        let original = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt.clone());
        let id = original.id();
        let mut engine = engine_with_quoted_instrument(&original);
        let cache = engine.kernel.cache();
        let exchange = Rc::clone(&engine.venues[&id.venue]);
        let observed = Rc::new(Cell::new(0));
        let received = Rc::clone(&observed);
        let updated_exchange = Rc::clone(&exchange);
        let order_id = ClientOrderId::from("O-REPLAY-UPDATE");
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(engine.trader_id())
            .instrument_id(id)
            .client_order_id(order_id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .price(Price::from("1000.00") + original.price_increment())
            .build();
        let order_cache = Rc::clone(&cache);
        msgbus::subscribe_instruments(
            nautilus_common::msgbus::switchboard::get_instruments_pattern(id.venue),
            TypedHandler::from(move |instrument: &InstrumentAny| {
                let exchange = updated_exchange.borrow();
                let matching = exchange.get_matching_engine(&id).unwrap();
                let increment = instrument.price_increment();
                assert_eq!(matching.instrument.price_increment(), increment);
                assert_eq!(matching.get_core().price_increment, increment);
                drop(exchange);

                if received.get() == 0 {
                    order_cache
                        .borrow_mut()
                        .add_order(order.clone(), None, None, false)
                        .unwrap();
                    send_execution_command(TradingCommand::SubmitOrder(
                        create_submit_order_command(&order),
                    ));
                }

                received.set(received.get() + 1);
            }),
            None,
        );

        let increment = Price::from(revised_tick);
        crypto_perpetual_ethusdt.price_precision = increment.precision;
        crypto_perpetual_ethusdt.price_increment = increment;

        let quote = QuoteTick::new(
            id,
            Price::from("1000.00"),
            Price::from("1001.00"),
            Quantity::from("1.000"),
            Quantity::from("1.000"),
            1.into(),
            1.into(),
        );
        let mut data = vec![
            Data::Instrument(Box::new(original.clone())),
            Data::Quote(quote),
        ];
        data.extend([2, 3].map(|timestamp| {
            let mut revised = crypto_perpetual_ethusdt.clone();
            revised.ts_event = UnixNanos::from(timestamp);
            revised.ts_init = UnixNanos::from(timestamp);
            Data::Instrument(Box::new(InstrumentAny::CryptoPerpetual(revised)))
        }));

        engine.add_data(data, None, true, true).unwrap();
        for _ in 0..2 {
            engine.run(None, None, None, false).unwrap();
            assert_eq!(observed.replace(0), 3);
            assert_eq!(
                cache.borrow().instrument(&id).unwrap().price_increment(),
                increment
            );
            assert_eq!(
                cache.borrow().order(&order_id).unwrap().status(),
                if revised_tick == "0.10" {
                    OrderStatus::Canceled
                } else {
                    OrderStatus::Accepted
                }
            );
            {
                let exchange = exchange.borrow();
                let matching = exchange.get_matching_engine(&id).unwrap();
                assert_eq!(matching.raw_id, 1);
                assert_eq!(matching.instrument.price_precision(), increment.precision);
                assert_eq!(exchange.best_bid_price(id).is_none(), clears_book);
            }

            engine.reset().unwrap();
        }

        assert_eq!(
            cache.borrow().instrument(&id).unwrap().price_increment(),
            original.price_increment()
        );
        let exchange = exchange.borrow();
        let matching = exchange.get_matching_engine(&id).unwrap();
        assert_eq!(
            matching.get_core().price_increment,
            original.price_increment()
        );
    }

    #[rstest]
    fn test_replay_expiration_timer_preserves_latency(
        #[values(2, 5)] revision_ns: u64,
        #[values(false, true)] shared: bool,
        #[values(false, true)] settled: bool,
    ) {
        let mut binary_option = replay_binary_option(5, "0.01");
        let original = InstrumentAny::BinaryOption(binary_option.clone());
        let id = original.id();
        let mut engine = engine_with_quoted_instrument(&original);
        let exchange = Rc::clone(&engine.venues[&id.venue]);
        let mut traded = binary_option.clone();
        traded.id = InstrumentId::from("TRADED.POLYMARKET");
        traded.expiration_ns = UnixNanos::from(30);
        let traded_id = traded.id;
        engine
            .add_instrument(&InstrumentAny::BinaryOption(traded))
            .unwrap();
        exchange
            .borrow_mut()
            .set_latency_model(LatencyModelHandle::new(StaticLatencyModel::new(
                DurationNanos::default(),
                DurationNanos::new(if settled { 10 } else { 5 }),
                DurationNanos::default(),
                DurationNanos::default(),
            )));

        if shared {
            let mut sibling = binary_option.clone();
            sibling.id = InstrumentId::from("SHARED.POLYMARKET");
            engine
                .add_instrument(&InstrumentAny::BinaryOption(sibling))
                .unwrap();
        }

        let order = OrderTestBuilder::new(OrderType::Market)
            .trader_id(engine.trader_id())
            .instrument_id(traded_id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .build();
        let cache = engine.kernel.cache();
        cache
            .borrow_mut()
            .add_order(order.clone(), None, None, false)
            .unwrap();
        send_execution_command(TradingCommand::SubmitOrder(create_submit_order_command(
            &order,
        )));
        engine.drain_command_queues().unwrap();
        binary_option.expiration_ns = UnixNanos::from(10);
        binary_option.ts_init = UnixNanos::from(revision_ns);
        let quote = |price: &str, ts: u64| {
            Data::Quote(QuoteTick::new(
                traded_id,
                Price::from(price),
                Price::from(price),
                Quantity::from("1.000"),
                Quantity::from("1.000"),
                ts.into(),
                ts.into(),
            ))
        };
        let mut data = Vec::new();

        if settled {
            data.push(Data::InstrumentClose(InstrumentClose::new(
                id,
                Price::from("1.00"),
                InstrumentCloseType::ContractExpired,
                0.into(),
                0.into(),
            )));
        }
        data.extend([
            quote("0.50", 1),
            Data::Instrument(Box::new(InstrumentAny::BinaryOption(binary_option))),
            quote("0.70", if settled { 11 } else { 6 }),
        ]);
        engine.add_data(data, None, true, true).unwrap();

        engine.run(None, None, None, false).unwrap();

        let exchange = exchange.borrow();
        let matching = exchange.get_matching_engine(&id).unwrap();
        assert_eq!(matching.is_expiration_processed(), settled);
        assert_eq!(
            matching.market_status,
            if settled {
                MarketStatus::Closed
            } else {
                MarketStatus::Open
            }
        );
        let cache = cache.borrow();
        let order = cache.order(&order.client_order_id()).unwrap();
        let filled = order
            .events()
            .into_iter()
            .find_map(|event| match event {
                OrderEventAny::Filled(fill) => Some(fill),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            filled.last_px,
            Price::from(if shared && !settled { "0.50" } else { "0.70" })
        );
        assert_eq!(
            filled.ts_event,
            UnixNanos::from(if settled {
                11
            } else if shared {
                5
            } else {
                6
            })
        );
    }

    #[rstest]
    #[case::unchanged("0.01", "0.01", 10, 10)]
    #[case::finer("0.10", "0.01", 10, 10)]
    #[case::coarser("0.01", "0.10", 10, 10)]
    #[case::precision("0.01", "0.001", 10, 10)]
    #[case::later("0.01", "0.01", 5, 10)]
    #[case::earlier("0.01", "0.01", 10, 5)]
    #[case::at_expiration("0.01", "0.01", 2, 10)]
    #[case::pending_resolution("0.01", "0.01", 1, 10)]
    #[case::past_due("0.01", "0.01", 10, 1)]
    #[case::due_now("0.01", "0.01", 10, 2)]
    #[case::no_expiration("0.01", "0.01", 1, 0)]
    fn test_replay_instrument_updates_binary_option(
        #[case] initial_tick: &str,
        #[case] revised_tick: &str,
        #[case] initial_expiration: u64,
        #[case] revised_expiration: u64,
        #[values(None, Some(MarketStatusAction::Close), Some(MarketStatusAction::Pause))]
        status: Option<MarketStatusAction>,
    ) {
        let mut binary_option = replay_binary_option(initial_expiration, initial_tick);
        let original = InstrumentAny::BinaryOption(binary_option.clone());
        let id = original.id();
        let mut engine = engine_with_quoted_instrument(&original);
        let cache = engine.kernel.cache();
        let exchange = Rc::clone(&engine.venues[&id.venue]);
        let mut sibling = binary_option.clone();
        sibling.id = InstrumentId::from("SHARED.POLYMARKET");
        let sibling_id = sibling.id;
        engine
            .add_instrument(&InstrumentAny::BinaryOption(sibling))
            .unwrap();
        let observed = Rc::new(Cell::new(0));
        let received = Rc::clone(&observed);
        let updated_exchange = Rc::clone(&exchange);
        let order_id = ClientOrderId::from("O-REPLAY-UPDATE");
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(engine.trader_id())
            .instrument_id(id)
            .client_order_id(order_id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .price(Price::from("0.30") + original.price_increment())
            .build();
        let order_cache = Rc::clone(&cache);
        msgbus::subscribe_instruments(
            nautilus_common::msgbus::switchboard::get_instruments_pattern(id.venue),
            TypedHandler::from(move |instrument: &InstrumentAny| {
                let exchange = updated_exchange.borrow();
                let matching = exchange.get_matching_engine(&id).unwrap();
                let increment = instrument.price_increment();
                assert_eq!(matching.instrument.price_increment(), increment);
                assert_eq!(matching.get_core().price_increment, increment);
                assert_eq!(
                    matching.instrument.expiration_ns(),
                    instrument.expiration_ns()
                );

                if revised_expiration == 1 && received.get() > 0 {
                    assert_eq!(matching.market_status, MarketStatus::Closed);
                }
                drop(exchange);

                if received.get() == 0 {
                    order_cache
                        .borrow_mut()
                        .add_order(order.clone(), None, None, false)
                        .unwrap();
                    send_execution_command(TradingCommand::SubmitOrder(
                        create_submit_order_command(&order),
                    ));
                }
                received.set(received.get() + 1);
            }),
            None,
        );
        let increment = Price::from(revised_tick);
        binary_option.price_precision = increment.precision;
        binary_option.price_increment = increment;
        binary_option.expiration_ns = UnixNanos::from(revised_expiration);
        let quote = QuoteTick::new(
            id,
            Price::from("0.40"),
            Price::from("0.50"),
            Quantity::from("1.000"),
            Quantity::from("1.000"),
            1.into(),
            1.into(),
        );
        let mut data = vec![
            Data::Instrument(Box::new(original.clone())),
            Data::Quote(quote),
        ];

        if let Some(status) = status {
            data.push(Data::InstrumentStatus(InstrumentStatus::new(
                id,
                status,
                1.into(),
                1.into(),
                None,
                None,
                None,
                None,
                None,
            )));
        }
        data.extend([2, 3].map(|timestamp| {
            let mut revised = binary_option.clone();
            revised.ts_event = UnixNanos::from(timestamp);
            revised.ts_init = UnixNanos::from(timestamp);
            Data::Instrument(Box::new(InstrumentAny::BinaryOption(revised)))
        }));
        data.push(Data::IndexPrice(IndexPriceUpdate::new(
            id,
            Price::from("0.40"),
            7.into(),
            7.into(),
        )));
        engine.add_data(data, None, true, true).unwrap();

        for _ in 0..2 {
            let order = OrderTestBuilder::new(OrderType::Market)
                .trader_id(engine.trader_id())
                .instrument_id(id)
                .side(OrderSide::Buy)
                .quantity(Quantity::from("1.000"))
                .build();
            let fill = OrderFilledTestBuilder::new(&order, &original)
                .last_px(Price::from("0.40"))
                .account_id(AccountId::from("POLYMARKET-001"))
                .commission(Money::from("0 USDT"))
                .build();
            let position = Position::new(&original, fill.into());
            cache
                .borrow_mut()
                .add_position(&position, OmsType::Netting)
                .unwrap();
            engine.run(None, None, None, false).unwrap();
            assert_eq!(observed.replace(0), 3);
            assert_eq!(
                cache.borrow().instrument(&id).unwrap().price_increment(),
                increment
            );
            assert_eq!(
                cache.borrow().order(&order_id).unwrap().status(),
                if revised_tick == "0.10"
                    || initial_expiration == 1
                    || (revised_expiration != 0 && revised_expiration <= 7)
                {
                    OrderStatus::Canceled
                } else {
                    OrderStatus::Accepted
                }
            );
            {
                let exchange = exchange.borrow();
                let matching = exchange.get_matching_engine(&id).unwrap();
                assert_eq!(matching.raw_id, 1);
                assert_eq!(matching.instrument.price_precision(), increment.precision);
                assert_eq!(
                    exchange.best_bid_price(id).is_none(),
                    initial_tick != revised_tick
                );
                assert_eq!(
                    matching.market_status,
                    match status {
                        _ if revised_expiration != 0 && revised_expiration <= 7 =>
                            MarketStatus::Closed,
                        Some(MarketStatusAction::Close) => MarketStatus::Closed,
                        Some(MarketStatusAction::Pause) => MarketStatus::Paused,
                        _ => MarketStatus::Open,
                    }
                );
                let sibling = exchange.get_matching_engine(&sibling_id).unwrap();
                assert_eq!(
                    sibling.market_status,
                    if initial_expiration <= 7 {
                        MarketStatus::Closed
                    } else {
                        MarketStatus::Open
                    }
                );
            }
            assert!(cache.borrow().position(&position.id).unwrap().is_open());
            engine.reset().unwrap();
            assert!(engine.kernel.clock.borrow().timer_names().is_empty());
        }
        assert_eq!(
            cache.borrow().instrument(&id).unwrap().price_increment(),
            original.price_increment()
        );
        assert_eq!(
            cache.borrow().instrument(&id).unwrap().expiration_ns(),
            original.expiration_ns()
        );
        let exchange = exchange.borrow();
        let matching = exchange.get_matching_engine(&id).unwrap();
        assert_eq!(
            matching.get_core().price_increment,
            original.price_increment()
        );
        assert_eq!(
            matching.instrument.expiration_ns(),
            original.expiration_ns()
        );
    }

    fn replay_binary_option(expiration_ns: u64, price_increment: &str) -> BinaryOption {
        let mut option = binary_option();
        option.currency = Currency::USDT();
        option.activation_ns = UnixNanos::default();
        option.expiration_ns = UnixNanos::from(expiration_ns);
        option.price_increment = Price::from(price_increment);
        option.price_precision = option.price_increment.precision;
        option.size_precision = 3;
        option
    }

    #[cfg(feature = "streaming")]
    #[rstest]
    fn test_node_forwards_order_priority_reset_policy(
        crypto_perpetual_ethusdt: CryptoPerpetual,
        #[values(
            OrderPriorityResetPolicy::PriceChange,
            OrderPriorityResetPolicy::PriceOrQuantityIncrease,
            OrderPriorityResetPolicy::AnyModify
        )]
        policy: OrderPriorityResetPolicy,
    ) {
        let venue = BacktestVenueConfig::builder()
            .name("BINANCE")
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec!["1_000_000 USDT".to_string()])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()))
            .reject_stop_orders(false)
            .support_gtd_orders(false)
            .bar_adaptive_high_low_ordering(true)
            .use_market_order_acks(true)
            .queue_position(true)
            .price_protection_points(7)
            .order_priority_reset_policy(policy)
            .build()
            .unwrap();
        let config = BacktestRunConfig::builder()
            .venues(vec![venue])
            .data(Vec::new())
            .build()
            .unwrap();
        let config_id = config.id().to_string();
        let mut node = BacktestNode::new(vec![config]).unwrap();
        node.build().unwrap();
        let engine = node.get_engine_mut(&config_id).unwrap();
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt);
        engine.add_instrument(&instrument).unwrap();
        let exchange = engine.venues.get(&Venue::from("BINANCE")).unwrap().borrow();
        let matching_engine = exchange.get_matching_engine(&instrument.id()).unwrap();

        assert_eq!(matching_engine.config.order_priority_reset_policy, policy);
        assert_eq!(
            (
                matching_engine.config.reject_stop_orders,
                matching_engine.config.support_gtd_orders,
                matching_engine.config.bar_adaptive_high_low_ordering,
                matching_engine.config.use_market_order_acks,
                matching_engine.config.queue_position,
                matching_engine.config.price_protection_points
            ),
            (false, false, true, true, true, Some(7)),
        );
    }

    #[cfg(feature = "python")]
    #[rstest]
    fn test_python_add_venue_forwards_order_priority_reset_policy(
        crypto_perpetual_ethusdt: CryptoPerpetual,
        #[values(
            OrderPriorityResetPolicy::PriceChange,
            OrderPriorityResetPolicy::PriceOrQuantityIncrease,
            OrderPriorityResetPolicy::AnyModify
        )]
        policy: OrderPriorityResetPolicy,
    ) {
        Python::initialize();
        Python::attach(|py| {
            let engine = py
                .get_type::<PyBacktestEngine>()
                .call1((BacktestEngineConfig::default(),))
                .unwrap();
            let kwargs = PyDict::new(py);
            let fee_model = py
                .get_type::<MakerTakerFeeModel>()
                .call1((Decimal::ZERO, Decimal::ZERO))
                .unwrap();
            kwargs.set_item("fee_model", fee_model).unwrap();
            kwargs
                .set_item("order_priority_reset_policy", policy)
                .unwrap();

            for key in ["reject_stop_orders", "support_gtd_orders"] {
                kwargs.set_item(key, false).unwrap();
            }

            for key in [
                "bar_adaptive_high_low_ordering",
                "use_market_order_acks",
                "queue_position",
            ] {
                kwargs.set_item(key, true).unwrap();
            }

            kwargs.set_item("price_protection_points", 7).unwrap();
            engine
                .call_method(
                    "add_venue",
                    (
                        Venue::from("BINANCE"),
                        OmsType::Netting,
                        AccountType::Margin,
                        vec![Money::from("1_000_000 USDT")],
                    ),
                    Some(&kwargs),
                )
                .unwrap();
            let mut engine = engine.extract::<PyRefMut<'_, PyBacktestEngine>>().unwrap();
            let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt);
            engine.inner_mut().add_instrument(&instrument).unwrap();
            let exchange = engine
                .inner()
                .venues
                .get(&Venue::from("BINANCE"))
                .unwrap()
                .borrow();
            let matching_engine = exchange.get_matching_engine(&instrument.id()).unwrap();

            assert_eq!(matching_engine.config.order_priority_reset_policy, policy);
            assert_eq!(
                (
                    matching_engine.config.reject_stop_orders,
                    matching_engine.config.support_gtd_orders,
                    matching_engine.config.bar_adaptive_high_low_ordering,
                    matching_engine.config.use_market_order_acks,
                    matching_engine.config.queue_position,
                    matching_engine.config.price_protection_points
                ),
                (false, false, true, true, true, Some(7)),
            );
        });
    }

    #[rstest]
    fn test_add_duplicate_venue_preserves_original_exchange(
        crypto_perpetual_ethusdt: CryptoPerpetual,
    ) {
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("BINANCE");
        let venue_config = SimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("1_000_000 USDT")])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        engine.add_venue(venue_config).unwrap();

        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt);
        let instrument_id = instrument.id();
        engine.add_instrument(&instrument).unwrap();

        let initial_quote = QuoteTick::new(
            instrument_id,
            Price::from("1000.00"),
            Price::from("1001.00"),
            Quantity::from("1.000"),
            Quantity::from("1.000"),
            UnixNanos::from(1),
            UnixNanos::from(1),
        );
        msgbus::send_quote(
            format!("SimulatedExchange.process_new_quote.{venue}").into(),
            &initial_quote,
        );

        let best_bid_before = engine
            .venues
            .get(&venue)
            .unwrap()
            .borrow()
            .best_bid_price(instrument_id);
        let best_ask_before = engine
            .venues
            .get(&venue)
            .unwrap()
            .borrow()
            .best_ask_price(instrument_id);
        let original_exchange = Rc::downgrade(engine.venues.get(&venue).unwrap());
        let venues_before = engine.list_venues();
        let exec_clients_len_before = engine.exec_clients.len();
        let client_ids_before = engine.kernel.exec_engine.borrow().client_ids();
        let duplicate_config = SimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("1_000_000 USDT")])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        assert!(engine.add_venue(duplicate_config).is_err());

        let original_exchange = original_exchange
            .upgrade()
            .expect("the original exchange must remain alive");
        assert!(Rc::ptr_eq(
            &original_exchange,
            engine.venues.get(&venue).unwrap()
        ));
        assert_eq!(engine.list_venues(), venues_before);
        assert_eq!(engine.exec_clients.len(), exec_clients_len_before);
        assert_eq!(
            engine.kernel.exec_engine.borrow().client_ids(),
            client_ids_before
        );

        let distinct_quote = QuoteTick::new(
            instrument_id,
            Price::from("2000.00"),
            Price::from("2001.00"),
            Quantity::from("2.000"),
            Quantity::from("2.000"),
            UnixNanos::from(2),
            UnixNanos::from(2),
        );
        msgbus::send_quote(
            format!("SimulatedExchange.process_new_quote.{venue}").into(),
            &distinct_quote,
        );

        let original_exchange = original_exchange.borrow();
        let best_bid_after = original_exchange.best_bid_price(instrument_id);
        let best_ask_after = original_exchange.best_ask_price(instrument_id);
        assert_ne!(best_bid_after, best_bid_before);
        assert_ne!(best_ask_after, best_ask_before);
        assert_eq!(best_bid_after, Some(Price::from("2000.00")));
        assert_eq!(best_ask_after, Some(Price::from("2001.00")));
    }

    #[rstest]
    #[case::duplicate_client(false)]
    #[case::occupied_route(true)]
    fn test_add_venue_execution_registration_failure_publishes_nothing(
        #[case] occupied_route: bool,
    ) {
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = Venue::from("SIM");
        let client_id = ClientId::from(if occupied_route { "OTHER" } else { "SIM" });
        engine
            .kernel
            .exec_engine
            .borrow_mut()
            .register_client(Box::new(StubExecutionClient::new(
                client_id,
                AccountId::from("SIM-001"),
                venue,
                OmsType::Netting,
                None,
            )))
            .unwrap();
        engine
            .kernel
            .exec_engine
            .borrow_mut()
            .register_venue_routing(client_id, venue)
            .unwrap();
        let client_ids_before = engine.kernel.exec_engine.borrow().client_ids();

        let endpoint = format!("SimulatedExchange.process_new_quote.{venue}");
        let received_quotes = Rc::new(RefCell::new(Vec::new()));
        let received_quotes_handler = Rc::clone(&received_quotes);
        let sentinel = TypedHandler::from_with_id("venue-setup-sentinel", move |quote| {
            received_quotes_handler.borrow_mut().push(*quote);
        });
        msgbus::register_quote_endpoint(endpoint.as_str().into(), sentinel);

        let venue_config = SimulatedVenueConfig::builder()
            .venue(venue)
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("1_000_000 USD")])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        assert!(engine.add_venue(venue_config).is_err());

        assert!(!engine.venues.contains_key(&venue));
        assert!(engine.exec_clients.is_empty());
        assert_eq!(
            engine.kernel.exec_engine.borrow().client_ids(),
            client_ids_before
        );

        let quote = QuoteTick::new(
            InstrumentId::from("TEST.SIM"),
            Price::from("100.00"),
            Price::from("101.00"),
            Quantity::from("1"),
            Quantity::from("1"),
            UnixNanos::from(1),
            UnixNanos::from(1),
        );
        msgbus::send_quote(endpoint.as_str().into(), &quote);
        assert_eq!(received_quotes.borrow().as_slice(), &[quote]);
    }

    #[rstest]
    fn test_add_strategy_registers_configured_hedging_oms_type() {
        let mut engine = create_engine();
        let instrument = crypto_perpetual_ethusdt();
        let strategy_id = StrategyId::from("FUNDING_ARBITRAGE-001");

        engine
            .add_instrument(&InstrumentAny::CryptoPerpetual(instrument.clone()))
            .unwrap();
        engine
            .add_strategy(TestStrategy::new(StrategyConfig {
                strategy_id: Some(strategy_id),
                oms_type: Some(OmsType::Hedging),
                ..Default::default()
            }))
            .unwrap();

        let order = OrderTestBuilder::new(OrderType::Market)
            .trader_id(engine.trader_id())
            .strategy_id(strategy_id)
            .instrument_id(instrument.id())
            .quantity(Quantity::from("1.000"))
            .build();
        let position_id = PositionId::new("CUSTOM-POSITION-001");

        engine
            .kernel
            .exec_engine
            .borrow()
            .cache()
            .borrow_mut()
            .add_order(
                order.clone(),
                Some(position_id),
                Some(ClientId::from("BINANCE")),
                true,
            )
            .unwrap();

        let submit_order = SubmitOrder::new(
            order.trader_id(),
            Some(ClientId::from("BINANCE")),
            strategy_id,
            instrument.id(),
            order.client_order_id(),
            order.init_event().clone(),
            order.exec_algorithm_id(),
            Some(position_id),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );

        engine
            .kernel
            .exec_engine
            .borrow()
            .execute(TradingCommand::SubmitOrder(submit_order));

        let exec_engine = engine.kernel.exec_engine.borrow();
        let cache = exec_engine.cache().borrow();
        let cached_order = cache
            .order(&order.client_order_id())
            .expect("Order should be cached");

        assert_eq!(cached_order.status(), OrderStatus::Initialized);
    }

    fn create_engine_with_replay_store(fail_restore: bool) -> BacktestEngine {
        create_engine_with_store(fail_restore, true)
    }

    fn create_engine_with_store(fail_restore: bool, replay: bool) -> BacktestEngine {
        let config = BacktestEngineConfig {
            load_state: true,
            run_analysis: false,
            ..Default::default()
        };
        let mut engine = BacktestEngine::new(config.clone()).unwrap();
        let event_store_factory = move |_instance_id: UUID4, _clock: Rc<RefCell<dyn Clock>>| {
            Ok::<_, anyhow::Error>(Box::new(BacktestReplayKernelEventStore {
                fail_restore,
                replay,
            }) as Box<dyn KernelEventStore>)
        };

        engine.kernel = NautilusKernel::new_with(
            "BacktestEngine".to_string(),
            config,
            None,
            Some(Box::new(event_store_factory)),
        )
        .unwrap();
        engine.instance_id = engine.kernel.instance_id;
        engine
    }

    fn create_stop_market_order(instrument: &CryptoPerpetual) -> OrderAny {
        OrderTestBuilder::new(OrderType::StopMarket)
            .instrument_id(instrument.id())
            .side(OrderSide::Buy)
            .trigger_price(Price::from("5100.00"))
            .quantity(Quantity::from(1))
            .emulation_trigger(TriggerType::BidAsk)
            .build()
    }

    fn create_submit_order_command(order: &OrderAny) -> SubmitOrder {
        SubmitOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.init_event().clone(),
            order.exec_algorithm_id(),
            None,
            None,
            UUID4::new(),
            0.into(),
            None, // correlation_id
            None, // causation_id
        )
    }

    fn register_data_command_handler(id: &str) -> TypedIntoMessageSavingHandler<DataCommand> {
        let (handler, saving_handler) =
            get_typed_into_message_saving_handler::<DataCommand>(Some(Ustr::from(id)));
        msgbus::register_data_command_endpoint(
            MessagingSwitchboard::data_engine_queue_execute(),
            handler,
        );
        saving_handler
    }

    #[rstest]
    fn test_startup_settles_callbacks_and_defers_their_trading_commands() {
        let mut engine = create_engine();
        let clocks = engine.collect_all_clocks();
        engine
            .initialize_run(UnixNanos::from(1), None, &clocks)
            .unwrap();
        let trace = Rc::new(RefCell::new(Vec::new()));
        register_turn_actor_and_command(&trace);
        queue_turn_callback(&trace, || {
            send_turn_command();
            "startup callback".to_string()
        });

        engine.start_trader().unwrap();
        assert_eq!(trace.borrow().as_slice(), ["startup callback"]);
        assert!(!trading_cmd_queue_is_empty());

        engine.drain_command_queues().unwrap();
        assert_eq!(trace.borrow().as_slice(), ["startup callback", "command"]);
        engine.end().unwrap();
    }

    #[rstest]
    fn test_event_store_backtest_seals_status_and_replays_without_strategy(
        #[values(false, true)] streaming: bool,
    ) {
        use nautilus_event_store::{RunStatus, validate_event_store_replay_source};
        use nautilus_system::event_store::EventStoreConfig;

        let dir = tempfile::tempdir().unwrap();
        let instance = UUID4::new();
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let loss = InstrumentStatus::new(
            id,
            MarketStatusAction::None,
            20.into(),
            25.into(),
            Some("STATUS_UNAVAILABLE".into()),
            None,
            None,
            None,
            None,
        );
        let mut config = BacktestEngineConfig {
            instance_id: Some(instance),
            event_store: Some(EventStoreConfig {
                base_dir: dir.path().into(),
                ..Default::default()
            }),
            run_analysis: false,
            ..Default::default()
        };
        let mut engine = BacktestEngine::new(config.clone()).unwrap();
        engine
            .add_data(vec![Data::InstrumentStatus(loss)], None, false, true)
            .unwrap();
        engine.run(None, None, None, streaming).unwrap();
        let run = engine.event_store_run_id().unwrap().to_string();

        if streaming {
            assert_eq!(
                engine.kernel().event_store().unwrap().run_id(),
                Some(run.as_str())
            );
            engine.end().unwrap();
        }
        let manifest =
            validate_event_store_replay_source(dir.path(), &instance.to_string(), &run).unwrap();
        assert_eq!(manifest.status, RunStatus::Ended);
        assert!(
            manifest
                .feature_flags
                .iter()
                .any(|flag| flag == "event_store.backtest")
        );
        engine.reset().unwrap();
        assert!(engine.event_store_run_id().is_none());
        engine.run(None, None, None, false).unwrap();
        assert_ne!(engine.event_store_run_id(), Some(run.as_str()));
        engine.dispose();
        drop(engine);

        config.load_state = true;
        config.event_store.as_mut().unwrap().replay_from_run_id = Some(run);
        let mut replay = BacktestEngine::new(config).unwrap();
        replay.run(None, None, None, false).unwrap();
        assert!(replay.kernel().is_event_store_replay());
        assert!(!replay.kernel().trader.borrow().is_running());
        assert!(replay.kernel().cache.borrow().has_trading_status_gap(&id));
        assert_eq!(
            replay.kernel().cache.borrow().instrument_status_count(&id),
            1
        );
        assert!(replay.run(None, None, None, true).is_err());
        replay.dispose();
    }

    #[rstest]
    fn test_run_impl_event_store_replay_skips_trader_start() {
        let mut engine = create_engine_with_replay_store(false);

        engine
            .run_impl(
                Some(UnixNanos::from(0)),
                Some(UnixNanos::from(1)),
                None,
                true,
            )
            .unwrap();

        assert!(engine.kernel.is_event_store_replay_configured());
        assert!(engine.kernel.is_event_store_replay());
        assert!(!engine.kernel.trader.borrow().is_running());
    }

    #[rstest]
    #[case::engine(false, false)]
    #[case::kernel(true, false)]
    #[case::diagnostics(false, true)]
    fn test_managed_native_stop_failure_is_scoped_to_finalization(
        #[case] kernel: bool,
        #[case] fail_diagnostics: bool,
    ) {
        #[derive(Debug)]
        struct FailingStopStrategy {
            core: StrategyCore,
        }

        impl DataActor for FailingStopStrategy {
            fn on_stop(&mut self) -> anyhow::Result<()> {
                anyhow::bail!("Native stop hook failed")
            }
        }

        nautilus_strategy!(FailingStopStrategy);

        let mut engine = if fail_diagnostics {
            register_actor(TurnActor);
            create_engine_with_modules(vec![SimulationModuleHandle::new(TestSimulationModule {
                fail_diagnostics: Cell::new(true),
                ..Default::default()
            })])
        } else {
            create_engine()
        };

        let strategy_id = StrategyId::from("FAIL-STOP-001");
        let exit_time = UnixNanos::new(1_000_000);

        let config = StrategyConfig {
            strategy_id: Some(strategy_id),
            manage_stop: true,
            market_exit_interval_ms: 1,
            ..Default::default()
        };

        engine
            .add_strategy(FailingStopStrategy {
                core: StrategyCore::new(config),
            })
            .unwrap();

        if fail_diagnostics {
            engine
                .add_strategy(FailingStopStrategy {
                    core: StrategyCore::new(StrategyConfig {
                        strategy_id: Some(StrategyId::from("IMMEDIATE-002")),
                        ..Default::default()
                    }),
                })
                .unwrap();
        }

        engine
            .run(Some(0.into()), Some(exit_time), None, true)
            .unwrap();

        let error = if kernel {
            let shutdown = engine.kernel.begin_trader_shutdown();
            let mut now = engine.kernel.clock.borrow().timestamp_ns();
            engine.settle_strategy_exits(&mut now).unwrap();
            engine
                .kernel
                .finish_trader_shutdown(shutdown, true)
                .unwrap_err()
        } else if fail_diagnostics {
            engine.end().unwrap_err()
        } else {
            engine
                .kernel
                .trader
                .borrow_mut()
                .stop_strategy(&strategy_id)
                .unwrap();
            let error = engine.end().unwrap_err();
            assert!(engine.run_finished().is_some());
            assert_eq!(engine.backtest_end(), Some(exit_time));
            error
        };

        let stop_error = "FAIL-STOP-001 Failed to stop after market exit: Native stop hook failed";

        if fail_diagnostics {
            assert_eq!(
                error.to_string(),
                format!(
                    "Simulation module 0 log_diagnostics failed: Diagnostics failed\n\
                     Failed to stop trader components: strategy IMMEDIATE-002: Native stop hook failed\n{stop_error}"
                )
            );
        } else {
            assert_eq!(error.to_string(), stop_error);
        }

        assert_eq!(
            component_state(&strategy_id.inner()).unwrap(),
            ComponentState::Stopping,
        );
        assert!(engine.kernel.trader.borrow().is_stopped());

        engine.end().unwrap();
    }

    #[rstest]
    fn test_terminal_cleanup_stops_managed_strategy_and_actor(
        #[values(false, true)] deferred: bool,
        #[values(false, true)] reset: bool,
        #[values(false, true)] remove: bool,
    ) {
        let (mut engine, strategy_id) = create_engine_with_strategy(true);
        let actor_id = ActorId::from("EXIT-ACTOR");
        let (_, control) = TestCacheDatabaseControl::create();
        engine
            .add_actor(StateActor::new(actor_id, control.clone(), IndexMap::new()))
            .unwrap();
        engine
            .run(Some(0.into()), Some(1.into()), None, true)
            .unwrap();

        if deferred {
            engine.kernel.stop_trader();
        }

        if remove {
            engine
                .kernel
                .trader
                .borrow_mut()
                .remove_strategy(&strategy_id)
                .unwrap();
        }

        if deferred && remove {
            assert_eq!(
                component_state(&actor_id.inner()).unwrap(),
                ComponentState::Stopped
            );
        }

        if reset {
            engine.reset().unwrap();
            assert_eq!(
                component_state(&actor_id.inner()).unwrap(),
                ComponentState::Ready
            );
        } else {
            engine.dispose();
            assert!(engine.kernel.trader.borrow().is_disposed());
            assert_eq!(engine.kernel.trader.borrow().component_count(), 0);
        }

        assert_eq!(control.events(), ["actor.on_start", "actor.on_stop"]);
    }

    #[rstest]
    fn test_abort_stops_managed_strategy_and_actor_before_reset() {
        let (mut engine, strategy_id) = create_engine_with_strategy(true);
        let actor_id = ActorId::from("EXIT-ACTOR");
        let (_, control) = TestCacheDatabaseControl::create();
        engine
            .add_actor(StateActor::new(actor_id, control, IndexMap::new()))
            .unwrap();
        engine
            .run(Some(0.into()), Some(1.into()), None, true)
            .unwrap();

        engine.abort_run();

        for id in [strategy_id.inner(), actor_id.inner()] {
            assert_eq!(component_state(&id).unwrap(), ComponentState::Stopped);
        }

        engine.reset().unwrap();
        engine
            .run(Some(0.into()), Some(1.into()), None, false)
            .unwrap();
    }

    #[rstest]
    fn test_reset_after_managed_stop_timer_panic() {
        let (mut engine, strategy_id) = create_engine_with_strategy(true);
        engine
            .run(Some(0.into()), Some(1.into()), None, true)
            .unwrap();
        let clock = engine.kernel.trader.borrow().get_component_clocks()[0].clone();
        let timer = TimeEventCallback::RustLocal(Rc::new(|_| panic!("exit timer panic")));
        clock
            .borrow_mut()
            .set_time_alert_ns("panic", 2.into(), Some(timer), None)
            .unwrap();

        let panic =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| engine.end())).unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"exit timer panic"));
        engine.reset().unwrap();

        assert_eq!(
            component_state(&strategy_id.inner()).unwrap(),
            ComponentState::Ready
        );
        engine
            .run(Some(0.into()), Some(1.into()), None, false)
            .unwrap();
    }

    #[rstest]
    fn test_managed_stop_skips_later_callback_at_same_timestamp() {
        let mut engine = create_engine();
        engine
            .add_strategy(TestStrategy::new(StrategyConfig {
                strategy_id: Some(StrategyId::from("MANAGED-STOP-001")),
                manage_stop: true,
                market_exit_interval_ms: 100,
                ..Default::default()
            }))
            .unwrap();

        engine
            .run(Some(0.into()), Some(1.into()), None, true)
            .unwrap();
        let clock = engine.kernel.trader.borrow().get_component_clocks()[0].clone();
        let end = clock.borrow().timestamp_ns() + DurationNanos::new(100_000_000);
        let fired = Rc::new(Cell::new(false));
        let flag = fired.clone();
        let callback = TimeEventCallback::RustLocal(Rc::new(move |_| flag.set(true)));
        clock
            .borrow_mut()
            .set_time_alert_ns("zzz", end, Some(callback), None)
            .unwrap();

        engine.end().unwrap();

        assert_eq!(engine.backtest_end(), Some(end));
        assert!(!fired.get());
    }

    #[rstest]
    fn test_end_completes_managed_stop_before_reset() {
        let (mut engine, strategy_id) = create_engine_with_strategy(true);

        let result = engine.run(
            Some(UnixNanos::from(0)),
            Some(UnixNanos::from(1)),
            None,
            false,
        );

        assert!(result.is_ok());
        assert_eq!(
            component_state(&strategy_id.inner()).unwrap(),
            ComponentState::Stopped
        );
        assert!(engine.running_strategy_ids().is_empty());

        engine.reset().unwrap();

        assert_eq!(
            component_state(&strategy_id.inner()).unwrap(),
            ComponentState::Ready,
        );
        engine
            .run(Some(0.into()), Some(1.into()), None, false)
            .unwrap();
    }

    #[rstest]
    #[case::end(false)]
    #[case::abort(true)]
    fn test_callback_failure_during_trader_stop_ends_pending_exit(#[case] abort: bool) {
        let (mut engine, strategy_id) = create_engine_with_strategy(true);
        engine
            .run(
                Some(UnixNanos::from(0)),
                Some(UnixNanos::from(1)),
                None,
                true,
            )
            .unwrap();
        let initialized = Rc::new(Cell::new(0));
        let count = initialized.clone();
        msgbus::subscribe_order_events(
            get_event_order_topic(strategy_id).into(),
            TypedHandler::from(move |event: &OrderEventAny| {
                if matches!(event, OrderEventAny::Initialized(_)) {
                    count.set(count.get() + 1);
                    latch_publication_failure();
                }
            }),
            None,
        );

        if abort {
            engine.abort_run();
        } else {
            let error = engine.end().unwrap_err();
            assert_eq!(
                error.downcast_ref::<CallbackDispatchError>(),
                Some(&CallbackDispatchError::PublicationUnwound)
            );
        }

        assert_eq!(initialized.get(), 1);
        assert!(engine.kernel.trader.borrow().is_stopped());
        assert_eq!(
            component_state(&strategy_id.inner()).unwrap(),
            ComponentState::Stopped
        );
        assert_eq!(actor::callback_failure(), None);

        {
            let cache = engine.kernel.cache.borrow();
            let positions = cache.positions_open_refs(None, None, Some(&strategy_id), None, None);
            assert_eq!(positions.len(), 1);
            assert_eq!(positions[0].quantity, Quantity::from("1.000"));
        }

        engine.reset().unwrap();
        engine.dispose();
    }

    #[rstest]
    #[case::end(false)]
    #[case::streaming_resume(true)]
    fn test_latched_latency_failure_aborts_on_end_or_streaming_resume(#[case] resume: bool) {
        let mut engine = create_engine();
        let ts_now = UnixNanos::new(1);
        engine
            .run(Some(ts_now), Some(UnixNanos::new(2)), None, true)
            .unwrap();
        assert_eq!(engine.kernel.clock.borrow().timestamp_ns(), ts_now);
        assert!(engine.kernel.trader.borrow().is_running());
        let client_id = engine.exec_clients[0].client_id();
        let connected_before = engine
            .kernel
            .exec_engine
            .borrow()
            .get_client(&client_id)
            .unwrap()
            .is_connected();
        assert!(connected_before);

        let venue = Venue::from("BINANCE");
        engine.venues[&venue]
            .borrow_mut()
            .set_latency_model(LatencyModelHandle::new(StaticLatencyModel::new(
                DurationNanos::ZERO,
                DurationNanos::ZERO,
                DurationNanos::ZERO,
                DurationNanos::MAX,
            )));
        engine
            .kernel
            .exec_engine
            .borrow()
            .execute(TradingCommand::CancelAllOrders(CancelAllOrders::new(
                TraderId::from("TRADER-001"),
                None,
                StrategyId::from("LATENCY-001"),
                InstrumentId::from("ETHUSDT-PERP.BINANCE"),
                None,
                UUID4::new(),
                ts_now,
                None,
                None,
                None,
            )));

        let error = if resume {
            engine.run(None, None, None, true).unwrap_err()
        } else {
            engine.end().unwrap_err()
        };

        assert!(
            error
                .to_string()
                .contains("Latency arrival timestamp exceeds u64 nanoseconds")
        );
        assert!(!engine.kernel.trader.borrow().is_running());
        let connected_after = engine
            .kernel
            .exec_engine
            .borrow()
            .get_client(&client_id)
            .unwrap()
            .is_connected();
        assert!(!connected_after);
        assert_eq!(engine.backtest_end(), Some(ts_now));
        engine.reset().unwrap();
        assert!(
            engine.venues[&venue]
                .borrow()
                .check_callback_error()
                .is_ok()
        );
    }

    #[rstest]
    fn test_end_reports_no_cleanly_stopped_strategies() {
        let mut empty_engine = create_engine();
        let empty_result = empty_engine.run(
            Some(UnixNanos::from(0)),
            Some(UnixNanos::from(1)),
            None,
            false,
        );
        assert!(empty_result.is_ok());
        assert!(empty_engine.running_strategy_ids().is_empty());

        let (mut engine, strategy_id) = create_engine_with_strategy(false);
        let result = engine.run(
            Some(UnixNanos::from(0)),
            Some(UnixNanos::from(1)),
            None,
            false,
        );

        assert!(result.is_ok());
        assert_ne!(
            component_state(&strategy_id.inner()).unwrap(),
            ComponentState::Running
        );
        assert!(engine.running_strategy_ids().is_empty());
    }

    #[rstest]
    fn test_event_store_failure_never_admits_streaming_chunks(
        #[values(false, true)] fail_restore: bool,
    ) {
        let mut engine = create_engine_with_store(fail_restore, false);
        let expected = if fail_restore {
            "replay restore failed"
        } else {
            "live store open failed"
        };

        for _ in 0..2 {
            let err = engine
                .run_impl(Some(0.into()), Some(1.into()), None, true)
                .unwrap_err();
            assert!(format!("{err:#}").contains(expected), "{err:#}");
            assert!(engine.run_id.is_none());
            assert!(!engine.kernel.trader.borrow().is_running());
        }
    }

    #[rstest]
    fn test_run_impl_event_store_replay_config_failure_errors() {
        let mut engine = create_engine_with_replay_store(true);

        let error = engine
            .run_impl(
                Some(UnixNanos::from(0)),
                Some(UnixNanos::from(1)),
                None,
                true,
            )
            .unwrap_err();

        assert_eq!(error.to_string(), "event-store replay did not start");
        assert!(engine.kernel.is_event_store_replay_configured());
        assert!(!engine.kernel.is_event_store_replay());
        assert!(!engine.kernel.trader.borrow().is_running());
    }

    #[rstest]
    fn test_backtest_state_persistence_loads_before_start_and_saves_after_settle() {
        let actor_id = ActorId::from("BACKTEST-STATE-ACTOR");
        let strategy_id = StrategyId::from("BACKTEST-STATE-STRATEGY-001");
        let actor_load = IndexMap::from([("actor-load".to_string(), b"actor-loaded".to_vec())]);
        let strategy_load =
            IndexMap::from([("strategy-load".to_string(), b"strategy-loaded".to_vec())]);
        let actor_save = IndexMap::from([("actor-save".to_string(), b"actor-saved".to_vec())]);
        let strategy_save =
            IndexMap::from([("strategy-save".to_string(), b"strategy-saved".to_vec())]);
        let (database, control) = TestCacheDatabaseControl::create();
        control.set_actor_state(actor_id, &actor_load);
        control.set_strategy_state(strategy_id, &strategy_load);
        let config = BacktestEngineConfig {
            load_state: true,
            save_state: true,
            run_analysis: false,
            ..Default::default()
        };
        let mut engine = BacktestEngine::new(config).unwrap();
        engine
            .kernel
            .cache
            .borrow_mut()
            .set_database(Box::new(database));
        engine
            .add_actor(StateActor::new(
                actor_id,
                control.clone(),
                actor_save.clone(),
            ))
            .unwrap();
        engine
            .add_strategy(StateStrategy::new(
                strategy_id,
                control.clone(),
                strategy_save.clone(),
            ))
            .unwrap();

        engine
            .run(
                Some(UnixNanos::from(0)),
                Some(UnixNanos::from(1)),
                None,
                false,
            )
            .unwrap();
        engine.dispose();

        assert_eq!(
            control.events(),
            vec![
                "actor.load:BACKTEST-STATE-ACTOR",
                "actor.on_load",
                "strategy.load:BACKTEST-STATE-STRATEGY-001",
                "strategy.on_load",
                "actor.on_start",
                "strategy.on_start",
                "strategy.on_stop",
                "actor.on_stop",
                "actor.on_save",
                "actor.update:BACKTEST-STATE-ACTOR",
                "strategy.on_save",
                "strategy.update:BACKTEST-STATE-STRATEGY-001",
                "database.close",
            ]
        );
        assert_eq!(control.actor_state(&actor_id), Some(actor_save));
        assert_eq!(control.strategy_state(&strategy_id), Some(strategy_save));
        assert_eq!(engine.backtest_end, Some(UnixNanos::from(0)));
    }

    #[rstest]
    fn test_backtest_state_persistence_reports_callback_errors_after_shutdown() {
        let actor_id = ActorId::from("BACKTEST-FAIL-SAVE-ACTOR");
        let strategy_id = StrategyId::from("BACKTEST-FAIL-SAVE-STRATEGY-001");
        let (database, control) = TestCacheDatabaseControl::create();
        let config = BacktestEngineConfig {
            save_state: true,
            run_analysis: false,
            ..Default::default()
        };
        let mut engine = BacktestEngine::new(config).unwrap();
        engine
            .kernel
            .cache
            .borrow_mut()
            .set_database(Box::new(database));
        engine
            .add_actor(StateActor::new(actor_id, control.clone(), IndexMap::new()).with_fail_save())
            .unwrap();
        engine
            .add_strategy(
                StateStrategy::new(strategy_id, control.clone(), IndexMap::new()).with_fail_save(),
            )
            .unwrap();

        let error = engine
            .run(
                Some(UnixNanos::from(0)),
                Some(UnixNanos::from(1)),
                None,
                false,
            )
            .unwrap_err();
        engine.dispose();

        assert_eq!(
            error.to_string(),
            "Failed to save component state: actor BACKTEST-FAIL-SAVE-ACTOR callback: test actor \
             on_save failure; strategy BACKTEST-FAIL-SAVE-STRATEGY-001 callback: test strategy \
             on_save failure"
        );
        assert_eq!(
            control.events(),
            vec![
                "actor.on_start",
                "strategy.on_start",
                "strategy.on_stop",
                "actor.on_stop",
                "actor.on_save",
                "strategy.on_save",
                "database.close",
            ]
        );
        assert!(!engine.kernel.trader.borrow().is_running());
        assert_eq!(engine.backtest_end, Some(UnixNanos::from(0)));
    }

    #[rstest]
    #[case(None)]
    #[case(Some(true))]
    #[case(Some(false))]
    fn test_new_forces_drop_instruments_on_reset_false(
        crypto_perpetual_ethusdt: CryptoPerpetual,
        #[case] user_value: Option<bool>,
    ) {
        use nautilus_common::cache::CacheConfig;

        let config = match user_value {
            None => BacktestEngineConfig::builder().build(),
            Some(value) => BacktestEngineConfig::builder()
                .cache(
                    CacheConfig::builder()
                        .drop_instruments_on_reset(value)
                        .build()
                        .unwrap(),
                )
                .build(),
        };
        let mut engine = BacktestEngine::new(config).unwrap();

        let venue_config = SimulatedVenueConfig::builder()
            .venue(Venue::from("BINANCE"))
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("1_000_000 USDT")])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        engine.add_venue(venue_config).unwrap();

        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt);
        let instrument_id = instrument.id();
        engine.add_instrument(&instrument).unwrap();

        engine.kernel.trader.borrow_mut().initialize().unwrap();
        engine.reset().unwrap();

        assert!(
            engine
                .kernel()
                .cache
                .borrow()
                .instrument(&instrument_id)
                .is_some(),
            "instrument must survive engine.reset(); user-supplied \
             drop_instruments_on_reset={user_value:?} must not leak through",
        );
    }

    #[rstest]
    fn test_reset_resets_order_emulator_state(crypto_perpetual_ethusdt: CryptoPerpetual) {
        let mut engine = create_engine();
        let data_commands =
            register_data_command_handler("DataEngine.queue_execute.backtest_reset");
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt.clone());
        let instrument_id = instrument.id();
        engine.add_instrument(&instrument).unwrap();
        let order = create_stop_market_order(&crypto_perpetual_ethusdt);
        let command = create_submit_order_command(&order);
        engine
            .kernel
            .cache
            .borrow_mut()
            .add_order(order, None, None, false)
            .unwrap();
        let order_emulator = engine.kernel.order_emulator.emulator();
        let mut order_emulator = order_emulator.borrow_mut();
        order_emulator.cache_submit_order_command(command.clone());
        order_emulator.handle_submit_order(&command);
        drop(order_emulator);
        data_commands.clear();

        engine.kernel.trader.borrow_mut().initialize().unwrap();
        engine.reset().unwrap();

        let commands = data_commands.get_messages();
        let emulator = engine.kernel.order_emulator.get_emulator();
        assert!(emulator.subscribed_quotes().is_empty());
        assert!(emulator.subscribed_trades().is_empty());
        assert!(emulator.get_matching_core(&instrument_id).is_none());
        assert!(commands.iter().any(|command| matches!(
            command,
            DataCommand::Unsubscribe(UnsubscribeCommand::Quotes(command))
                if command.instrument_ids == [instrument_id]
        )));
    }

    #[rstest]
    #[case::oneshot(false, false)]
    #[case::streaming(true, false)]
    #[case::after_catalog_timeout(true, true)]
    fn test_reset_returns_component_failure_after_cleanup(
        crypto_perpetual_ethusdt: CryptoPerpetual,
        #[case] streaming: bool,
        #[case] catalog_timeout: bool,
    ) {
        let mut engine = create_engine();
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt);
        let instrument_id = instrument.id();
        engine.add_instrument(&instrument).unwrap();
        let actor_id = ActorId::from("ResetFailureActor");

        let actor = ResetFailureActor {
            core: DataActorCore::new(DataActorConfig {
                actor_id: Some(actor_id),
                ..Default::default()
            }),
        };

        engine.add_actor(actor).unwrap();

        let quote = QuoteTick::new(
            instrument_id,
            Price::from("1003.00"),
            Price::from("1004.00"),
            Quantity::from("3.000"),
            Quantity::from("4.000"),
            UnixNanos::from(1_000_000_000),
            UnixNanos::from(1_000_000_001),
        );
        engine
            .add_data(vec![Data::Quote(quote)], None, true, true)
            .unwrap();
        engine
            .run(None, None, Some("reset-test".to_string()), streaming)
            .unwrap();
        assert_eq!(engine.iteration, 1);
        assert!(engine.data_iterator.is_done());
        assert_eq!(engine.run_config_id.as_deref(), Some("reset-test"));

        let timeout = anyhow::anyhow!("catalog timeout");
        if catalog_timeout {
            engine.abort_catalog_read(&timeout);
        }

        let result = engine.reset();

        assert_eq!(engine.run_config_id, None);
        assert_eq!(engine.run_id, None);
        assert_eq!(engine.run_started, None);
        assert_eq!(engine.run_finished, None);
        assert_eq!(engine.backtest_start, None);
        assert_eq!(engine.backtest_end, None);
        assert_eq!(engine.iteration, 0);
        assert_eq!(engine.last_ns, UnixNanos::default());
        assert_eq!(engine.end_ns, UnixNanos::default());
        assert_eq!(engine.data_iterator.next(), Some(Data::Quote(quote)));
        assert_eq!(
            component_state(&actor_id.inner()).unwrap(),
            ComponentState::Resetting
        );
        assert_eq!(
            engine.kernel.trader.borrow().state(),
            ComponentState::Resetting
        );
        assert_eq!(result.unwrap_err().to_string(), "synthetic reset failure");

        if catalog_timeout {
            let time = engine.kernel.clock.borrow().timestamp_ns();
            let error = engine
                .run(Some(quote.ts_init), Some(quote.ts_init), None, true)
                .unwrap_err();
            assert_eq!(error.to_string(), timeout.to_string());
            assert_eq!(engine.kernel.clock.borrow().timestamp_ns(), time);
        }
    }

    #[cfg(feature = "streaming")]
    #[rstest]
    #[case::sealed(false)]
    #[case::seal_failure(true)]
    fn test_catalog_timeout_reset_seals_streaming_output(
        crypto_perpetual_ethusdt: CryptoPerpetual,
        #[case] fail_seal: bool,
    ) {
        use nautilus_system::config::{RotationConfig, StreamingConfig};

        let directory = tempfile::tempdir().unwrap();
        let instance_id = UUID4::new();

        let config = BacktestEngineConfig {
            instance_id: Some(instance_id),
            streaming: Some(StreamingConfig::new(
                directory.path().to_string_lossy().into_owned(),
                None,
                1_000,
                false,
                RotationConfig::NoRotation,
            )),
            bypass_logging: true,
            run_analysis: false,
            ..Default::default()
        };

        let mut engine = BacktestEngine::new(config).unwrap();
        let instrument_id = crypto_perpetual_ethusdt.id();
        let timestamp = UnixNanos::from(1_000_000_000);

        let quote = QuoteTick::new(
            instrument_id,
            Price::from("999.00"),
            Price::from("1000.00"),
            Quantity::from("1.000"),
            Quantity::from("2.000"),
            timestamp,
            timestamp,
        );

        let topic = get_quotes_topic(instrument_id);
        let quotes = directory
            .path()
            .join("backtest")
            .join(instance_id.to_string())
            .join("quotes");

        engine
            .run(Some(timestamp), Some(timestamp), None, true)
            .unwrap();
        msgbus::publish_quote(topic, &quote);
        engine.abort_catalog_read(&CatalogReadTimeout.into());

        let read_files = || {
            std::fs::read_dir(&quotes)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect::<Vec<_>>()
        };

        if fail_seal {
            let [partial] = read_files().try_into().unwrap();
            let destination = partial.with_extension("");
            std::fs::create_dir(&destination).unwrap();
            let reset_error = engine.reset().unwrap_err().to_string();
            assert!(reset_error.contains("Failed to close streaming writer"));
            assert!(reset_error.ends_with("Create a new backtest engine to replay"));

            std::fs::remove_dir(&destination).unwrap();
            let retry_error = engine.reset().unwrap_err().to_string();
            let next_time = UnixNanos::from(2_000_000_000);
            let replay_error = engine
                .run(Some(next_time), Some(next_time), None, true)
                .unwrap_err()
                .to_string();

            assert_eq!(retry_error, reset_error);
            assert_eq!(replay_error, reset_error);
            assert_eq!(engine.kernel.clock.borrow().timestamp_ns(), timestamp);
            return;
        }

        engine.reset().unwrap();
        let [first] = read_files().try_into().unwrap();
        let first_bytes = std::fs::read(&first).unwrap();

        engine
            .run(Some(timestamp), Some(timestamp), None, true)
            .unwrap();
        msgbus::publish_quote(topic, &quote);
        engine.end().unwrap();

        let files = read_files();
        assert_eq!(files.len(), 2);
        assert!(
            files.iter().all(|file| {
                file.extension().and_then(std::ffi::OsStr::to_str) == Some("feather")
            })
        );
        assert_eq!(std::fs::read(first).unwrap(), first_bytes);
    }

    #[rstest]
    fn test_reset_repeats_strategy_order_ids_and_clears_gtd_alert() {
        #[derive(Debug)]
        struct GtdStrategy {
            core: StrategyCore,
            instrument_id: InstrumentId,
            order_list_ids: Rc<RefCell<Vec<OrderListId>>>,
        }

        nautilus_strategy!(GtdStrategy);

        impl DataActor for GtdStrategy {
            fn on_start(&mut self) -> anyhow::Result<()> {
                let mut ids = self.order_list_ids.borrow_mut();
                let (tif, expiry) = if ids.is_empty() {
                    (TimeInForce::Gtd, Some(3.into()))
                } else {
                    (TimeInForce::Gtc, None)
                };

                ids.push(self.order().generate_order_list_id());
                drop(ids);
                let order = self
                    .order()
                    .limit()
                    .instrument_id(self.instrument_id)
                    .order_side(OrderSide::Buy)
                    .quantity(Quantity::from("1.000"))
                    .price(Price::from("900.00"))
                    .time_in_force(tif)
                    .maybe_expire_time(expiry)
                    .call();
                self.submit_order(order, None, None, None)
            }
        }

        let mut engine = create_engine();
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
        let instrument_id = instrument.id();
        let order_list_ids = Rc::new(RefCell::new(Vec::new()));
        engine.add_instrument(&instrument).unwrap();
        engine
            .add_strategy(GtdStrategy {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(StrategyId::from("RESET-GTD-001")),
                    manage_gtd_expiry: true,
                    ..Default::default()
                }),
                instrument_id,
                order_list_ids: Rc::clone(&order_list_ids),
            })
            .unwrap();

        let quote = |ts| {
            Data::Quote(QuoteTick::new(
                instrument_id,
                Price::from("1000.00"),
                Price::from("1001.00"),
                Quantity::from("3.000"),
                Quantity::from("4.000"),
                UnixNanos::new(ts),
                UnixNanos::new(ts),
            ))
        };

        engine
            .add_data(vec![quote(1), quote(4)], None, true, true)
            .unwrap();

        engine
            .run(Some(1.into()), Some(2.into()), None, false)
            .unwrap();
        let id = ClientOrderId::from("O-19700101-000000-001-001-1");
        assert_eq!(
            engine.kernel.cache.borrow().order(&id).unwrap().status(),
            OrderStatus::Accepted
        );
        let strategy_id = StrategyId::from("RESET-GTD-001");
        let has_gtd_timer = || {
            try_get_actor_unchecked::<GtdStrategy>(&strategy_id.inner())
                .unwrap()
                .has_gtd_expiry_timer(&id)
        };

        assert!(has_gtd_timer());

        engine.reset().unwrap();
        assert!(!has_gtd_timer());
        engine
            .run(Some(1.into()), Some(4.into()), None, false)
            .unwrap();

        let cache = engine.kernel.cache.borrow();
        let order = cache.order(&id).unwrap();
        assert_eq!(order.time_in_force(), TimeInForce::Gtc);
        assert_eq!(order.status(), OrderStatus::Accepted);
        let list_id = OrderListId::from("OL-19700101-000000-001-001-1");
        assert_eq!(*order_list_ids.borrow(), vec![list_id, list_id]);
    }

    #[rstest]
    fn test_reset_clears_component_timers_and_preserves_default_handler() {
        #[derive(Debug)]
        struct TimerActor {
            core: DataActorCore,
            received: Rc<RefCell<Vec<Ustr>>>,
        }

        nautilus_actor!(TimerActor);

        impl DataActor for TimerActor {
            fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
                self.received.borrow_mut().push(event.name);
                Ok(())
            }
        }

        let mut engine = create_engine();
        let received = Rc::new(RefCell::new(Vec::new()));
        engine
            .add_actor(TimerActor {
                core: DataActorCore::new(DataActorConfig {
                    actor_id: Some(ActorId::from("ResetTimerActor")),
                    ..Default::default()
                }),
                received: Rc::clone(&received),
            })
            .unwrap();

        let clock = engine.kernel.trader.borrow().get_component_clocks()[0].clone();
        clock
            .borrow_mut()
            .set_time_alert_ns("old", 3.into(), None, None)
            .unwrap();
        engine
            .run(Some(1.into()), Some(2.into()), None, false)
            .unwrap();
        assert_eq!(clock.borrow().timer_names(), vec!["old"]);

        engine.reset().unwrap();
        clock
            .borrow_mut()
            .set_time_alert_ns("new", 4.into(), None, None)
            .unwrap();
        engine
            .run(Some(1.into()), Some(5.into()), None, false)
            .unwrap();

        assert_eq!(*received.borrow(), vec![Ustr::from("new")]);
    }

    #[rstest]
    fn test_reset_clears_kernel_named_callbacks_and_start_time() {
        let mut engine = create_engine();
        let clock = engine.kernel.clock.clone();
        let callback = TimeEventCallback::from(|_: TimeEvent| {});
        clock
            .borrow_mut()
            .set_time_alert_ns("previous-run", 3.into(), Some(callback), None)
            .unwrap();
        engine
            .run(Some(1.into()), Some(2.into()), None, false)
            .unwrap();
        assert_eq!(engine.kernel.ts_started(), Some(1.into()));

        engine.reset().unwrap();

        assert_eq!(engine.kernel.ts_started(), None);
        assert_eq!(clock.borrow().timestamp_ns(), UnixNanos::default());
        let error = clock
            .borrow_mut()
            .set_time_alert_ns("previous-run", 3.into(), None, None)
            .unwrap_err();
        assert!(error.to_string().contains("No callbacks provided"));
    }

    #[rstest]
    fn test_reset_clears_strategy_contingent_quantity() {
        let mut engine = create_engine();
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
        let instrument_id = instrument.id();
        let strategy_id = StrategyId::from("RESET-OTO-001");
        let trader_id = engine.trader_id();
        let child_id = ClientOrderId::from("RESET-CHILD");
        let account_id = AccountId::from("BINANCE-001");
        engine.add_instrument(&instrument).unwrap();
        engine
            .add_strategy(TestStrategy::new(StrategyConfig {
                strategy_id: Some(strategy_id),
                manage_contingent_orders: true,
                ..Default::default()
            }))
            .unwrap();

        let child_order = || {
            let mut child = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(trader_id)
                .strategy_id(strategy_id)
                .instrument_id(instrument_id)
                .client_order_id(child_id)
                .side(OrderSide::Sell)
                .price(Price::from("1100.00"))
                .quantity(Quantity::from("2.000"))
                .build();
            child
                .apply(TestOrderEventStubs::submitted(&child, account_id))
                .unwrap();
            let venue_id = VenueOrderId::from("RESET-VENUE-CHILD");
            child
                .apply(TestOrderEventStubs::accepted(&child, account_id, venue_id))
                .unwrap();
            child
        };

        let publish = |event| {
            let topic = get_event_order_topic(strategy_id);
            msgbus::publish_order_event(topic, &event);
        };

        let cached_status = |engine: &BacktestEngine| {
            engine
                .kernel
                .cache
                .borrow()
                .order(&child_id)
                .unwrap()
                .status()
        };

        let start = Some(UnixNanos::new(1));
        engine.run(start, start, None, true).unwrap();
        let mut parent = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(trader_id)
            .strategy_id(strategy_id)
            .instrument_id(instrument_id)
            .client_order_id(ClientOrderId::from("RESET-PARENT"))
            .side(OrderSide::Buy)
            .price(Price::from("1000.00"))
            .quantity(Quantity::from("2.000"))
            .contingency_type(ContingencyType::Oto)
            .linked_order_ids(vec![child_id])
            .build();
        parent
            .apply(TestOrderEventStubs::submitted(&parent, account_id))
            .unwrap();
        let venue_id = VenueOrderId::from("RESET-VENUE-PARENT");
        parent
            .apply(TestOrderEventStubs::accepted(&parent, account_id, venue_id))
            .unwrap();
        let fill = OrderFilledTestBuilder::new(&parent, &instrument)
            .last_qty(Quantity::from("1.000"))
            .without_position_id()
            .build();
        parent.apply(fill.clone()).unwrap();

        let cache = Rc::clone(&engine.kernel.cache);
        cache
            .borrow_mut()
            .add_order(parent, None, None, false)
            .unwrap();
        cache
            .borrow_mut()
            .add_order(child_order(), None, None, false)
            .unwrap();
        publish(fill);
        assert_eq!(cached_status(&engine), OrderStatus::PendingUpdate);

        // Keep the first run's quantity change pending
        clear_command_queues();
        engine.reset().unwrap();
        engine.run(start, start, None, true).unwrap();

        let child = child_order();
        let updated = OrderUpdatedSpec::builder()
            .trader_id(trader_id)
            .strategy_id(strategy_id)
            .instrument_id(instrument_id)
            .client_order_id(child_id)
            .maybe_venue_order_id(child.venue_order_id())
            .account_id(account_id)
            .quantity(child.quantity())
            .maybe_price(child.price())
            .build();
        cache
            .borrow_mut()
            .add_order(child, None, None, false)
            .unwrap();
        publish(OrderEventAny::Updated(updated));

        assert_eq!(cached_status(&engine), OrderStatus::Accepted);
    }

    fn run_strategy_for_reset(manage_stop: bool) -> (BacktestEngine, StrategyId) {
        let (mut engine, strategy_id) = create_engine_with_strategy(manage_stop);
        engine
            .run(Some(1.into()), Some(2.into()), None, manage_stop)
            .unwrap();

        if manage_stop {
            engine
                .kernel
                .trader
                .borrow_mut()
                .stop_strategy(&strategy_id)
                .unwrap();
            assert!(
                try_get_actor_unchecked::<TestStrategy>(&strategy_id.inner())
                    .unwrap()
                    .is_exiting()
            );
        }

        (engine, strategy_id)
    }

    #[rstest]
    #[case::stopped(false, ComponentState::Stopped)]
    #[case::managed_stop_pending(true, ComponentState::Running)]
    fn test_reset_can_retry_after_factory_borrow(
        #[case] manage_stop: bool,
        #[case] initial_state: ComponentState,
    ) {
        let (mut engine, strategy_id) = run_strategy_for_reset(manage_stop);
        let factory = try_get_actor_unchecked::<TestStrategy>(&strategy_id.inner())
            .unwrap()
            .order_factory_rc();
        factory.borrow_mut().set_client_order_id_count(7);

        let borrowed = factory.borrow();
        let error = engine.reset().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Cannot reset strategy order factory")
        );
        assert_eq!(borrowed.client_order_id_count(), 7);
        assert_eq!(
            component_state(&strategy_id.inner()).unwrap(),
            initial_state
        );
        drop(borrowed);

        engine.reset().unwrap();
        assert_eq!(factory.borrow().client_order_id_count(), 0);
        assert_eq!(
            component_state(&strategy_id.inner()).unwrap(),
            ComponentState::Ready
        );
    }

    #[rstest]
    fn test_reset_rejects_component_borrow_in_lifecycle_hook() {
        #[derive(Debug)]
        struct ResetStrategy {
            core: StrategyCore,
            engine: Weak<RefCell<BacktestEngine>>,
        }

        nautilus_strategy!(ResetStrategy);

        impl DataActor for ResetStrategy {
            fn on_reset(&mut self) -> anyhow::Result<()> {
                self.engine.upgrade().unwrap().borrow_mut().reset()
            }
        }

        let engine = Rc::new(RefCell::new(create_engine()));
        let strategy_id = StrategyId::from("RESET-BORROW-001");
        engine
            .borrow_mut()
            .add_strategy(ResetStrategy {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(strategy_id),
                    ..Default::default()
                }),
                engine: Rc::downgrade(&engine),
            })
            .unwrap();

        let error = reset_component(&strategy_id.inner()).unwrap_err();

        assert_eq!(
            error.to_string(),
            "Component 'RESET-BORROW-001' is already mutably borrowed"
        );
    }

    #[rstest]
    #[case::kernel(true, "Cannot reset kernel clock")]
    #[case::strategy(false, "Cannot reset clock for MANAGED-STOP-001")]
    fn test_reset_can_retry_after_clock_borrow(
        #[case] kernel_clock: bool,
        #[case] error_context: &str,
    ) {
        let (mut engine, strategy_id) = run_strategy_for_reset(true);
        let clock = if kernel_clock {
            engine.kernel.clock.clone()
        } else {
            engine.kernel.trader.borrow().get_component_clocks()[0].clone()
        };

        let borrowed = clock.borrow_mut();

        let error = engine.reset().unwrap_err();

        assert!(error.to_string().contains(error_context));
        assert_eq!(
            component_state(&strategy_id.inner()).unwrap(),
            ComponentState::Running
        );
        drop(borrowed);

        engine.reset().unwrap();
        assert_eq!(
            component_state(&strategy_id.inner()).unwrap(),
            ComponentState::Ready
        );
    }

    #[rstest]
    fn test_reset_rewinds_externally_registered_strategy() {
        let mut engine = create_engine();
        let strategy_id = StrategyId::from("RESET-EXTERNAL-001");

        let mut strategy = TestStrategy::new(StrategyConfig {
            strategy_id: Some(strategy_id),
            manage_gtd_expiry: true,
            ..Default::default()
        });

        let external_clock = VirtualClock::new();
        external_clock.set_time(2.into());
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(external_clock));
        let callback = TimeEventCallback::from(|_: TimeEvent| {});
        clock
            .borrow_mut()
            .register_default_handler(callback.clone());
        let mut trader = engine.kernel.trader.borrow_mut();
        trader
            .prepare_strategy_for_registration(&mut strategy)
            .unwrap();
        strategy
            .strategy_core_mut()
            .register(
                engine.trader_id(),
                clock.clone(),
                engine.kernel.cache.clone(),
                engine.kernel.portfolio.clone(),
            )
            .unwrap();
        strategy.initialize().unwrap();
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(engine.trader_id())
            .strategy_id(strategy_id)
            .instrument_id(crypto_perpetual_ethusdt().id())
            .client_order_id(ClientOrderId::from("RESET-EXTERNAL-GTD"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .price(Price::from("900.00"))
            .time_in_force(TimeInForce::Gtd)
            .expire_time(3.into())
            .build();
        strategy.set_gtd_expiry(&order).unwrap();

        let factory = strategy.order_factory_rc();
        register_component_actor(strategy);
        trader
            .add_strategy_id_with_subscriptions::<TestStrategy>(strategy_id)
            .unwrap();
        assert!(trader.get_component_clocks().is_empty());
        drop(trader);

        clock
            .borrow_mut()
            .set_time_alert_ns("external-alert", 4.into(), Some(callback), None)
            .unwrap();

        let start = Some(UnixNanos::new(1));
        engine.run(start, start, None, false).unwrap();
        assert_eq!(factory.borrow().client_order_id_count(), 1);
        assert_eq!(
            clock.borrow().timer_names(),
            vec!["GTD-EXPIRY:RESET-EXTERNAL-GTD", "external-alert"],
        );

        engine.reset().unwrap();

        assert_eq!(factory.borrow().client_order_id_count(), 0);
        assert_eq!(clock.borrow().timer_names(), vec!["external-alert"]);
        assert_eq!(
            clock.borrow().next_time_ns("external-alert"),
            Some(4.into())
        );
        assert_eq!(clock.borrow().timestamp_ns(), UnixNanos::new(2));
        assert_eq!(
            component_state(&strategy_id.inner()).unwrap(),
            ComponentState::Ready
        );
    }

    #[rstest]
    fn test_standalone_strategy_reset_preserves_order_sequences() {
        let (mut engine, strategy_id) = create_engine_with_strategy(false);
        engine
            .run(Some(1.into()), Some(2.into()), None, false)
            .unwrap();
        let factory = try_get_actor_unchecked::<TestStrategy>(&strategy_id.inner())
            .unwrap()
            .order_factory_rc();
        factory.borrow_mut().set_client_order_id_count(7);
        factory.borrow_mut().set_order_list_id_count(9);

        reset_component(&strategy_id.inner()).unwrap();

        let factory = factory.borrow();
        assert_eq!(factory.client_order_id_count(), 7);
        assert_eq!(factory.order_list_id_count(), 9);
    }

    #[rstest]
    fn test_reset_repeats_native_algorithm_spawn_ids() {
        #[derive(Debug)]
        struct SpawnAlgorithm {
            core: ExecutionAlgorithmCore,
            ids: Rc<RefCell<Vec<ClientOrderId>>>,
            reset_probe_id: ClientOrderId,
        }

        impl DataActor for SpawnAlgorithm {
            fn on_reset(&mut self) -> anyhow::Result<()> {
                let sequence = self.core.spawn_sequence(&self.reset_probe_id);
                anyhow::ensure!(
                    sequence == Some(1),
                    "Expected first probe spawn, found {sequence:?}"
                );
                Ok(())
            }
        }

        nautilus_execution_algorithm!(SpawnAlgorithm, {
            fn on_order(&mut self, mut order: OrderAny) -> anyhow::Result<()> {
                let child = self.spawn_market(
                    &mut order,
                    Quantity::from("1.000"),
                    TimeInForce::Gtc,
                    false,
                    None,
                    false,
                )?;
                self.ids.borrow_mut().push(child.client_order_id());
                Ok(())
            }
        });

        #[derive(Debug)]
        struct AlgorithmStrategy {
            core: StrategyCore,
            instrument_id: InstrumentId,
            algorithm_id: ExecAlgorithmId,
            primary_id: ClientOrderId,
            reset_probe_id: ClientOrderId,
        }

        nautilus_strategy!(AlgorithmStrategy);

        impl DataActor for AlgorithmStrategy {
            fn on_start(&mut self) -> anyhow::Result<()> {
                self.subscribe_quotes(self.instrument_id, None, None);
                Ok(())
            }

            fn on_quote(&mut self, _quote: &QuoteTick) -> anyhow::Result<()> {
                let order = self
                    .order()
                    .market()
                    .instrument_id(self.instrument_id)
                    .order_side(OrderSide::Buy)
                    .quantity(Quantity::from("1.000"))
                    .exec_algorithm_id(self.algorithm_id)
                    .client_order_id(self.primary_id)
                    .call();
                self.submit_order(order, None, None, None)
            }

            fn on_reset(&mut self) -> anyhow::Result<()> {
                let entry = ActorEntry::<SpawnAlgorithm>::find(&self.algorithm_id.inner()).unwrap();
                entry.step(|algo| {
                    let sequence = algo.core.spawn_sequence(&self.primary_id);
                    anyhow::ensure!(
                        sequence.is_none(),
                        "Found a stale spawn sequence: {sequence:?}"
                    );
                    let _ = algo.core.spawn_client_order_id(&self.reset_probe_id);
                    Ok(())
                })??;

                Ok(())
            }
        }

        let primary_id = ClientOrderId::from("RESET-PRIMARY");
        let reset_probe_id = ClientOrderId::from("RESET-PROBE");
        let mut engine = create_engine();
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
        engine.add_instrument(&instrument).unwrap();
        let ids = Rc::new(RefCell::new(Vec::new()));
        let algorithm_id = ExecAlgorithmId::from("ResetSpawn");
        engine
            .add_exec_algorithm(SpawnAlgorithm {
                core: ExecutionAlgorithmCore::new(ExecutionAlgorithmConfig {
                    exec_algorithm_id: Some(algorithm_id),
                    ..Default::default()
                }),
                ids: Rc::clone(&ids),
                reset_probe_id,
            })
            .unwrap();

        engine
            .add_strategy(AlgorithmStrategy {
                core: StrategyCore::new(StrategyConfig {
                    strategy_id: Some(StrategyId::from("RESET-ALGO-001")),
                    ..Default::default()
                }),
                instrument_id: instrument.id(),
                algorithm_id,
                primary_id,
                reset_probe_id,
            })
            .unwrap();

        let quote = QuoteTick::new(
            instrument.id(),
            Price::from("1000.00"),
            Price::from("1001.00"),
            Quantity::from("3.000"),
            Quantity::from("4.000"),
            1.into(),
            1.into(),
        );

        engine
            .add_data(vec![Data::Quote(quote)], None, true, true)
            .unwrap();

        engine.run(None, None, None, false).unwrap();
        engine.reset().unwrap();
        engine.run(None, None, None, false).unwrap();

        assert_eq!(
            *ids.borrow(),
            vec![ClientOrderId::from("RESET-PRIMARY-E1"); 2]
        );
    }

    #[rstest]
    fn test_reset_removes_replay_instruments_and_retains_registrations() {
        let mut engine = create_engine();
        let configured = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
        engine.add_instrument(&configured).unwrap();

        let mut replayed = crypto_perpetual_ethusdt();
        replayed.id = InstrumentId::from("REPLAY-ONLY.BINANCE");
        let replayed_id = replayed.id;
        let replayed = InstrumentAny::CryptoPerpetual(replayed);

        let quote = QuoteTick::new(
            replayed_id,
            Price::from("1000.00"),
            Price::from("1001.00"),
            Quantity::from("3.000"),
            Quantity::from("4.000"),
            1.into(),
            1.into(),
        );

        engine
            .add_data(
                vec![
                    Data::Instrument(Box::new(replayed.clone())),
                    Data::Quote(quote),
                ],
                None,
                false,
                true,
            )
            .unwrap();
        engine.run(None, None, None, true).unwrap();
        let venue = Rc::clone(&engine.venues[&replayed_id.venue]);
        assert!(venue.borrow().get_matching_engine(&replayed_id).is_some());
        assert!(
            engine
                .kernel
                .cache
                .borrow()
                .instrument(&replayed_id)
                .is_some()
        );

        let mut streaming = crypto_perpetual_ethusdt();
        streaming.id = InstrumentId::from("STREAMING.BINANCE");
        let streaming = InstrumentAny::CryptoPerpetual(streaming);
        engine.add_instrument(&streaming).unwrap();

        engine.reset().unwrap();

        assert!(
            engine
                .kernel
                .cache
                .borrow()
                .instrument(&replayed_id)
                .is_none()
        );
        assert!(venue.borrow().get_matching_engine(&replayed_id).is_none());
        assert!(!venue.borrow().is_instrument_registered(&replayed).unwrap());

        engine.add_instrument(&replayed).unwrap();
        assert!(venue.borrow().get_matching_engine(&replayed_id).is_some());

        let cache = engine.kernel.cache.borrow();
        let venue = venue.borrow();

        for instrument in [&configured, &streaming, &replayed] {
            assert!(venue.is_instrument_registered(instrument).unwrap());
            assert!(
                cache
                    .instrument(&instrument.id())
                    .unwrap()
                    .same_definition(instrument)
            );
        }
    }

    #[rstest]
    fn test_reset_restores_cached_instrument_without_replay_matcher() {
        let mut engine = create_engine();
        let mut revised = crypto_perpetual_ethusdt();
        let id = revised.id;
        let starting = InstrumentAny::CryptoPerpetual(revised.clone());
        let cache = engine.kernel.cache();
        cache.borrow_mut().add_instrument(starting.clone()).unwrap();
        let venue = Rc::clone(&engine.venues[&id.venue]);
        assert!(venue.borrow().get_matching_engine(&id).is_none());

        revised.max_quantity = Some(Quantity::from("1.000"));
        revised.ts_event = 1.into();
        revised.ts_init = 1.into();
        let revised = InstrumentAny::CryptoPerpetual(revised);

        let quote = QuoteTick::new(
            id,
            Price::from("1000.00"),
            Price::from("1001.00"),
            Quantity::from("3.000"),
            Quantity::from("4.000"),
            2.into(),
            2.into(),
        );

        engine
            .add_data(
                vec![
                    Data::Instrument(Box::new(revised.clone())),
                    Data::Quote(quote),
                ],
                None,
                true,
                true,
            )
            .unwrap();
        engine.run(None, None, None, false).unwrap();
        assert!(venue.borrow().is_instrument_registered(&revised).unwrap());

        engine.reset().unwrap();

        assert!(venue.borrow().get_matching_engine(&id).is_none());
        assert!(!venue.borrow().is_instrument_registered(&starting).unwrap());

        {
            let cache = cache.borrow();
            let restored = cache.instrument(&id).unwrap();
            assert!(restored.same_definition(&starting));
            assert_eq!(restored.ts_event(), starting.ts_event());
            assert_eq!(
                Instrument::ts_init(restored),
                Instrument::ts_init(&starting)
            );
        }

        engine.add_instrument(&starting).unwrap();
        let venue = venue.borrow();
        assert!(venue.is_instrument_registered(&starting).unwrap());
        assert_eq!(venue.get_matching_engine(&id).unwrap().raw_id, 1);
    }

    #[rstest]
    #[case::enum_handle(true)]
    #[case::concrete_handle(false)]
    fn test_reset_restarts_seeded_fill_model(#[case] enum_handle: bool) {
        let mut engine = create_engine();
        let model = DefaultFillModel::new(0.5, 0.5, Some(42)).unwrap();
        let mut handle = if enum_handle {
            FillModelAny::Default(model).into()
        } else {
            FillModelHandle::new(model)
        };

        engine.change_fill_model(Venue::from("BINANCE"), handle.clone());
        let start = Some(UnixNanos::new(1));
        engine.run(start, start, None, false).unwrap();

        let expected = [
            false, false, false, true, true, true, false, false, true, true, false, false,
        ];

        let outcome = std::array::from_fn::<_, 12, _>(|_| handle.is_slipped().unwrap());
        assert_eq!(outcome, expected);

        engine.reset().unwrap();

        let outcome = std::array::from_fn::<_, 12, _>(|_| handle.is_slipped().unwrap());
        assert_eq!(outcome, expected);
    }

    #[cfg(feature = "python")]
    #[rstest]
    fn test_reset_rewinds_python_strategy_before_hook() {
        Python::initialize();

        let mut engine = create_engine();

        Python::attach(|py| {
            let globals = PyDict::new(py);
            globals
                .set_item("Strategy", py.get_type::<PyStrategy>())
                .unwrap();
            py.run(
                c_str!(
                    r"
class ResetStrategy(Strategy):
    def on_start(self):
        self.order_factory.generate_client_order_id()
        self.order_factory.generate_order_list_id()

    def on_reset(self):
        factory = self.order_factory
        self.counts_at_reset = (
            factory.get_client_order_id_count(),
            factory.get_order_list_id_count(),
        )
        factory.generate_client_order_id()

config = type('Config', (), {'strategy_id': 'RESET-PY-001'})()
instance = ResetStrategy(config)
"
                ),
                Some(&globals),
                None,
            )
            .unwrap();
            let instance = globals.get_item("instance").unwrap().unwrap();
            PyBacktestEngine::add_python_strategy(&mut engine, &instance.clone().unbind()).unwrap();

            let start = Some(UnixNanos::new(1));
            engine.run(start, start, None, false).unwrap();
            engine.reset().unwrap();

            let counts = instance
                .getattr("counts_at_reset")
                .unwrap()
                .extract::<(usize, usize)>()
                .unwrap();
            assert_eq!(counts, (0, 0));
            let factory = instance.getattr("order_factory").unwrap();
            let count = factory
                .call_method0("get_client_order_id_count")
                .unwrap()
                .extract::<usize>()
                .unwrap();
            assert_eq!(count, 1);
        });
    }

    #[cfg(feature = "python")]
    #[rstest]
    fn test_reset_preserves_custom_python_fill_model_state() {
        Python::initialize();
        let mut engine = create_engine();

        Python::attach(|py| {
            let model = py
                .eval(
                    c_str!(
                        r"type('CustomFillModel', (), {
                            'calls': [],
                            'is_limit_filled': lambda self: True,
                            'is_slipped': lambda self: self.calls.append('slip') or False,
                            'reset': lambda self: self.calls.clear(),
                        })()"
                    ),
                    None,
                    None,
                )
                .unwrap();
            let mut handle = pyobject_to_fill_model_handle(&model).unwrap();
            engine.change_fill_model(Venue::from("BINANCE"), handle.clone());
            let start = Some(UnixNanos::new(1));
            engine.run(start, start, None, false).unwrap();
            assert!(!handle.is_slipped().unwrap());

            engine.reset().unwrap();
            assert!(!handle.is_slipped().unwrap());

            let calls = model
                .getattr("calls")
                .unwrap()
                .extract::<Vec<String>>()
                .unwrap();
            assert_eq!(calls, vec!["slip", "slip"]);
        });
    }

    #[rstest]
    fn test_reset_preserves_error_from_end() {
        let mut engine = create_engine();
        engine.run(None, None, None, true).unwrap();
        engine
            .fail_funding::<()>("prior funding failure".to_string())
            .unwrap_err();

        let e = engine.reset().unwrap_err();

        assert_eq!(e.to_string(), "prior funding failure");
        assert_eq!(engine.funding_error, None);
        assert_eq!(engine.run_id, None);
        assert_eq!(engine.iteration, 0);
        assert_eq!(engine.kernel.trader.borrow().state(), ComponentState::Ready);
        engine.run(None, None, None, false).unwrap();
    }

    #[derive(Debug)]
    struct ResetFailureActor {
        core: DataActorCore,
    }

    nautilus_actor!(ResetFailureActor);

    impl DataActor for ResetFailureActor {
        fn on_reset(&mut self) -> anyhow::Result<()> {
            anyhow::bail!("synthetic reset failure");
        }
    }

    #[rstest]
    #[case(MarketStatusAction::Close, None, MarketStatus::Closed)]
    #[case(MarketStatusAction::Suspend, Some(false), MarketStatus::Suspended)]
    #[case(MarketStatusAction::PreOpen, Some(false), MarketStatus::Paused)]
    #[case(MarketStatusAction::PreClose, Some(false), MarketStatus::Paused)]
    #[case(MarketStatusAction::Trading, Some(false), MarketStatus::Paused)]
    #[case(MarketStatusAction::NotAvailableForTrading, None, MarketStatus::Closed)]
    #[case(MarketStatusAction::Cross, None, MarketStatus::Paused)]
    #[case(MarketStatusAction::PreCross, None, MarketStatus::Paused)]
    #[case(MarketStatusAction::Quoting, None, MarketStatus::Paused)]
    #[case(MarketStatusAction::None, None, MarketStatus::Open)]
    fn test_route_data_to_exchange_instrument_status(
        crypto_perpetual_ethusdt: CryptoPerpetual,
        #[case] action: MarketStatusAction,
        #[case] trading: Option<bool>,
        #[case] expected: MarketStatus,
    ) {
        let mut engine = create_engine();
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt);
        let instrument_id = instrument.id();
        engine.add_instrument(&instrument).unwrap();

        let status = InstrumentStatus::new(
            instrument_id,
            action,
            UnixNanos::from(1),
            UnixNanos::from(1),
            None,
            None,
            trading,
            None,
            None,
        );

        BacktestEngine::route_data_to_exchange(
            &engine.venues,
            &mut engine.has_book_processed,
            &engine.kernel.clock,
            DataRef::InstrumentStatus(&status),
        )
        .unwrap();

        let exchange = engine.venues.get(&instrument_id.venue).unwrap().borrow();
        let market_status = exchange
            .get_matching_engine(&instrument_id)
            .unwrap()
            .market_status;
        assert_eq!(market_status, expected);
    }
}

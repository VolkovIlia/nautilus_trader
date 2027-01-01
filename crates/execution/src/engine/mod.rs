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

//! Provides a generic `ExecutionEngine` for all environments.
//!
//! The execution engines primary responsibility is to orchestrate interactions
//! between the `ExecutionClient` instances, and the rest of the platform. This
//! includes sending commands to, and receiving events from, the trading venue
//! endpoints via its registered execution clients.

pub mod config;

mod execution_facts;

/// Native evidence of execution application, independent of database durability.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionFactApplicationState {
    /// No matching native order execution has been verified.
    Pending,
    /// Order execution exists, but position evidence is incomplete or inconsistent.
    Applied,
    /// Position quantity is evidenced, but final fee settlement is not.
    FeePending,
    /// Matching position fragments contain the authoritative final commission.
    Settled,
}

pub mod position;
pub mod settlement;
pub mod stubs;

mod reports;

use std::{
    cell::{Cell, RefCell, RefMut},
    collections::{HashMap, HashSet},
    fmt::{Debug, Display},
    rc::Rc,
    time::SystemTime,
};

use ahash::{AHashMap, AHashSet};
use config::ExecutionEngineConfig;
use futures::future::join_all;
use indexmap::{IndexMap, IndexSet};
use nautilus_common::{
    cache::{Cache, PositionRef, external_netting_position_id, netting_position_id},
    clients::{ClientConnectionIssue, ExecutionClient},
    clock::Clock,
    enums::LogColor,
    generators::position_id::PositionIdGenerator,
    log_info,
    logging::{CMD, EVT, RECV, SEND},
    messages::{
        ExecutionReport,
        execution::{
            BatchCancelOrders, BatchModifyOrders, CancelAllOrders, CancelOrder,
            DEFERRED_COMMISSION_KEY, EXECUTION_FACT_TOPIC, ExecutionFactBatch, ModifyOrder,
            QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList, TradingCommand,
            bond::BondCommandLane,
        },
    },
    msgbus::{
        self, MStr, MessagingSwitchboard, Pattern, TypedHandler, TypedIntoHandler, get_message_bus,
        switchboard, typed_handler::ShareableMessageHandler,
    },
    runner::{
        TradingCommandMessage, capture_trading_cmd, trading_cmd_is_dispatching,
        try_get_trading_cmd_sender, with_deferred_trading_commands,
    },
    timer::{TimeEvent, TimeEventCallback},
};
use nautilus_core::{
    DurationNanos, UUID4, UnixNanos, WeakCell,
    datetime::{mins_to_secs, secs_to_nanos},
};
use nautilus_model::{
    accounts::{Account, AccountAny},
    data::InstrumentClose,
    enums::{
        AccountType, ContingencyType, InstrumentClass, OmsType, OrderStatus, OrderType,
        PositionAdjustmentType, PositionSide, TimeInForce,
    },
    events::{
        OrderAccepted, OrderCancelDenied, OrderCancelRejected, OrderDenied, OrderDeniedReason,
        OrderEvent, OrderEventAny, OrderFillVoided, OrderFilled, OrderInitialized,
        OrderModifyDenied, OrderUpdated, PositionAdjusted, PositionChanged, PositionClosed,
        PositionEvent, PositionOpened,
    },
    identifiers::{
        AccountId, ClientId, ClientOrderId, ExecAlgorithmId, InstrumentId, PositionId, StrategyId,
        TradeId, TraderId, Venue, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    orderbook::own::{OwnBookOrder, OwnOrderBook, should_handle_own_book_order},
    orders::{FILL_REPORT_ORDER_TAG, Order, OrderAny, OrderError},
    position::{Position, PositionFillOutcome, PositionReplayEvent},
    reports::{
        ExecutionFeeCorrectionFact, ExecutionFillFact, ExecutionMassStatus, FillReport,
        OrderStatusReport, PositionStatusReport, mass_status::OptionDelivery,
    },
    types::{Money, Quantity},
};
use position::CorrectedPosition;
pub use position::{PositionStateSnapshot, SnapshotAnchorer};
pub use reports::ReportReconciler;
use rust_decimal::Decimal;
use ustr::Ustr;

use crate::{
    client::ExecutionClientAdapter,
    reconciliation::{
        SNAPSHOT_COVERING_FILL_ID, check_position_reconciliation,
        fill_precedes_reconciled_position, initialize_external_order_price,
        is_lifecycle_replacement_fill, is_synthetic_position_fill, snapshot_covering_fill,
    },
};

const TIMER_SNAPSHOT_POSITIONS: &str = "ExecEngine_SNAPSHOT_POSITIONS";
const TIMER_PURGE_CLOSED_ORDERS: &str = "ExecEngine_PURGE_CLOSED_ORDERS";
const TIMER_PURGE_CLOSED_POSITIONS: &str = "ExecEngine_PURGE_CLOSED_POSITIONS";
const TIMER_PURGE_ACCOUNT_EVENTS: &str = "ExecEngine_PURGE_ACCOUNT_EVENTS";
const EXEC_PROCESS_ORDER_ACKNOWLEDGEMENT: &str = "ExecEngine.process_order_acknowledgement";

/// Central execution engine responsible for orchestrating order routing and execution.
///
/// The execution engine manages the entire order lifecycle from submission to completion,
/// handling routing to appropriate execution clients, position management, and event
/// processing. It supports multiple execution venues through registered clients and
/// provides sophisticated order management capabilities.
///
/// An order dispatched to a registered or external execution client keeps its `Initialized` (or
/// `Released`) status until the client's first status event is applied, so cached status alone
/// cannot distinguish it from an order that has not been routed yet. The engine records each
/// dispatch until that first status transition, and a later submit command naming the order is
/// stale for it: the engine neither routes the order to a client again nor denies it when the
/// later command fails validation. The record is process-local: a reset clears it, and it is
/// absent after a restart, where a still-`Initialized` dispatched order is treated like any other
/// unrouted order until it is resolved by the client's events or a venue cancel or expiry report.
/// Explicit cancellation route owned by an isolated dated backtest ledger.
pub type BondCancelRoute = Rc<dyn Fn(&CancelOrder) -> anyhow::Result<()>>;

type PersistenceCheck = fn(&Cache, Option<&SubmitOrder>) -> Option<&'static str>;

pub struct ExecutionEngine {
    clock: Rc<RefCell<dyn Clock>>,
    cache: Rc<RefCell<Cache>>,
    clients: IndexMap<ClientId, ExecutionClientAdapter>,
    connection_failures: Vec<ClientId>,
    default_client_id: Option<ClientId>,
    routing_map: AHashMap<Venue, ClientId>,
    instrument_close_venues: AHashSet<Venue>,
    external_clients: HashSet<ClientId>,
    bond_cancel_routes: AHashMap<InstrumentId, BondCancelRoute>,
    bond_cancel_lanes: AHashMap<InstrumentId, BondCommandLane>,
    futures_cancel_routes: AHashMap<InstrumentId, BondCancelRoute>,
    mixed_cancel_routes: AHashMap<InstrumentId, BondCancelRoute>,
    pos_id_generator: PositionIdGenerator,
    config: ExecutionEngineConfig,
    command_count: Cell<u64>,
    event_count: u64,
    report_count: u64,
    filtered_unclaimed_external_order_count: u64,
    snapshot_anchorer: Option<SnapshotAnchorer>,
    journal_halt_probe: Option<Rc<dyn Fn() -> bool>>,
    persistence_check: Option<PersistenceCheck>,
    execution_facts: execution_facts::ExecutionFactIndex,
}

impl Debug for ExecutionEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(ExecutionEngine))
            .field("client_count", &self.clients.len())
            .finish()
    }
}

// Use the same position link at dispatch and matching. A child can inherit
// a same-instrument parent's position before it has a link of its own.
pub(crate) fn position_id_for_order(cache: &Cache, order: &OrderAny) -> Option<PositionId> {
    cache
        .position_id(&order.client_order_id())
        .copied()
        .or_else(|| {
            order
                .parent_order_id()
                .filter(|parent_id| {
                    cache
                        .order(parent_id)
                        .is_some_and(|parent| parent.instrument_id() == order.instrument_id())
                })
                .and_then(|parent_id| cache.position_id(&parent_id).copied())
        })
}

// Verify every link on a copy. No update reaches the cache until all
// reports and execution quantities in this recovery pass agree.
fn project_retained_updates(
    cache: &Cache,
    order: &OrderAny,
    report: &OrderStatusReport,
    updates: &[OrderUpdated],
) -> anyhow::Result<OrderAny> {
    let id = order.client_order_id();
    let mut projected = order.clone();
    let mut venues: HashSet<_> = order.venue_order_ids().into_iter().copied().collect();
    venues.extend(order.venue_order_id());
    let mut event_ids: HashSet<_> = order
        .events()
        .into_iter()
        .filter_map(|event| match event {
            OrderEventAny::Updated(prior) => Some(prior.event_id),
            _ => None,
        })
        .collect();

    for update in updates {
        let next = update
            .venue_order_id
            .ok_or_else(|| anyhow::anyhow!("missing replacement venue for {id}"))?;
        anyhow::ensure!(
            update.reconciliation
                && update.trader_id == order.trader_id()
                && update.strategy_id == order.strategy_id()
                && update.instrument_id == order.instrument_id()
                && update.client_order_id == id
                && update.account_id == order.account_id()
                && update.quantity.non_zero()
                && update.price.is_some()
                && update.trigger_price.is_none()
                && update.protection_price.is_none()
                && update.is_quote_quantity == order.is_quote_quantity()
                && update.ts_event >= projected.ts_last()
                && update.ts_event <= report.ts_init
                && update.ts_event <= update.ts_init
                && venues.insert(next)
                && cache
                    .client_order_id(&next)
                    .is_none_or(|owner| *owner == id)
                && event_ids.insert(update.event_id),
            "invalid retained replacement for {id}"
        );
        projected.apply(OrderEventAny::Updated(*update))?;
        anyhow::ensure!(
            projected.status() == OrderStatus::Accepted,
            "unresolved retained replacement for {id}"
        );
    }
    anyhow::ensure!(
        projected.venue_order_id() == Some(report.venue_order_id)
            && projected.price() == report.price
            && projected.quantity() == report.quantity,
        "incomplete retained replacement chain for {id}"
    );
    Ok(projected)
}

// Only resolve a locally interrupted cancellation against the same
// working order. Terminal states and missing fills follow normal recovery.
fn interrupted_cancel_denial(
    order: &OrderAny,
    report: &OrderStatusReport,
    now: UnixNanos,
    undispatched: impl FnOnce(UUID4) -> anyhow::Result<bool>,
) -> anyhow::Result<Option<OrderEventAny>> {
    let OrderEventAny::PendingCancel(marker) = order.last_event() else {
        return Ok(None);
    };
    let Some(command) = marker.causation_id else {
        return Ok(None);
    };

    if !order.has_pending_command(OrderStatus::PendingCancel, command)
        || order.status() != OrderStatus::PendingCancel
        || !matches!(
            report.order_status,
            OrderStatus::Accepted | OrderStatus::PartiallyFilled
        )
        || order.filled_qty() != report.filled_qty
        || marker.account_id != Some(report.account_id)
        || marker.venue_order_id != Some(report.venue_order_id)
        || !undispatched(command)?
    {
        return Ok(None);
    }
    let denial = OrderCancelDenied::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        "Cancellation interrupted before dispatch".into(),
        UUID4::new(),
        now,
        now,
        order.venue_order_id(),
        order.account_id(),
        Some(command),
    );
    let event = OrderEventAny::CancelDenied(denial);
    let mut trial = order.clone();
    trial.apply(event.clone())?;
    anyhow::ensure!(
        trial.status() == report.order_status
            && !trial.has_pending_cancel_command()
            && !trial.has_pending_update_command(),
        "ambiguous interrupted cancellation for {}",
        order.client_order_id()
    );
    Ok(Some(event))
}

impl ExecutionEngine {
    /// Creates a new [`ExecutionEngine`] instance.
    pub fn new(
        clock: Rc<RefCell<dyn Clock>>,
        cache: Rc<RefCell<Cache>>,
        config: Option<ExecutionEngineConfig>,
    ) -> Self {
        let trader_id = get_message_bus().borrow().trader_id;
        let external_clients: HashSet<ClientId> = config
            .as_ref()
            .and_then(|c| c.external_clients.clone())
            .unwrap_or_default()
            .into_iter()
            .collect();
        {
            let mut cache = cache.borrow_mut();
            for client_id in &external_clients {
                cache.add_external_exec_client(*client_id);
            }
        }

        Self {
            clock: clock.clone(),
            cache,
            clients: IndexMap::new(),
            connection_failures: Vec::new(),
            default_client_id: None,
            routing_map: AHashMap::new(),
            instrument_close_venues: AHashSet::new(),
            external_clients,
            bond_cancel_routes: AHashMap::new(),
            bond_cancel_lanes: AHashMap::new(),
            futures_cancel_routes: AHashMap::new(),
            mixed_cancel_routes: AHashMap::new(),
            pos_id_generator: PositionIdGenerator::new(trader_id, clock),
            config: config.unwrap_or_default(),
            command_count: Cell::new(0),
            event_count: 0,
            report_count: 0,
            filtered_unclaimed_external_order_count: 0,
            snapshot_anchorer: None,
            journal_halt_probe: None,
            persistence_check: None,
            execution_facts: execution_facts::ExecutionFactIndex::default(),
        }
    }

    /// Registers all message bus handlers for the execution engine.
    pub fn register_msgbus_handlers(engine: &Rc<RefCell<Self>>) {
        let weak = WeakCell::from(Rc::downgrade(engine));

        let weak1 = weak.clone();
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_execute(),
            TypedIntoHandler::from(move |cmd: TradingCommand| {
                if let Some(rc) = weak1.upgrade() {
                    rc.borrow().execute(cmd);
                }
            }),
        );

        // Queued endpoint for deferred command execution (re-entrancy safe),
        // with direct dispatch when no sender is installed.
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TypedIntoHandler::from(move |cmd: TradingCommand| {
                let endpoint = MessagingSwitchboard::exec_engine_execute();
                if trading_cmd_is_dispatching() {
                    capture_trading_cmd(TradingCommandMessage::new(endpoint, cmd));
                } else if let Some(sender) = try_get_trading_cmd_sender() {
                    sender.execute(TradingCommandMessage::new(endpoint, cmd));
                } else {
                    msgbus::send_trading_command(endpoint, cmd);
                }
            }),
        );

        let weak2 = weak.clone();
        msgbus::register_order_event_endpoint(
            MessagingSwitchboard::exec_engine_process(),
            TypedIntoHandler::from(move |event: OrderEventAny| {
                if let Some(rc) = weak2.upgrade() {
                    with_deferred_trading_commands(|| rc.borrow_mut().process(&event));
                }
            }),
        );

        let weak3 = weak.clone();
        msgbus::register_execution_report_endpoint(
            MessagingSwitchboard::exec_engine_reconcile_execution_report(),
            TypedIntoHandler::from(move |report: ExecutionReport| {
                if let Some(rc) = weak3.upgrade() {
                    rc.borrow_mut().reconcile_execution_report(&report);
                }
            }),
        );

        get_message_bus()
            .borrow_mut()
            .endpoint_map::<OrderAccepted>()
            .register(
                EXEC_PROCESS_ORDER_ACKNOWLEDGEMENT.into(),
                TypedHandler::from(move |event: &OrderAccepted| {
                    let Some(engine) = weak.upgrade() else {
                        return;
                    };

                    let accepted = engine.borrow().resolve_order_acknowledgement(*event);
                    if let Some(accepted) = accepted {
                        msgbus::send_order_event(
                            MessagingSwitchboard::exec_engine_process(),
                            OrderEventAny::Accepted(accepted),
                        );
                    }
                }),
            );
    }

    /// Returns the total count of trading commands received by the engine.
    #[must_use]
    pub fn command_count(&self) -> u64 {
        self.command_count.get()
    }

    /// Returns the total count of order events received by the engine.
    #[must_use]
    pub const fn event_count(&self) -> u64 {
        self.event_count
    }

    /// Returns the total count of execution reports received by the engine.
    #[must_use]
    pub const fn report_count(&self) -> u64 {
        self.report_count
    }

    /// Returns the count of unclaimed external venue orders filtered by execution reconciliation.
    #[must_use]
    pub const fn filtered_unclaimed_external_order_count(&self) -> u64 {
        self.filtered_unclaimed_external_order_count
    }

    /// Subscribes to instrument closes for a venue via the message bus.
    ///
    /// A `ContractExpired` close for a binary option settles every open position in that
    /// instrument at the close price, without an order or fill. The first close applied is
    /// authoritative. After settlement, fills and fill voids for the instrument still update
    /// their orders but no longer change positions. Repeated subscriptions for the same venue are
    /// ignored.
    pub fn subscribe_venue_instrument_closes(engine: &Rc<RefCell<Self>>, venue: Venue) {
        if !engine.borrow_mut().instrument_close_venues.insert(venue) {
            return;
        }

        let weak = WeakCell::from(Rc::downgrade(engine));
        let pattern: MStr<Pattern> = format!("data.close.{venue}.*").into();

        let handler = ShareableMessageHandler::from_typed(move |close: &InstrumentClose| {
            if let Some(rc) = weak.upgrade() {
                rc.borrow().settle_instrument_close(close);
            }
        });

        msgbus::subscribe_instrument_close(pattern, handler, Some(10));
        log::info!("Subscribed to instrument closes for venue {venue}");
    }

    #[must_use]
    /// Returns the position ID count for the specified strategy.
    pub fn position_id_count(&self, strategy_id: StrategyId) -> usize {
        self.pos_id_generator.count(strategy_id)
    }

    #[must_use]
    /// Returns a reference to the cache.
    pub fn cache(&self) -> &Rc<RefCell<Cache>> {
        &self.cache
    }

    #[must_use]
    /// Returns a reference to the configuration.
    pub const fn config(&self) -> &ExecutionEngineConfig {
        &self.config
    }

    /// Installs the current journal's fail-stop check at command dispatch.
    pub fn set_journal_halt_probe(&mut self, probe: Option<Rc<dyn Fn() -> bool>>) {
        self.journal_halt_probe = probe;
    }

    /// Installs the risk engine's cache persistence check for queued commands.
    /// Only individual submissions can qualify as reducing exits.
    pub fn set_persistence_check(&mut self, check: PersistenceCheck) {
        self.persistence_check = Some(check);
    }

    /// Sets the cache snapshot anchorer.
    ///
    /// The system event-store integration installs this while a run is open. Passing
    /// `None` disables anchor recording for later cache snapshots.
    pub fn set_snapshot_anchorer(&mut self, anchorer: Option<SnapshotAnchorer>) {
        self.snapshot_anchorer = anchorer;
    }

    #[must_use]
    /// Checks the integrity of cached execution data.
    pub fn check_integrity(&self) -> bool {
        self.cache.borrow_mut().check_integrity()
    }

    #[must_use]
    /// Returns true if all registered execution clients are connected.
    pub fn check_connected(&self) -> bool {
        self.clients.values().all(|c| c.is_connected())
    }

    #[must_use]
    /// Returns true if all registered execution clients are disconnected.
    pub fn check_disconnected(&self) -> bool {
        self.clients.values().all(|c| !c.is_connected())
    }

    /// Returns connection status for each registered client.
    #[must_use]
    pub fn client_connection_status(&self) -> Vec<(ClientId, bool)> {
        self.clients
            .values()
            .map(|c| (c.client_id(), c.is_connected()))
            .collect()
    }

    #[must_use]
    /// Checks for residual positions and orders in the cache.
    pub fn check_residuals(&self) -> bool {
        self.cache.borrow().check_residuals()
    }

    #[must_use]
    /// Returns the set of instruments that have external order claims.
    pub fn get_external_order_claims_instruments(&self) -> HashSet<InstrumentId> {
        self.cache
            .borrow()
            .external_order_claim_instrument_ids(None)
            .into_iter()
            .collect()
    }

    #[must_use]
    /// Returns the configured external client IDs.
    pub fn get_external_client_ids(&self) -> HashSet<ClientId> {
        self.external_clients.clone()
    }

    #[must_use]
    /// Returns any external order claim for the given instrument ID.
    pub fn get_external_order_claim(&self, instrument_id: &InstrumentId) -> Option<StrategyId> {
        self.cache.borrow().external_order_claim(instrument_id)
    }

    /// Registers a new execution client without assigning venue or default routing.
    ///
    /// Callers configure venue and fallback routing separately with
    /// [`Self::register_venue_routing`] and [`Self::set_default_client`].
    ///
    /// # Errors
    ///
    /// Returns an error if a client with the same ID is already registered.
    pub fn register_client(&mut self, client: Box<dyn ExecutionClient>) -> anyhow::Result<()> {
        let client_id = client.client_id();

        if self.clients.contains_key(&client_id) {
            anyhow::bail!("Client already registered with ID {client_id}");
        }

        let target_required = client.requires_netting_reduction_target();
        let streams = client.execution_stream_check();
        let check = client.order_release_check();
        let adapter = ExecutionClientAdapter::new(client);

        {
            let mut cache = self.cache.borrow_mut();
            cache.add_client_account(client_id, adapter.account_id);
            cache.set_netting_reduction_required(client_id, target_required);
            cache.set_execution_stream_check(client_id, streams);
            cache.set_order_release_check(client_id, check);
            cache.add_client_execution_settings(client_id, adapter.venue, adapter.oms_type);
        }

        log::debug!("Registered client {client_id}");
        self.clients.insert(client_id, adapter);
        Ok(())
    }

    /// Registers a default execution client for fallback routing.
    pub fn register_default_client(&mut self, client: Box<dyn ExecutionClient>) {
        let client_id = client.client_id();
        let target_required = client.requires_netting_reduction_target();
        let streams = client.execution_stream_check();
        let check = client.order_release_check();
        let adapter = ExecutionClientAdapter::new(client);
        {
            let mut cache = self.cache.borrow_mut();
            cache.add_client_account(client_id, adapter.account_id);
            cache.set_netting_reduction_required(client_id, target_required);
            cache.set_execution_stream_check(client_id, streams);
            cache.set_order_release_check(client_id, check);
            cache.add_client_execution_settings(client_id, adapter.venue, adapter.oms_type);
            cache.set_default_client(client_id);
        }

        self.clients.insert(client_id, adapter);
        self.default_client_id = Some(client_id);
        log::debug!("Registered default client {client_id}");
    }

    /// Marks an already-registered client as the default for fallback routing.
    ///
    /// # Errors
    ///
    /// Returns an error if no client is registered with the given ID, or a default
    /// client has already been set.
    pub fn set_default_client(&mut self, client_id: ClientId) -> anyhow::Result<()> {
        if self.default_client_id.is_some() {
            anyhow::bail!("default client already registered");
        }

        if !self.clients.contains_key(&client_id) {
            anyhow::bail!("No client registered with ID {client_id}");
        }

        self.cache.borrow_mut().set_default_client(client_id);
        self.default_client_id = Some(client_id);
        log::debug!("Set client {client_id} as default");
        Ok(())
    }

    #[must_use]
    /// Returns a reference to the execution client registered with the given ID.
    pub fn get_client(&self, client_id: &ClientId) -> Option<&dyn ExecutionClient> {
        self.clients.get(client_id).map(|a| a.client.as_ref())
    }

    #[must_use]
    /// Returns a mutable reference to the execution client adapter registered with the given ID.
    pub fn get_client_adapter_mut(
        &mut self,
        client_id: &ClientId,
    ) -> Option<&mut ExecutionClientAdapter> {
        self.clients.get_mut(client_id)
    }

    /// Generates mass status for the given client.
    ///
    /// # Errors
    ///
    /// Returns an error if the client is not found or mass status generation fails.
    pub async fn generate_mass_status(
        &mut self,
        client_id: &ClientId,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        if let Some(client) = self.get_client_adapter_mut(client_id) {
            client.generate_mass_status(lookback_mins).await
        } else {
            anyhow::bail!("Client {client_id} not found")
        }
    }

    /// Registers an external order with the execution client for tracking.
    ///
    /// This is called after reconciliation creates an external order, allowing the
    /// execution client to track it for subsequent events (e.g., cancellations).
    pub fn register_external_order(
        &self,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        ts_init: UnixNanos,
    ) {
        if let Some(client) = self.resolve_client_for_order(client_order_id, instrument_id.venue) {
            client.register_external_order(
                client_order_id,
                venue_order_id,
                instrument_id,
                strategy_id,
                ts_init,
            );
        }
    }

    // Prefer cached origin over venue routing so tracking lands on the originating client
    fn resolve_client_for_order(
        &self,
        client_order_id: ClientOrderId,
        venue: Venue,
    ) -> Option<&ExecutionClientAdapter> {
        self.cache
            .borrow()
            .client_id(&client_order_id)
            .copied()
            .or_else(|| self.routing_map.get(&venue).copied())
            .or(self.default_client_id)
            .and_then(|client_id| self.clients.get(&client_id))
    }

    #[must_use]
    /// Returns all registered execution client IDs.
    pub fn client_ids(&self) -> Vec<ClientId> {
        self.clients.keys().copied().collect()
    }

    #[must_use]
    /// Returns mutable access to all registered execution clients.
    pub fn get_clients_mut(&mut self) -> Vec<&mut ExecutionClientAdapter> {
        self.clients.values_mut().collect()
    }

    /// Check the live execution fact durability contract before connecting clients.
    ///
    /// # Errors
    /// Returns an error if it encounters live fact-gated clients without a synchronous durable
    /// backing. In-memory simulation remains available outside live startup.
    pub fn validate_live_execution_fact_backing(&self) -> anyhow::Result<()> {
        if let Some(client) = self
            .clients
            .values()
            .find(|client| client.requires_durable_execution_facts())
        {
            anyhow::ensure!(
                self.cache.borrow().supports_durable_execution_facts(),
                "execution client {} requires a durable execution fact backing",
                client.client.client_id(),
            );
        }
        Ok(())
    }

    /// Returns all registered execution clients.
    #[must_use]
    pub fn get_all_clients(&self) -> Vec<&dyn ExecutionClient> {
        self.clients.values().map(|a| a.client.as_ref()).collect()
    }

    #[must_use]
    /// Returns execution clients that would handle the given orders.
    ///
    /// This method first attempts to resolve each order's originating client from the cache,
    /// then falls back to venue routing for any orders without a cached client.
    pub fn get_clients_for_orders(&self, orders: &[OrderAny]) -> Vec<&dyn ExecutionClient> {
        let mut client_ids: IndexSet<ClientId> = IndexSet::new();
        let mut venues: IndexSet<Venue> = IndexSet::new();

        let cache = self.cache.borrow();
        for order in orders {
            if let Some(client_id) = cache.client_id(&order.client_order_id()) {
                client_ids.insert(*client_id);
            } else {
                venues.insert(order.instrument_id().venue);
            }
        }
        drop(cache);

        let mut clients: Vec<&dyn ExecutionClient> = Vec::new();

        // Add clients for cached client IDs (orders go back to originating client)
        for client_id in &client_ids {
            if let Some(adapter) = self.clients.get(client_id)
                && !clients.iter().any(|c| c.client_id() == adapter.client_id)
            {
                clients.push(adapter.client.as_ref());
            }
        }

        // Add clients for venue routing (for orders not in cache)
        for venue in &venues {
            let resolved_id = self
                .routing_map
                .get(venue)
                .copied()
                .or(self.default_client_id);

            if let Some(adapter) = resolved_id.and_then(|id| self.clients.get(&id))
                && !clients.iter().any(|c| c.client_id() == adapter.client_id)
            {
                clients.push(adapter.client.as_ref());
            }
        }

        clients
    }

    /// Sets routing for a specific venue to a given client ID.
    ///
    /// # Errors
    ///
    /// Returns an error if the client ID is not registered or the venue already
    /// routes to a different client.
    pub fn register_venue_routing(
        &mut self,
        client_id: ClientId,
        venue: Venue,
    ) -> anyhow::Result<()> {
        if !self.clients.contains_key(&client_id) {
            anyhow::bail!("No client registered with ID {client_id}");
        }

        if let Some(existing_client_id) = self.routing_map.get(&venue)
            && *existing_client_id != client_id
        {
            anyhow::bail!(
                "Venue {venue} already routed to {existing_client_id}, \
                 cannot re-route to {client_id}"
            );
        }

        self.cache.borrow_mut().add_client_route(client_id, venue);
        self.routing_map.insert(venue, client_id);
        log::info!("Set client {client_id} routing for {venue}");
        Ok(())
    }

    /// Registers the OMS (Order Management System) type for a strategy.
    ///
    /// If an OMS type is already registered for this strategy, it will be overridden.
    pub fn register_oms_type(&mut self, strategy_id: StrategyId, oms_type: OmsType) {
        self.cache
            .borrow_mut()
            .set_strategy_oms_type(strategy_id, oms_type);
        log::info!("Registered OMS::{oms_type:?} for {strategy_id}");
    }

    /// Registers external order claims for a strategy.
    ///
    /// Venue-sourced external orders, fills, and materialized reconciliation activity for matching
    /// instruments will be associated with the strategy.
    ///
    /// This operation is atomic: either all instruments are registered or none are.
    ///
    /// # Errors
    ///
    /// Returns an error if any instrument already has a registered claim.
    pub fn register_external_order_claims(
        &mut self,
        strategy_id: StrategyId,
        instrument_ids: &HashSet<InstrumentId>,
    ) -> anyhow::Result<()> {
        let instrument_ids: Vec<_> = instrument_ids.iter().copied().collect();
        self.cache
            .borrow_mut()
            .register_external_order_claims(strategy_id, &instrument_ids)?;

        if !instrument_ids.is_empty() {
            log::info!("Registered external order claims for {strategy_id}: {instrument_ids:?}");
        }

        Ok(())
    }

    /// Deregisters all external order claims owned by `strategy_id`.
    ///
    /// # Panics
    ///
    /// Panics if the shared cache is already borrowed.
    pub fn deregister_external_order_claims(&mut self, strategy_id: StrategyId) {
        self.cache
            .borrow_mut()
            .set_external_order_claims(strategy_id, &[])
            .expect("clearing external order claims cannot fail");
    }

    /// # Errors
    ///
    /// Returns an error if no client is registered with the given ID.
    pub fn deregister_client(&mut self, client_id: ClientId) -> anyhow::Result<()> {
        if self.clients.shift_remove(&client_id).is_some() {
            {
                let mut cache = self.cache.borrow_mut();
                cache.remove_client_account(&client_id);
                cache.remove_client_routes(&client_id);
            }

            if self.default_client_id == Some(client_id) {
                self.default_client_id = None;
            }

            // Remove from routing map if present
            self.routing_map
                .retain(|_, mapped_id| mapped_id != &client_id);
            log::info!("Deregistered client {client_id}");
            Ok(())
        } else {
            anyhow::bail!("No client registered with ID {client_id}")
        }
    }

    /// Connects all registered execution clients concurrently.
    ///
    /// Successful clients remain connected if another client fails.
    /// Logs identify failed clients without provider error text, which can contain credentials.
    ///
    /// # Errors
    ///
    /// Returns an error if any client fails to connect, listing failed client IDs without provider
    /// error text.
    pub async fn connect(&mut self) -> anyhow::Result<()> {
        self.connection_failures.clear();
        let failures = &RefCell::new(&mut self.connection_failures);

        let futures = self.clients.values_mut().map(|client| async move {
            let client_id = client.client_id;
            let result = client
                .connect()
                .await
                .inspect_err(|_| failures.borrow_mut().push(client_id));
            (client_id, result)
        });

        let results = join_all(futures).await;
        let mut failed_clients = Vec::new();

        for (client_id, result) in results {
            if let Err(e) = result {
                let description = ClientConnectionIssue::describe_failure(client_id, &e);
                log::error!("Failed to connect execution client {description}: connection failed");
                failed_clients.push(description);
            }
        }

        if failed_clients.is_empty() {
            Ok(())
        } else {
            anyhow::bail!(
                "Failed to connect execution clients: {}",
                failed_clients.join(", ")
            )
        }
    }

    /// Returns the failed client IDs from the most recent connection batch, including a batch
    /// that was cancelled before all attempts finished.
    #[must_use]
    pub fn client_connection_failures(&self) -> &[ClientId] {
        &self.connection_failures
    }

    /// Disconnects all registered execution clients concurrently.
    ///
    /// # Errors
    ///
    /// Returns an error if any client fails to disconnect.
    pub async fn disconnect(&mut self) -> anyhow::Result<()> {
        let futures: Vec<_> = self
            .get_clients_mut()
            .into_iter()
            .map(|client| async move {
                let client_id = client.client_id;
                (client_id, client.disconnect().await)
            })
            .collect();

        let results = join_all(futures).await;
        let failed_clients: Vec<_> = results
            .into_iter()
            .filter_map(|(client_id, result)| result.err().map(|_| client_id.to_string()))
            .collect();

        if failed_clients.is_empty() {
            Ok(())
        } else {
            anyhow::bail!(
                "Failed to disconnect execution clients: {}",
                failed_clients.join(", ")
            )
        }
    }

    /// Sets the `manage_own_order_books` configuration option.
    pub fn set_manage_own_order_books(&mut self, value: bool) {
        self.config.manage_own_order_books = value;
    }

    /// Starts the position snapshot timer if configured.
    #[expect(
        clippy::missing_panics_doc,
        reason = "timer registration is not expected to fail"
    )]
    pub fn start_snapshot_timer(&mut self) {
        if let Some(interval_secs) = self
            .config
            .snapshot_positions_interval_secs
            .filter(|&secs| secs > 0.0)
            && !self
                .clock
                .borrow()
                .timer_names()
                .contains(&TIMER_SNAPSHOT_POSITIONS)
        {
            let interval_ns = match secs_to_nanos(interval_secs) {
                Ok(ns) => ns,
                Err(e) => {
                    log::error!("Cannot start position snapshots timer: {e}");
                    return;
                }
            };
            let clock = self.clock.clone();
            let cache = self.cache.clone();
            let debug = self.config.debug;

            let callback_fn: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_event| {
                Self::snapshot_open_positions(&clock, &cache, debug);
            });
            let callback = TimeEventCallback::from(callback_fn);

            log::info!("Starting position snapshots timer at {interval_secs} second intervals");
            self.clock
                .borrow_mut()
                .set_timer_ns(
                    TIMER_SNAPSHOT_POSITIONS,
                    DurationNanos::new(interval_ns),
                    None,
                    None,
                    Some(callback),
                    None,
                    None,
                )
                .expect("Failed to set position snapshots timer");
        }
    }

    /// Stops the position snapshot timer if running.
    pub fn stop_snapshot_timer(&mut self) {
        self.cancel_timer_if_registered(TIMER_SNAPSHOT_POSITIONS, "position snapshots");
    }

    /// Starts the purge timers if configured.
    pub fn start_purge_timers(&mut self) {
        self.start_purge_timer(
            TIMER_PURGE_CLOSED_ORDERS,
            "purge_closed_orders_interval_mins",
            "purge closed orders",
            self.config.purge_closed_orders_interval_mins,
            self.config.purge_closed_orders_buffer_mins,
            Cache::purge_closed_orders,
        );
        self.start_purge_timer(
            TIMER_PURGE_CLOSED_POSITIONS,
            "purge_closed_positions_interval_mins",
            "purge closed positions",
            self.config.purge_closed_positions_interval_mins,
            self.config.purge_closed_positions_buffer_mins,
            Cache::purge_closed_positions,
        );
        self.start_purge_timer(
            TIMER_PURGE_ACCOUNT_EVENTS,
            "purge_account_events_interval_mins",
            "purge account events",
            self.config.purge_account_events_interval_mins,
            self.config.purge_account_events_lookback_mins,
            Cache::purge_account_events,
        );
    }

    fn start_purge_timer(
        &self,
        name: &'static str,
        field: &str,
        description: &str,
        interval_mins: Option<u32>,
        buffer_mins: Option<u32>,
        purge: fn(&mut Cache, UnixNanos, u64, bool) -> anyhow::Result<()>,
    ) {
        let Some(interval_mins) = interval_mins.filter(|&mins| mins > 0) else {
            return;
        };

        if self.clock.borrow().timer_names().contains(&name) {
            return;
        }

        let Ok(interval_ns) = DurationNanos::try_from_mins(u64::from(interval_mins)) else {
            log::error!(
                "Invalid {field} {interval_mins}: minutes to nanoseconds conversion overflow"
            );
            return;
        };

        let buffer_secs = mins_to_secs(u64::from(buffer_mins.unwrap_or(0)));
        let purge_from_database = self.config.purge_from_database;
        let cache = self.cache.clone();
        let clock = self.clock.clone();
        let callback_fn: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_event| {
            let ts_now = clock.borrow().timestamp_ns();

            if let Err(e) = purge(
                &mut cache.borrow_mut(),
                ts_now,
                buffer_secs,
                purge_from_database,
            ) {
                log::error!("Failed to purge cached state for {name}: {e}");
            }
        });

        let callback = TimeEventCallback::from(callback_fn);
        log::info!("Starting {description} timer at {interval_mins} minute intervals");

        if let Err(e) = self.clock.borrow_mut().set_timer_ns(
            name,
            interval_ns,
            None,
            None,
            Some(callback),
            None,
            None,
        ) {
            log::error!("Failed to set {name} timer: {e}");
        }
    }

    /// Stops the purge timers if running.
    pub fn stop_purge_timers(&mut self) {
        for (name, description) in [
            (TIMER_PURGE_CLOSED_ORDERS, "purge closed orders"),
            (TIMER_PURGE_CLOSED_POSITIONS, "purge closed positions"),
            (TIMER_PURGE_ACCOUNT_EVENTS, "purge account events"),
        ] {
            self.cancel_timer_if_registered(name, description);
        }
    }

    fn cancel_timer_if_registered(&self, name: &str, description: &str) {
        let timer_registered = self.clock.borrow().timer_names().contains(&name);
        if timer_registered {
            log::info!("Canceling {description} timer");
            self.clock.borrow_mut().cancel_timer(name);
        }
    }

    /// Creates snapshots of all open positions.
    pub fn snapshot_open_position_states(&self) {
        Self::snapshot_open_positions(&self.clock, &self.cache, self.config.debug);
    }

    fn snapshot_open_positions(
        clock: &Rc<RefCell<dyn Clock>>,
        cache: &Rc<RefCell<Cache>>,
        debug: bool,
    ) {
        let positions: Vec<Position> = cache
            .borrow()
            .positions_open(None, None, None, None, None)
            .into_iter()
            .map(|p| p.cloned())
            .collect();

        for position in positions {
            Self::publish_position_state_snapshot(clock, cache, debug, &position, true);
        }
    }

    #[expect(clippy::await_holding_refcell_ref)]
    /// Loads persistent state into cache and rebuilds indices.
    ///
    /// When `manage_own_order_books` is enabled, clears and rebuilds own order books from
    /// eligible non-closed restored orders.
    ///
    /// # Errors
    ///
    /// Returns an error if any cache operation fails.
    pub async fn load_cache(&mut self) -> anyhow::Result<()> {
        let ts = SystemTime::now(); // dst-ok: init-time log timing, not on DST state path

        self.cache.borrow_mut().reload().await?;

        let (checkpoint, deltas) = {
            let cache = self.cache.borrow();
            (
                cache.load_execution_fact_checkpoint()?,
                cache.load_execution_fact_deltas()?,
            )
        };
        let mut restored = execution_facts::ExecutionFactIndex::default();
        restored.restore(checkpoint.unwrap_or_default())?;

        for (client_id, fact) in deltas {
            // Restoration only reads canonical durable state; no write-back
            // until an actual execution is admitted or retried.
            restored.admit_with(
                &ExecutionFactBatch {
                    client_id,
                    facts: vec![fact],
                },
                |_| Ok(()),
            )?;
        }
        self.execution_facts = restored;

        // Snapshot before iterating: `get_or_init_own_order_book` re-enters `self.cache.borrow_mut()`.
        let own_book_entries: Vec<(InstrumentId, OwnBookOrder)> = {
            let mut cache = self.cache.borrow_mut();
            cache.build_index();
            let _ = cache.check_integrity();
            if self.config.manage_own_order_books {
                cache.clear_own_order_books();
                cache
                    .orders(None, None, None, None, None)
                    .into_iter()
                    .filter(|o| {
                        !o.is_closed()
                            && !o.leaves_qty().is_zero()
                            && should_handle_own_book_order(o)
                    })
                    .map(|o| (o.instrument_id(), o.to_own_book_order()))
                    .collect()
            } else {
                Vec::new()
            }
        };

        for (instrument_id, own_order) in own_book_entries {
            let mut own_book = self.get_or_init_own_order_book(&instrument_id);
            own_book.add(own_order);
        }

        self.set_position_id_counts();

        log::info!(
            "Loaded cache in {}ms",
            SystemTime::now() // dst-ok: init-time log timing, not on DST state path
                .duration_since(ts)
                .map_err(|e| anyhow::anyhow!("Failed to calculate duration: {e}"))?
                .as_millis()
        );

        Ok(())
    }

    /// Flushes the cache database, permanently removing the data the backing owns.
    ///
    /// # Errors
    ///
    /// Returns an error if flushing the database fails.
    pub fn flush_db(&self) -> anyhow::Result<()> {
        self.cache.borrow_mut().flush_db()
    }

    /// Reconciles an execution report.
    pub fn reconcile_execution_report(&mut self, report: &ExecutionReport) {
        ReportReconciler::without_snapshot(self).reconcile(report);
    }

    /// Publish confirmed observations and reconcile final-fee executions for
    /// already accepted native orders. Nonfinal fees may add exposure to a
    /// supported position without recording an estimated commission.
    ///
    /// # Errors
    /// Returns an error if it encounters an unregistered source, foreign account, or invalid
    /// batch.
    pub fn observe_execution_facts(&mut self, batch: &ExecutionFactBatch) -> anyhow::Result<()> {
        self.admit_execution_facts(batch)?;

        // Retry authoritative observations even if the observation index has
        // seen them: the order or instrument might not have been ready earlier.
        // Native order trade IDs, not the observation index, guard application.
        for observed in &batch.facts {
            let Some(fact) = self
                .execution_facts
                .authoritative(batch.client_id, observed)
                .cloned()
            else {
                continue;
            };
            self.apply_retained_execution_fact(batch.client_id, &fact);
        }
        Ok(())
    }

    fn admit_execution_facts(&mut self, batch: &ExecutionFactBatch) -> anyhow::Result<()> {
        batch.validate()?;
        let client = self
            .clients
            .get(&batch.client_id)
            .ok_or_else(|| anyhow::anyhow!("execution fact source is not registered"))?;
        for fact in &batch.facts {
            anyhow::ensure!(
                client.account_id == fact.account_id
                    && client.handles_order_venue(fact.instrument_id.venue),
                "execution fact outside registered client scope"
            );
        }
        let cache = &self.cache;
        let delta = self.execution_facts.admit_with(batch, |authoritative| {
            cache.borrow_mut().save_execution_fact_delta(authoritative)
        })?;

        if !delta.facts.is_empty() {
            msgbus::publish_any(EXECUTION_FACT_TOPIC.into(), &delta);
        }

        Ok(())
    }

    /// Inspect the financial projection of a retained fee correction without
    /// changing execution admission, order lifecycle, positions or balances.
    /// This does not authorize applying the correction, clearing quarantine,
    /// or routing the returned facts as ordinary observations.
    ///
    /// # Errors
    /// Returns an error if it encounters unregistered sources, foreign scopes, missing account
    /// receipts and batches inconsistent with independently retained execution facts.
    pub fn inspect_retained_execution_fee_correction(
        &self,
        records: &[ExecutionFeeCorrectionFact],
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        self.checked_fee_correction(records)
            .map(|(_, projected)| projected)
    }

    fn checked_fee_correction(
        &self,
        records: &[ExecutionFeeCorrectionFact],
    ) -> anyhow::Result<(&ExecutionClientAdapter, Vec<ExecutionFillFact>)> {
        let first = records
            .first()
            .ok_or_else(|| anyhow::anyhow!("empty retained fee correction"))?;
        let client = self
            .clients
            .get(&first.client_id)
            .ok_or_else(|| anyhow::anyhow!("unregistered correction execution source"))?;
        anyhow::ensure!(
            records
                .iter()
                .all(|record| record.client_id == first.client_id
                    && record.original.account_id == client.account_id
                    && client.handles_order_venue(record.original.instrument_id.venue)),
            "retained fee correction outside registered client scope"
        );
        let cache = self
            .cache
            .try_borrow()
            .map_err(|_| anyhow::anyhow!("fee correction cache is busy"))?;
        let account = cache
            .account_ref(&client.account_id)
            .ok_or_else(|| anyhow::anyhow!("missing retained fee correction account"))?;
        let projected = self
            .execution_facts
            .inspect_fee_correction(&account, records)?;
        Ok((client, projected))
    }

    /// Verify local receipts and original executions before refreshing the
    /// broker proof. A client may retain evidence during the refresh. Recheck
    /// account state after the await before returning the financial projection.
    /// No fees are posted and trading remains subject to reconciliation.
    ///
    /// # Errors
    /// Returns an error if it encounters missing or inconsistent broker proof and financial
    /// records.
    pub async fn verify_refreshed_execution_fee_correction(
        &self,
        records: &[ExecutionFeeCorrectionFact],
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        let (client, _) = self.checked_fee_correction(records)?;
        let draft = client
            .refresh_retained_execution_fee_correction()
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing independently refreshed broker correction"))?;
        ExecutionFeeCorrectionFact::verify_draft_batch(&draft, records)?;
        self.inspect_retained_execution_fee_correction(records)
    }

    /// Returns execution clients with retained broker observations requiring
    /// startup reconciliation, including observations with nonfinal fees.
    #[must_use]
    pub fn retained_execution_fact_sources(&self) -> HashSet<ClientId> {
        self.execution_facts.source_ids()
    }

    /// Verify the refreshed retained-order journal of a registered client.
    /// This check does not establish complete account coverage or permit trading.
    ///
    /// # Errors
    /// Returns an error if it encounters missing, conflicting or out-of-scope execution
    /// observations.
    pub fn verify_retained_execution_source(
        &self,
        client_id: ClientId,
        facts: &[ExecutionFillFact],
    ) -> anyhow::Result<()> {
        let client = self.clients.get(&client_id).ok_or_else(|| {
            anyhow::anyhow!("execution fact source {client_id} is not registered")
        })?;
        anyhow::ensure!(
            facts.iter().all(|fact| fact.account_id == client.account_id
                && client.handles_order_venue(fact.instrument_id.venue)),
            "retained execution journal outside source {client_id} scope"
        );
        self.execution_facts
            .verify_retained_source(client_id, facts)
    }

    /// Recover missing venue acceptance for explicitly owned submitted orders.
    /// Initialized and locally released orders require their original journaled submission.
    /// Order reports and executions must describe the same broker cut.
    /// A changed venue ID requires a confirmed replacement chain from the client.
    /// No new orders or inferred fills are admitted here.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent order identity, cumulative quantity, source
    /// ownership or a failed native acceptance transition.
    pub fn recover_retained_order_acceptance(
        &mut self,
        client_id: ClientId,
        reports: &[OrderStatusReport],
        facts: &[ExecutionFillFact],
    ) -> anyhow::Result<()> {
        self.verify_retained_execution_source(client_id, facts)?;
        let client = self
            .clients
            .get(&client_id)
            .ok_or_else(|| anyhow::anyhow!("unknown retained order source {client_id}"))?;
        let ts_now = self.clock.borrow().timestamp_ns();
        let mut planned = Vec::new();
        {
            let cache = self.cache.borrow();
            let mut by_order = HashMap::with_capacity(reports.len());
            let mut by_venue = HashSet::with_capacity(reports.len());
            for report in reports {
                let id = report.client_order_id.ok_or_else(|| {
                    anyhow::anyhow!("retained order report missing client identity")
                })?;
                anyhow::ensure!(
                    by_order.insert(id, report).is_none() && by_venue.insert(report.venue_order_id),
                    "duplicate retained order identity"
                );
                let order = cache
                    .order(&id)
                    .ok_or_else(|| anyhow::anyhow!("missing native retained order {id}"))?;
                let mut submitted;
                let order = if order.status() == OrderStatus::Released
                    || order.status() == OrderStatus::Initialized
                {
                    let (cause, retained) = match order.last_event() {
                        OrderEventAny::Released(release) => (
                            release.event_id,
                            client.client.retained_release_submission(report)?,
                        ),
                        OrderEventAny::Initialized(init)
                            if order.events_ref().len() == 1
                                && order.contingency_type().is_none()
                                && order.parent_order_id().is_none()
                                && order.linked_order_ids().is_none_or(<[_]>::is_empty) =>
                        {
                            (
                                init.event_id,
                                if order.order_list_id().is_some() {
                                    client.client.retained_list_submission(&order, report)?
                                } else {
                                    client.client.retained_direct_submission(&order, report)?
                                },
                            )
                        }
                        OrderEventAny::Initialized(init)
                            if order.events_ref().len() == 1
                                && order.contingency_type() == Some(ContingencyType::Oto)
                                && order.order_list_id().is_some()
                                && order.parent_order_id().is_none()
                                && order.exec_algorithm_id().is_none()
                                && matches!(order.linked_order_ids(), Some([a,b])
                                    if a != b && *a != id && *b != id) =>
                        {
                            (
                                init.event_id,
                                client.client.retained_oto_submission(&order, report)?,
                            )
                        }
                        _ => anyhow::bail!("missing local submission source for {id}"),
                    };
                    let submission = retained
                        .ok_or_else(|| anyhow::anyhow!("missing retained submission for {id}"))?;
                    anyhow::ensure!(
                        order.account_id().is_none()
                            && order.venue_order_id().is_none()
                            && order.filled_qty().is_zero()
                            && order.emulation_trigger().is_none()
                            && submission.causation_id == Some(cause)
                            && submission.trader_id == order.trader_id()
                            && submission.strategy_id == order.strategy_id()
                            && submission.instrument_id == order.instrument_id()
                            && submission.client_order_id == id
                            && submission.account_id == report.account_id
                            && submission.ts_event >= order.ts_last()
                            && submission.ts_event <= report.ts_init
                            && submission
                                .ts_event
                                .as_u64()
                                .saturating_sub(report.ts_accepted.as_u64())
                                <= client.client.order_clock_lag_tolerance_ns(),
                        "invalid retained submission for {id}"
                    );
                    let event = OrderEventAny::Submitted(submission);
                    submitted = order.cloned();
                    submitted.apply(event.clone())?;
                    planned.push((id, event, OrderStatus::Submitted));
                    &submitted
                } else {
                    &*order
                };
                // A restart may precede the first acceptance in the native cache
                // even though the broker has confirmed multiple replacements.
                let mut accepted;
                let order = if order.status() == OrderStatus::Submitted
                    && let Some(first) =
                        client.client.retained_original_acceptance(order, report)?
                {
                    anyhow::ensure!(
                        first.reconciliation
                            && first.trader_id == order.trader_id()
                            && first.strategy_id == order.strategy_id()
                            && first.client_order_id == id
                            && first.instrument_id == order.instrument_id()
                            && first.account_id == report.account_id
                            && order.account_id() == Some(first.account_id)
                            && order.venue_order_id().is_none()
                            && first.ts_event >= order.ts_last()
                            && first.ts_event <= first.ts_init
                            && first.ts_event <= report.ts_init
                            && by_venue.insert(first.venue_order_id)
                            && cache
                                .client_order_id(&first.venue_order_id)
                                .is_none_or(|owner| *owner == id),
                        "invalid retained original acceptance for {id}"
                    );
                    accepted = order.clone();
                    let event = OrderEventAny::Accepted(first);
                    accepted.apply(event.clone())?;
                    planned.push((id, event, OrderStatus::Accepted));
                    &accepted
                } else {
                    order
                };
                let restored;
                let order = if let Some(venue) = order.venue_order_id()
                    && venue != report.venue_order_id
                {
                    anyhow::ensure!(
                        cache.client_id(&id) == Some(&client_id)
                            && client.account_id == report.account_id
                            && client.handles_order_venue(report.instrument_id.venue)
                            && order.account_id() == Some(report.account_id)
                            && order.instrument_id() == report.instrument_id
                            && order.order_type() == OrderType::Limit
                            && order.filled_qty().is_zero()
                            && matches!(
                                order.status(),
                                OrderStatus::Accepted | OrderStatus::PendingUpdate
                            ),
                        "invalid retained replacement target {id}"
                    );
                    let updates = client.client.retained_order_updates(order, report)?;
                    restored = project_retained_updates(&cache, order, report, &updates)?;
                    for update in updates {
                        if let Some(alias) = update.venue_order_id
                            && alias != report.venue_order_id
                        {
                            anyhow::ensure!(
                                by_venue.insert(alias),
                                "duplicate retained replacement venue"
                            );
                        }
                        planned.push((id, OrderEventAny::Updated(update), OrderStatus::Accepted));
                    }
                    &restored
                } else {
                    order
                };
                anyhow::ensure!(
                    client.account_id == report.account_id
                        && client.handles_order_venue(report.instrument_id.venue)
                        && cache.client_id(&id) == Some(&client_id)
                        && order.account_id() == Some(report.account_id)
                        && order.instrument_id() == report.instrument_id
                        && Some(order.order_side()) == report.order_side
                        && order.order_type() == report.order_type
                        && order.time_in_force() == report.time_in_force
                        && order.quantity() == report.quantity
                        && order.price() == report.price
                        && order.filled_qty() <= report.filled_qty
                        && report.filled_qty <= report.quantity
                        && order
                            .venue_order_id()
                            .is_none_or(|venue| venue == report.venue_order_id)
                        && cache
                            .client_order_id(&report.venue_order_id)
                            .is_none_or(|owner| *owner == id),
                    "retained order {id} conflicts with native identity"
                );
                anyhow::ensure!(
                    report.ts_accepted <= report.ts_last && report.ts_last <= report.ts_init,
                    "invalid retained order report clocks for {id}"
                );
                anyhow::ensure!(
                    matches!(
                        report.order_status,
                        OrderStatus::Accepted
                            | OrderStatus::PartiallyFilled
                            | OrderStatus::Filled
                            | OrderStatus::Canceled
                            | OrderStatus::Rejected
                    ),
                    "unsupported retained broker lifecycle for {id}"
                );
                let valid_quantity = match report.order_status {
                    OrderStatus::Accepted | OrderStatus::Rejected => report.filled_qty.is_zero(),
                    OrderStatus::PartiallyFilled => {
                        report.filled_qty.non_zero() && report.filled_qty < report.quantity
                    }
                    OrderStatus::Filled => report.filled_qty == report.quantity,
                    OrderStatus::Canceled => report.filled_qty < report.quantity,
                    _ => false,
                };
                anyhow::ensure!(
                    report.quantity.non_zero() && valid_quantity,
                    "retained broker status and filled quantity disagree for {id}"
                );
                anyhow::ensure!(
                    !order.is_closed()
                        || (order.status() == report.order_status
                            && order.filled_qty() == report.filled_qty),
                    "closed native order {id} conflicts with retained broker lifecycle"
                );

                if let Some(event) = interrupted_cancel_denial(order, report, ts_now, |command| {
                    client
                        .client
                        .retained_cancel_undispatched(order, report, command)
                })? {
                    planned.push((id, event, report.order_status));
                }

                if order.status() == OrderStatus::PendingUpdate
                    && report.order_status == OrderStatus::Accepted
                    && order.order_type() == OrderType::Limit
                    && order.filled_qty().is_zero()
                    && order.venue_order_id() == Some(report.venue_order_id)
                    && let OrderEventAny::PendingUpdate(marker) = order.last_event()
                    && marker.account_id == Some(report.account_id)
                    && marker.venue_order_id == Some(report.venue_order_id)
                    && let Some(command_id) = marker.causation_id
                    && order.has_pending_command(OrderStatus::PendingUpdate, command_id)
                    && client
                        .client
                        .retained_modify_undispatched(order, report, command_id)?
                {
                    let denial = OrderModifyDenied::new(
                        order.trader_id(),
                        order.strategy_id(),
                        order.instrument_id(),
                        id,
                        "Modification interrupted before dispatch".into(),
                        UUID4::new(),
                        ts_now,
                        ts_now,
                        order.venue_order_id(),
                        order.account_id(),
                        Some(command_id),
                    );
                    let event = OrderEventAny::ModifyDenied(denial);
                    let mut trial = order.clone();
                    trial.apply(event.clone())?;
                    anyhow::ensure!(
                        trial.status() == OrderStatus::Accepted
                            && !trial.has_pending_update_command()
                            && !trial.has_pending_cancel_command(),
                        "ambiguous interrupted modification for {id}"
                    );
                    planned.push((id, event, OrderStatus::Accepted));
                }

                if order.status() == OrderStatus::Submitted
                    && report.order_status != OrderStatus::Rejected
                {
                    let lag = order
                        .ts_last()
                        .as_u64()
                        .saturating_sub(report.ts_accepted.as_u64());
                    anyhow::ensure!(
                        lag <= client.client.order_clock_lag_tolerance_ns(),
                        "broker acceptance predates native submission for {id}"
                    );
                    let event = OrderEventAny::Accepted(OrderAccepted::new(
                        order.trader_id(),
                        order.strategy_id(),
                        order.instrument_id(),
                        id,
                        report.venue_order_id,
                        report.account_id,
                        UUID4::new(),
                        report.ts_accepted.max(order.ts_last()),
                        ts_now,
                        true,
                        None,
                    ));
                    let mut trial = order.clone();
                    trial.apply(event.clone())?;
                    planned.push((id, event, OrderStatus::Accepted));
                } else if !order.is_closed() && report.order_status != OrderStatus::Rejected {
                    anyhow::ensure!(
                        order.venue_order_id() == Some(report.venue_order_id),
                        "native order {id} requires explicit submission recovery"
                    );
                }
            }

            let mut totals = HashMap::<ClientOrderId, Quantity>::new();

            for fact in facts {
                let id = fact.client_order_id.ok_or_else(|| {
                    anyhow::anyhow!("retained execution missing explicit order identity")
                })?;
                let report = by_order.get(&id).ok_or_else(|| {
                    anyhow::anyhow!("retained execution {} missing order report", fact.trade_id)
                })?;
                anyhow::ensure!(
                    fact.account_id == report.account_id
                        && fact.instrument_id == report.instrument_id
                        && fact.venue_order_id == report.venue_order_id
                        && Some(fact.order_side) == report.order_side
                        && fact.ts_event >= report.ts_accepted
                        && fact.ts_event <= report.ts_last,
                    "retained execution {} outside its order report scope",
                    fact.trade_id
                );
                let total = totals
                    .entry(id)
                    .or_insert_with(|| Quantity::zero(report.filled_qty.precision));
                *total = total.checked_add(fact.last_qty).ok_or_else(|| {
                    anyhow::anyhow!("retained order {id} execution quantity overflow")
                })?;
            }

            for (id, report) in by_order {
                let total = totals
                    .get(&id)
                    .copied()
                    .unwrap_or_else(|| Quantity::zero(report.filled_qty.precision));
                anyhow::ensure!(
                    total == report.filled_qty,
                    "retained order {id} lacks complete execution quantity evidence"
                );
            }
        }

        for (id, event, expected_status) in planned {
            self.handle_event(&event);
            let cache = self.cache.borrow();
            let order = cache.order(&id).ok_or_else(|| {
                anyhow::anyhow!("native order {id} disappeared during acceptance recovery")
            })?;
            anyhow::ensure!(
                order.status() == expected_status
                    && order.events().into_iter().any(|applied| applied == &event),
                "retained acceptance was not applied for {id}"
            );
        }
        Ok(())
    }

    // A queued order write can fail independently of the position snapshot.
    // Reject contradictory evidence before batch admission, including partial
    // flip provenance, to avoid applying the same position transition twice.
    fn retained_position_fill(
        cache: &Cache,
        order: &OrderAny,
        fact: &ExecutionFillFact,
    ) -> anyhow::Result<Option<OrderFilled>> {
        use nautilus_model::reports::FillCommission;

        let id = order.client_order_id();
        let mut original = None;
        let mut opening = None;

        for position in cache.positions(
            None,
            Some(&fact.instrument_id),
            None,
            Some(&fact.account_id),
            None,
        ) {
            for fill in position.fill_fragments(id, fact.trade_id) {
                let slot = if original.is_none() {
                    &mut original
                } else {
                    &mut opening
                };
                anyhow::ensure!(
                    slot.is_none()
                        && fill.position_id == Some(position.id)
                        && position.trader_id == order.trader_id()
                        && position.strategy_id == order.strategy_id()
                        && fill.trader_id == order.trader_id()
                        && fill.strategy_id == order.strategy_id()
                        && fill.order_type == order.order_type()
                        && fill.account_id == fact.account_id
                        && fill.instrument_id == fact.instrument_id
                        && fill.venue_order_id == fact.venue_order_id
                        && fill.order_side == fact.order_side
                        && fill.last_px == fact.last_px
                        && fill.ts_event == fact.ts_event
                        && fill.liquidity_side == fact.liquidity_side
                        && fill.currency == position.quote_currency
                        && !position.fill_voids.iter().any(|void| {
                            void.event.client_order_id == id && void.event.trade_id == fact.trade_id
                        })
                        && cache
                            .account(&fact.account_id)
                            .is_some_and(|account| !account.calculated_account_state()),
                    "conflicting position evidence for missing order execution {}",
                    fact.trade_id
                );
                *slot = Some((position.id, fill.clone()));
            }
        }

        // A reconciled root points to a report. Only a link to the other
        // fragment identifies an opening, regardless of cache iteration order.
        if let (Some((_, first)), Some((_, second))) = (&original, &opening)
            && first.causation_id == Some(second.event_id)
        {
            std::mem::swap(&mut original, &mut opening);
        }
        let Some((source_id, mut source)) = original else {
            return Ok(None);
        };
        let FillCommission::Final(fee) = fact.commission else {
            anyhow::bail!("missing final commission for {}", fact.trade_id);
        };

        if let Some((destination_id, second)) = opening {
            Self::validate_retained_flip(cache, source_id, destination_id, &source, &second)?;
            let closing = source.clone();
            source.last_qty = fact.last_qty;
            source.commission = Some(fee);
            // Recompute the native split, including fee truncation and the
            // opening remainder. Matching totals alone cannot prove allocation.
            anyhow::ensure!(
                source.split_for_position_flip(
                    closing.last_qty,
                    Some(destination_id),
                    second.event_id
                )? == (closing, second),
                "conflicting flip allocation for {}",
                fact.trade_id
            );
        } else {
            anyhow::ensure!(
                is_retained_execution_root(&source)
                    && cache.position_id(&id) == Some(&source_id)
                    && source.last_qty == fact.last_qty
                    && source.commission == Some(fee),
                "conflicting position evidence for missing order execution {}",
                fact.trade_id
            );
        }
        Ok(Some(source))
    }

    fn validate_retained_flip(
        cache: &Cache,
        source: PositionId,
        destination: PositionId,
        closing: &OrderFilled,
        opening: &OrderFilled,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            is_retained_execution_root(closing)
                && closing.event_id != opening.event_id
                && closing.causation_id != Some(opening.event_id)
                && opening.causation_id == Some(closing.event_id)
                && cache.position_id(&closing.client_order_id) == Some(&destination),
            "conflicting flip provenance for {}",
            closing.trade_id
        );
        let prior = cache
            .position(&source)
            .ok_or_else(|| anyhow::anyhow!("missing flip source"))?;

        if source == destination {
            anyhow::ensure!(
                cache.oms_type(&source) == Some(OmsType::Netting)
                    && prior.replay_events.windows(2).any(|pair| matches!(pair,
                        [PositionReplayEvent::Filled(first), PositionReplayEvent::Filled(second)]
                            if first == closing && second == opening))
                    && prior
                        .replay_closed_cycles()?
                        .iter()
                        .any(|cycle| cycle.events.last() == Some(closing)),
                "unverified netting flip for {}",
                closing.trade_id
            );
        } else {
            anyhow::ensure!(
                source.is_virtual()
                    && destination.is_virtual()
                    && cache.oms_type(&source) == Some(OmsType::Hedging)
                    && cache.oms_type(&destination) == Some(OmsType::Hedging)
                    && prior.is_closed()
                    && prior.events.last() == Some(closing)
                    && cache
                        .position(&destination)
                        .is_some_and(|next| next.events.first() == Some(opening)),
                "unverified hedging flip for {}",
                closing.trade_id
            );
        }
        Ok(())
    }

    /// Apply freshly verified journal facts to existing native orders only.
    ///
    /// The entire source is checked before any quantity is applied. Missing
    /// order acceptance, corrections and ownership conflicts require explicit
    /// lifecycle recovery rather than automatic order adoption. This operation
    /// does not prove complete account history or remove startup fences.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent journal coverage, native ownership,
    /// quantity or unresolved execution/commission evidence. Earlier valid fills may already have
    /// been applied if a later native application fails.
    pub fn recover_retained_execution_source(
        &mut self,
        client_id: ClientId,
        mut facts: Vec<ExecutionFillFact>,
    ) -> anyhow::Result<()> {
        use ExecutionFactApplicationState::{Applied, FeePending, Pending, Settled};
        use nautilus_model::reports::FillCommission;

        self.verify_retained_execution_source(client_id, &facts)?;
        let mut repairs = HashMap::new();
        {
            let cache = self.cache.borrow();
            let mut missing = HashMap::<ClientOrderId, Quantity>::new();

            for fact in &facts {
                let order_id = fact
                    .client_order_id
                    .or_else(|| cache.client_order_id(&fact.venue_order_id).copied())
                    .ok_or_else(|| {
                        anyhow::anyhow!("missing native recovery order for {}", fact.trade_id)
                    })?;
                let order = cache.order(&order_id).ok_or_else(|| {
                    anyhow::anyhow!("native recovery order {order_id} unavailable")
                })?;
                anyhow::ensure!(
                    cache.account(&fact.account_id).is_some()
                        && cache.instrument(&fact.instrument_id).is_some(),
                    "native recovery account or instrument unavailable for {}",
                    fact.trade_id
                );
                anyhow::ensure!(
                    cache.client_id(&order_id) == Some(&client_id)
                        && order.account_id() == Some(fact.account_id)
                        && order.instrument_id() == fact.instrument_id
                        && order.venue_order_id() == Some(fact.venue_order_id)
                        && order.order_side() == fact.order_side
                        && cache
                            .client_order_id(&fact.venue_order_id)
                            .is_none_or(|id| *id == order_id),
                    "native recovery order {order_id} has conflicting ownership or acceptance",
                );
                let mut existing = false;

                for event in order.events() {
                    match event {
                        OrderEventAny::Filled(fill) if fill.trade_id == fact.trade_id => {
                            anyhow::ensure!(
                                !existing
                                    && fill.account_id == fact.account_id
                                    && fill.instrument_id == fact.instrument_id
                                    && fill.client_order_id == order_id
                                    && fill.venue_order_id == fact.venue_order_id
                                    && fill.order_side == fact.order_side
                                    && fill.last_qty == fact.last_qty
                                    && fill.last_px == fact.last_px
                                    && fill.ts_event == fact.ts_event,
                                "native recovery trade {} conflicts with existing fill",
                                fact.trade_id
                            );

                            if let Some(fee) = fill.commission {
                                anyhow::ensure!(
                                    fact.commission == FillCommission::Final(fee),
                                    "native recovery trade {} has unverified commission",
                                    fact.trade_id
                                );
                            }
                            existing = true;
                        }
                        OrderEventAny::FillVoided(voided) if voided.trade_id == fact.trade_id => {
                            anyhow::bail!(
                                "native recovery trade {} was corrected; explicit recovery required",
                                fact.trade_id
                            );
                        }
                        _ => {}
                    }
                }

                if !existing {
                    anyhow::ensure!(
                        matches!(
                            order.status(),
                            OrderStatus::Accepted | OrderStatus::PartiallyFilled
                        ) || (order.status() == OrderStatus::PendingCancel
                            && matches!(fact.commission, FillCommission::Final(_))),
                        "native recovery order {order_id} cannot accept a missing execution"
                    );

                    if let Some(fill) = Self::retained_position_fill(&cache, &order, fact)? {
                        repairs.insert((fact.account_id, fact.instrument_id, fact.trade_id), fill);
                    }
                    let total = missing
                        .entry(order_id)
                        .or_insert_with(|| Quantity::zero(fact.last_qty.precision));
                    *total = total.checked_add(fact.last_qty).ok_or_else(|| {
                        anyhow::anyhow!("recovery order {order_id} quantity overflow")
                    })?;
                    anyhow::ensure!(
                        *total <= order.leaves_qty(),
                        "recovered executions exceed native leaves quantity for {order_id}"
                    );
                }
            }
        }

        self.restore_archived_equity_fills(client_id, &facts)?;

        // Stable ordering retains broker order for equal timestamps. The
        // full-source validation precedes all bounded observation batches.
        facts.sort_by_key(|fact| fact.ts_event);
        for chunk in facts.chunks(4096) {
            let batch = ExecutionFactBatch {
                client_id,
                facts: chunk.to_vec(),
            };
            self.admit_execution_facts(&batch)?;

            for fact in chunk {
                if let Some(fill) =
                    repairs.remove(&(fact.account_id, fact.instrument_id, fact.trade_id))
                {
                    // Reuse the persisted event ID and commission. Publishing a new
                    // fill here would apply the same trade to the position twice.
                    self.cache
                        .borrow_mut()
                        .update_order(&OrderEventAny::Filled(fill))?;
                }

                match self.execution_fact_application_state(client_id, fact) {
                    Settled => continue,
                    FeePending if !matches!(fact.commission, FillCommission::Final(_)) => continue,
                    Applied => anyhow::bail!(
                        "recovered execution {} has inconsistent position evidence",
                        fact.trade_id
                    ),
                    Pending | FeePending => self.apply_retained_execution_fact(client_id, fact),
                }
                // Do not apply a later execution after an unresolved earlier one.
                let state = self.execution_fact_application_state(client_id, fact);
                let consistent = match state {
                    Settled => true,
                    FeePending => !matches!(fact.commission, FillCommission::Final(_)),
                    Applied | Pending => false,
                };
                anyhow::ensure!(
                    consistent,
                    "recovered execution {} remains unresolved: {state:?}",
                    fact.trade_id
                );
            }
        }
        Ok(())
    }

    fn plan_undispatched_order(
        cache: &Cache,
        client: ClientId,
        list: Option<(&OrderAny, &dyn ExecutionClient)>,
        id: ClientOrderId,
        cause: UUID4,
        now: UnixNanos,
    ) -> anyhow::Result<Option<OrderEventAny>> {
        let mut order = cache.try_order_owned(&id)?;
        let first = list.map(|(head, _)| head);

        if let Some((head, source)) = list {
            let same = order.instrument_id() == head.instrument_id();
            anyhow::ensure!(
                order.trader_id() == head.trader_id()
                    && order.strategy_id() == head.strategy_id()
                    && order.instrument_id().venue == head.instrument_id().venue
                    && if same {
                        order.order_side() == head.order_side()
                    } else {
                        source.confirms_mixed_list_member(head, &order)?
                    },
                "undispatched order {id} conflicts with native identity"
            );
        }
        // A released order has two initializations. A receipt for either
        // initialization alone cannot establish that the release was unsent.
        let events = order.events_ref();
        let history = match events {
            [prior @ .., OrderEventAny::Denied(_)] => prior,
            _ => events,
        };
        let released = match history {
            [
                OrderEventAny::Initialized(original),
                updates @ ..,
                OrderEventAny::Initialized(transformed),
                OrderEventAny::Released(release),
            ] => {
                first.is_none()
                    && original.emulation_trigger.is_some()
                    && original.event_id != transformed.event_id
                    && original.event_id != cause
                    && transformed.event_id != cause
                    && release.event_id == cause
                    && release.client_order_id == id
                    && release.instrument_id == order.instrument_id()
                    && release.strategy_id == order.strategy_id()
                    && release.trader_id == order.trader_id()
                    && transformed.emulation_trigger.is_none()
                    && updates.iter().all(|event| {
                        matches!(
                            event,
                            OrderEventAny::Emulated(_)
                                | OrderEventAny::Updated(_)
                                | OrderEventAny::ModifyDenied(_)
                                | OrderEventAny::CancelDenied(_)
                        )
                    })
            }
            _ => false,
        };
        anyhow::ensure!(
            cache.client_id(&id) == Some(&client)
                && (released || order.init_id() == cause)
                && order.order_list_id() == first.and_then(Order::order_list_id)
                && order.init_event().order_list_id == order.order_list_id()
                && order.contingency_type().is_none()
                && order.parent_order_id().is_none()
                && order.linked_order_ids().is_none_or(<[_]>::is_empty)
                && order.emulation_trigger().is_none()
                && order.exec_algorithm_id().is_none()
                && order.account_id().is_none()
                && order.venue_order_id().is_none()
                && order.filled_qty().is_zero(),
            "undispatched order {id} conflicts with native identity"
        );

        if order.status() == OrderStatus::Denied
            && (events.len() == 2
                || released
                    && matches!(events.last(), Some(OrderEventAny::Denied(event)) if event.causation_id == Some(cause)))
        {
            return Ok(None);
        }
        anyhow::ensure!(
            (order.status() == OrderStatus::Initialized && events.len() == 1
                || order.status() == OrderStatus::Released && released)
                && order.ts_last() <= now,
            "undispatched order {id} has conflicting native events"
        );
        let denied = OrderDenied::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            id,
            if first.is_some() {
                "List interrupted before dispatch"
            } else if released {
                "Release interrupted before dispatch"
            } else {
                "Queue interrupted before dispatch"
            }
            .into(),
            UUID4::new(),
            now,
            now,
            Some(cause),
        );
        let event = OrderEventAny::Denied(denied);
        order.apply(event.clone())?;
        Ok(Some(event))
    }

    /// Finalize retained lifecycle reports after the actual executions have
    /// been applied and their financial evidence checked. A Filled status is
    /// never synthesized: only real fills may complete an order.
    ///
    /// # Errors
    /// Returns an error if it encounters unverified terminal quantities, ownership conflicts,
    /// unresolved fees, corrections or an unsupported native lifecycle transition.
    pub fn recover_retained_order_terminal(
        &mut self,
        client_id: ClientId,
        reports: &[OrderStatusReport],
    ) -> anyhow::Result<()> {
        use nautilus_model::{
            events::{OrderCanceled, OrderRejected},
            reports::FillCommission,
        };

        let client = self
            .clients
            .get(&client_id)
            .ok_or_else(|| anyhow::anyhow!("unknown retained order source {client_id}"))?;
        let ts_now = self.clock.borrow().timestamp_ns();
        let mut planned = Vec::new();
        // Preflight every report, including orders which have no fills.
        {
            let cache = self.cache.borrow();
            let mut by_order = HashMap::with_capacity(reports.len());
            let mut by_venue = HashSet::with_capacity(reports.len());
            for report in reports {
                let id = report.client_order_id.ok_or_else(|| {
                    anyhow::anyhow!("retained lifecycle report missing client identity")
                })?;
                anyhow::ensure!(
                    by_order.insert(id, report).is_none() && by_venue.insert(report.venue_order_id),
                    "duplicate retained lifecycle identity"
                );
            }

            let mut facts_by_order = HashMap::<ClientOrderId, Vec<_>>::new();

            for (source, fact) in self.execution_facts.recovery_rows() {
                if source != client_id {
                    continue;
                }
                let id = fact
                    .client_order_id
                    .ok_or_else(|| anyhow::anyhow!("retained execution lacks order identity"))?;
                anyhow::ensure!(
                    by_order.contains_key(&id),
                    "retained execution {} lacks lifecycle report",
                    fact.trade_id
                );
                facts_by_order.entry(id).or_default().push(fact);
            }

            let mut undispatched = HashSet::new();

            for (id, init) in client.client.retained_undispatched_orders()? {
                anyhow::ensure!(
                    !by_order.contains_key(&id)
                        && undispatched.insert(id)
                        && cache.order(&id).is_some_and(
                            |order| client.handles_order_venue(order.instrument_id().venue)
                        ),
                    "conflicting dispatch evidence for queued order {id}"
                );

                if let Some(event) =
                    Self::plan_undispatched_order(&cache, client_id, None, id, init, ts_now)?
                {
                    planned.push((id, OrderStatus::Denied, event));
                }
            }

            let mut local_lists = HashSet::new();

            for list in client.client.retained_undispatched_lists()? {
                let (head, _) = list
                    .members
                    .first()
                    .ok_or_else(|| anyhow::anyhow!("empty retained order list {}", list.id))?;
                let first = cache.try_order_owned(head)?;
                anyhow::ensure!(
                    local_lists.insert(list.id)
                        && first.order_list_id() == Some(list.id)
                        && client.handles_order_venue(first.instrument_id().venue),
                    "conflicting retained list identity {}",
                    list.id
                );

                // A persistent cache can restore the individual initialization
                // events without a separate OrderList object.
                if let Some(stored) = cache.order_list(&list.id) {
                    anyhow::ensure!(
                        stored.instrument_id == first.instrument_id()
                            && stored.strategy_id == first.strategy_id()
                            && stored
                                .client_order_ids
                                .iter()
                                .copied()
                                .eq(list.members.iter().map(|(id, _)| *id)),
                        "native list {} differs from retained membership",
                        list.id
                    );
                }

                for (id, init) in list.members {
                    anyhow::ensure!(
                        !by_order.contains_key(&id) && undispatched.insert(id),
                        "conflicting dispatch evidence for list order {id}"
                    );

                    if let Some(event) = Self::plan_undispatched_order(
                        &cache,
                        client_id,
                        Some((&first, client.client.as_ref())),
                        id,
                        init,
                        ts_now,
                    )? {
                        planned.push((id, OrderStatus::Denied, event));
                    }
                }
            }

            if !local_lists.is_empty() {
                for order in cache.orders(None, None, None, None, None) {
                    if order
                        .order_list_id()
                        .is_some_and(|id| local_lists.contains(&id))
                        && cache.client_id(&order.client_order_id()) == Some(&client_id)
                    {
                        anyhow::ensure!(
                            undispatched.contains(&order.client_order_id()),
                            "native order missing from retained list"
                        );
                    }
                }
            }

            for report in reports {
                let id = report.client_order_id.ok_or_else(|| {
                    anyhow::anyhow!("retained lifecycle report missing client identity")
                })?;
                let order = cache
                    .order(&id)
                    .ok_or_else(|| anyhow::anyhow!("native retained order {id} unavailable"))?;
                anyhow::ensure!(
                    client.account_id == report.account_id
                        && client.handles_order_venue(report.instrument_id.venue)
                        && cache.client_id(&id) == Some(&client_id)
                        && order.account_id() == Some(report.account_id)
                        && order.instrument_id() == report.instrument_id
                        && Some(order.order_side()) == report.order_side
                        && order.order_type() == report.order_type
                        && order.time_in_force() == report.time_in_force
                        && order.quantity() == report.quantity
                        && order.price() == report.price
                        && order.filled_qty() == report.filled_qty
                        && (order.venue_order_id() == Some(report.venue_order_id)
                            || report.order_status == OrderStatus::Rejected
                                && order.venue_order_id().is_none())
                        && cache
                            .client_order_id(&report.venue_order_id)
                            .is_none_or(|owner| *owner == id),
                    "retained lifecycle {id} conflicts with native identity or applied quantity"
                );

                anyhow::ensure!(
                    report.ts_accepted <= report.ts_last && report.ts_last <= report.ts_init,
                    "invalid retained lifecycle clocks for {id}"
                );
                let valid_quantity = match report.order_status {
                    OrderStatus::Accepted | OrderStatus::Rejected => report.filled_qty.is_zero(),
                    OrderStatus::PartiallyFilled => {
                        report.filled_qty.non_zero() && report.filled_qty < report.quantity
                    }
                    OrderStatus::Filled => report.filled_qty == report.quantity,
                    OrderStatus::Canceled => report.filled_qty < report.quantity,
                    _ => false,
                };
                anyhow::ensure!(
                    report.quantity.non_zero() && valid_quantity,
                    "retained lifecycle status and quantity disagree for {id}"
                );
                let facts = facts_by_order.remove(&id).unwrap_or_default();
                let mut total = Quantity::zero(report.filled_qty.precision);
                let mut trades = HashSet::with_capacity(facts.len());
                for fact in &facts {
                    anyhow::ensure!(
                        fact.account_id == report.account_id
                            && fact.instrument_id == report.instrument_id
                            && fact.venue_order_id == report.venue_order_id
                            && Some(fact.order_side) == report.order_side
                            && fact.ts_event >= report.ts_accepted
                            && fact.ts_event <= report.ts_last,
                        "retained execution {} outside lifecycle report scope",
                        fact.trade_id
                    );
                    let state = self.execution_fact_application_state(client_id, fact);
                    anyhow::ensure!(
                        match state {
                            ExecutionFactApplicationState::Settled => true,
                            ExecutionFactApplicationState::FeePending =>
                                !report.order_status.is_closed()
                                    && !matches!(fact.commission, FillCommission::Final(_)),
                            _ => false,
                        },
                        "retained execution {} unresolved at lifecycle finalization: {state:?}",
                        fact.trade_id
                    );
                    anyhow::ensure!(trades.insert(fact.trade_id), "duplicate retained execution");
                    total = total.checked_add(fact.last_qty).ok_or_else(|| {
                        anyhow::anyhow!("retained lifecycle quantity overflow for {id}")
                    })?;
                }
                anyhow::ensure!(
                    total == report.filled_qty,
                    "retained lifecycle {id} lacks complete execution evidence"
                );

                for event in order.events() {
                    match event {
                        OrderEventAny::Filled(fill) => {
                            anyhow::ensure!(
                                trades.remove(&fill.trade_id),
                                "native lifecycle {id} contains an unverified or duplicate fill"
                            );
                        }
                        OrderEventAny::FillVoided(_) => anyhow::bail!(
                            "native lifecycle {id} contains a correction; explicit recovery required"
                        ),
                        _ => {}
                    }
                }
                anyhow::ensure!(
                    trades.is_empty(),
                    "retained lifecycle {id} has unapplied trades"
                );

                if order.order_list_id().is_some() {
                    for (member, init) in client
                        .client
                        .retained_undispatched_list_members(&order, report)?
                    {
                        anyhow::ensure!(
                            !by_order.contains_key(&member) && undispatched.insert(member),
                            "conflicting dispatch evidence for list order {member}"
                        );

                        if let Some(event) = Self::plan_undispatched_order(
                            &cache,
                            client_id,
                            Some((&order, client.client.as_ref())),
                            member,
                            init,
                            ts_now,
                        )? {
                            planned.push((member, OrderStatus::Denied, event));
                        }
                    }
                }

                if order.status() == report.order_status {
                    continue;
                }
                anyhow::ensure!(
                    !order.is_closed(),
                    "closed native order {id} conflicts with broker lifecycle"
                );
                anyhow::ensure!(
                    report.ts_last >= order.ts_last(),
                    "retained terminal observation predates native order state for {id}"
                );
                let event = match report.order_status {
                    OrderStatus::Canceled
                        if matches!(
                            order.status(),
                            OrderStatus::Accepted
                                | OrderStatus::PartiallyFilled
                                | OrderStatus::PendingCancel
                                | OrderStatus::PendingUpdate
                        ) =>
                    {
                        OrderEventAny::Canceled(OrderCanceled::new(
                            order.trader_id(),
                            order.strategy_id(),
                            order.instrument_id(),
                            id,
                            UUID4::new(),
                            report.ts_last,
                            ts_now,
                            true,
                            order.venue_order_id(),
                            order.account_id(),
                            report.cancel_reason.as_deref().map(Ustr::from),
                            None,
                        ))
                    }
                    OrderStatus::Rejected
                        if order.status() == OrderStatus::Submitted
                            && order.venue_order_id().is_none() =>
                    {
                        OrderEventAny::Rejected(OrderRejected::new(
                            order.trader_id(),
                            order.strategy_id(),
                            order.instrument_id(),
                            id,
                            report.account_id,
                            Ustr::from("BROKER_REJECTED"),
                            UUID4::new(),
                            report.ts_last,
                            ts_now,
                            true,
                            false,
                            None,
                        ))
                    }
                    // Do not infer completion or clear a pending command just
                    // because a report still describes an active order.
                    _ => anyhow::bail!(
                        "retained lifecycle {id} not fully applied: native {:?}, broker {:?}",
                        order.status(),
                        report.order_status
                    ),
                };
                let mut trial = order.cloned();
                trial.apply(event.clone())?;
                anyhow::ensure!(
                    trial.status() == report.order_status,
                    "retained lifecycle transition failed for {id}"
                );
                planned.push((id, report.order_status, event));
            }
        }

        for (id, status, event) in planned {
            self.handle_event(&event);
            let cache = self.cache.borrow();
            let order = cache.order(&id).ok_or_else(|| {
                anyhow::anyhow!("native order {id} disappeared during terminal recovery")
            })?;
            anyhow::ensure!(
                order.status() == status
                    && order.events().into_iter().any(|applied| applied == &event),
                "retained terminal event was not applied for {id}"
            );
        }
        Ok(())
    }

    // Older cache writers could retain only the current netting cycle on a
    // reopened position. Recover a discarded, strictly closed prefix using
    // native order events whose economics were checked against this source
    // by recover_retained_execution_source.
    fn restore_archived_equity_fills(
        &self,
        client_id: ClientId,
        facts: &[ExecutionFillFact],
    ) -> anyhow::Result<()> {
        use nautilus_model::reports::FillCommission;

        if !self.config.carry_replay_events_on_reopen
            || !self
                .clients
                .get(&client_id)
                .is_some_and(|client| client.client.requires_authoritative_fills())
        {
            return Ok(());
        }
        let rebuilt = {
            let cache = self.cache.borrow();
            let mut by_position = HashMap::<PositionId, Vec<OrderFilled>>::new();

            for fact in facts {
                let (Some(order_id), FillCommission::Final(fee)) =
                    (fact.client_order_id, fact.commission)
                else {
                    continue;
                };
                let Some(order) = cache.order(&order_id) else {
                    continue;
                };
                let Some(source) = order.events().into_iter().find_map(|event| match event {
                    OrderEventAny::Filled(fill) if fill.trade_id == fact.trade_id => Some(fill),
                    _ => None,
                }) else {
                    continue;
                };
                let Some(position_id) = source.position_id else {
                    continue;
                };

                if source.commission == Some(fee)
                    && is_retained_execution_root(source)
                    && cache.position_id(&order_id) == Some(&position_id)
                {
                    by_position
                        .entry(position_id)
                        .or_default()
                        .push(source.clone());
                }
            }

            let mut rebuilt = Vec::new();

            for (position_id, mut fills) in by_position {
                let Some(position) = cache.position(&position_id) else {
                    continue;
                };

                if cache.oms_type(&position_id) != Some(OmsType::Netting)
                    || position.requires_replay_state()
                    || !position.adjustments.is_empty()
                    || position.replay_events.len() != position.events.len()
                    || fills.len() <= position.events.len()
                    || !cache.account(&position.account_id).is_some_and(|account| {
                        matches!(&*account, AccountAny::Cash(_))
                            && !account.calculated_account_state()
                    })
                {
                    continue;
                }
                let Some(instrument) = cache.instrument(&position.instrument_id) else {
                    continue;
                };

                if !matches!(instrument, InstrumentAny::Equity(_))
                    || fills.iter().any(|fill| {
                        fill.account_id != position.account_id
                            || fill.instrument_id != position.instrument_id
                            || fill.trader_id != position.trader_id
                            || fill.strategy_id != position.strategy_id
                    })
                {
                    continue;
                }

                fills.sort_by_key(|fill| fill.ts_event);
                let prefix_len = fills.len() - position.events.len();
                let (prefix, current) = fills.split_at(prefix_len);
                if current.is_empty()
                    || current != position.events.as_slice()
                    || fills
                        .windows(2)
                        .any(|pair| pair[0].ts_event >= pair[1].ts_event)
                {
                    continue;
                }
                let mut archive: Option<Position> = None;
                for fill in prefix {
                    match archive.take() {
                        Some(mut prior) if prior.is_open() => {
                            anyhow::ensure!(
                                !prior.is_opposite_side(fill.order_side)
                                    || fill.last_qty <= prior.quantity,
                                "archived equity fill would flip {position_id}"
                            );
                            prior.try_apply(fill)?;
                            archive = Some(prior);
                        }
                        prior => {
                            let mut next =
                                self.position_from_execution(instrument, fill.clone())?;

                            if let Some(mut prior) = prior {
                                next.transfer_replay_state_from(&mut prior);
                            }
                            archive = Some(next);
                        }
                    }
                }
                let Some(mut archive) = archive.filter(Position::is_closed) else {
                    continue;
                };
                let mut restored = position.cloned();
                restored.transfer_replay_state_from(&mut archive);
                rebuilt.push(restored);
            }
            rebuilt
        };

        for position in rebuilt {
            self.cache
                .borrow_mut()
                .replace_position(&position, OmsType::Netting, false, false)?;
            log::info!("Restored archived equity fills for {}", position.id);
        }
        Ok(())
    }

    /// Validate that a startup mass status is complete and belongs to its
    /// requested execution client and registered account.
    ///
    /// # Errors
    /// Returns an error if it encounters incomplete or incorrectly scoped broker reports.
    pub fn validate_execution_fact_mass_status(
        &self,
        client_id: ClientId,
        status: &ExecutionMassStatus,
    ) -> anyhow::Result<()> {
        let client = self.clients.get(&client_id).ok_or_else(|| {
            anyhow::anyhow!("execution fact source {client_id} is not registered")
        })?;
        anyhow::ensure!(
            status.client_id == client_id
                && status.account_id == client.account_id
                && client.handles_order_venue(status.venue),
            "startup mass status outside execution fact source {client_id} scope",
        );
        anyhow::ensure!(
            status.reports_complete(),
            "incomplete startup mass status for execution fact source {client_id}"
        );
        self.execution_facts.verify_mass_status(client_id, status)?;
        Ok(())
    }

    /// Retry recovered observations after clients, instruments and orders are
    /// available. Does not republish historical observation events.
    pub fn retry_recovered_execution_facts(&mut self) {
        use ExecutionFactApplicationState::{Applied, FeePending, Pending, Settled};
        use nautilus_model::reports::FillCommission;

        for (client_id, fact) in self.execution_facts.recovery_rows() {
            if !self.clients.get(&client_id).is_some_and(|client| {
                client.account_id == fact.account_id
                    && client.handles_order_venue(fact.instrument_id.venue)
            }) {
                log::warn!(
                    "Recovered execution {} has no matching registered source",
                    fact.trade_id
                );
                continue;
            }

            match self.execution_fact_application_state(client_id, &fact) {
                Settled => continue,
                FeePending if !matches!(fact.commission, FillCommission::Final(_)) => continue,
                Applied => {
                    // The order already records this execution. Replaying its
                    // quantity could double exposure or bypass snapshot coverage.
                    log::warn!(
                        "Recovered execution {} has incomplete native position evidence",
                        fact.trade_id
                    );
                    continue;
                }
                Pending | FeePending => {
                    let batch = ExecutionFactBatch {
                        client_id,
                        facts: vec![fact.clone()],
                    };

                    if let Err(e) = self.admit_execution_facts(&batch) {
                        log::error!(
                            "Recovered execution {} durable admission failed: {e:#}",
                            fact.trade_id
                        );
                        break;
                    }
                    self.apply_retained_execution_fact(client_id, &fact);
                }
            }

            match self.execution_fact_application_state(client_id, &fact) {
                Pending | Applied => log::warn!(
                    "Recovered execution {} remains unresolved after retry",
                    fact.trade_id
                ),
                FeePending if matches!(fact.commission, FillCommission::Final(_)) => log::warn!(
                    "Recovered execution {} has an unresolved final commission",
                    fact.trade_id
                ),
                _ => {}
            }
        }
    }

    /// Repair financial projections of positions evidenced by recovered facts.
    /// All candidates are validated before updating the cache.
    ///
    /// # Errors
    /// Returns an error if it encounters replay inconsistencies rather than changing trading
    /// exposure.
    pub fn repair_recovered_financial_projections(&self) -> anyhow::Result<()> {
        use ExecutionFactApplicationState::{FeePending, Settled};
        let mut ids = std::collections::HashSet::new();

        for (client_id, fact) in self.execution_facts.recovery_rows() {
            if !matches!(
                self.execution_fact_application_state(client_id, &fact),
                FeePending | Settled
            ) {
                continue;
            }
            let cache = self.cache.borrow();
            let Some(order_id) = fact
                .client_order_id
                .or_else(|| cache.client_order_id(&fact.venue_order_id).copied())
            else {
                continue;
            };

            for position in cache.positions(
                None,
                Some(&fact.instrument_id),
                None,
                Some(&fact.account_id),
                None,
            ) {
                if !position.fill_fragments(order_id, fact.trade_id).is_empty() {
                    ids.insert(position.id);
                }
            }
        }

        self.repair_verified_positions(ids)
    }

    fn repair_verified_positions(
        &self,
        ids: impl IntoIterator<Item = PositionId>,
    ) -> anyhow::Result<()> {
        let mut repaired = Vec::new();
        let mut archives = Vec::new();
        {
            let cache = self.cache.borrow();
            for id in ids {
                let mut position = cache
                    .position(&id)
                    .ok_or_else(|| anyhow::anyhow!("recovery position {id} disappeared"))?
                    .cloned();
                let (changed, prior) = position.repair_financial_projection()?;
                let bond = position.instrument_class == InstrumentClass::Bond;
                let recover = self.config.carry_replay_events_on_reopen
                    && (bond && prior.is_none() || !changed && prior.is_some())
                    && cache.position_archive_needs_recovery(&position)?;

                if recover {
                    // Replacing an anchored prefix could reuse a durable blob index.
                    anyhow::ensure!(
                        self.snapshot_anchorer.is_none() || cache.position_snapshot_count(&id) == 0,
                        "incomplete anchored NETTING archive for {id}"
                    );
                }

                if changed {
                    anyhow::ensure!(
                        prior.is_none() || self.config.carry_replay_events_on_reopen,
                        "financial repair requires retained archived cycles"
                    );

                    if recover {
                        archives.push((position.clone(), prior));
                    }
                    repaired.push((position, prior));
                } else if recover {
                    archives.push((position, prior));
                }
            }
        }

        if !repaired.is_empty() {
            let positions: Vec<_> = repaired.iter().map(|(position, _)| position).collect();
            self.cache
                .borrow_mut()
                .update_positions_for_fee_settlement(&positions)?;
        }

        for (position, total) in archives {
            self.cache
                .borrow_mut()
                .settle_position_snapshots(&position, total);
        }

        for (position, prior) in repaired {
            self.publish_financial_projection_update(
                &position,
                prior,
                position.ts_last,
                "execution financial projection repaired",
            );
        }
        Ok(())
    }

    /// Refuse to activate trading while recovered execution evidence is
    /// inconsistent. A nonfinal broker fee alone is not a startup failure.
    ///
    /// # Errors
    /// Returns an error if it encounters unresolved execution quantity, source ownership, or an
    /// authoritative commission that has not been applied.
    pub fn verify_recovered_execution_facts(&self) -> anyhow::Result<()> {
        use ExecutionFactApplicationState::{Applied, FeePending, Pending, Settled};
        use nautilus_model::reports::FillCommission;
        let mut unresolved = 0_usize;
        let mut examples = Vec::new();

        for (client_id, fact) in self.execution_facts.recovery_rows() {
            let source_ok = self.clients.get(&client_id).is_some_and(|client| {
                client.account_id == fact.account_id
                    && client.handles_order_venue(fact.instrument_id.venue)
            });
            let state = self.execution_fact_application_state(client_id, &fact);
            let consistent = source_ok
                && match state {
                    Settled => true,
                    FeePending => !matches!(fact.commission, FillCommission::Final(_)),
                    Pending | Applied => false,
                };

            if !consistent {
                unresolved += 1;

                if examples.len() < 8 {
                    examples.push(format!(
                        "{client_id}/{}/{}: {state:?} (source_ok={source_ok})",
                        fact.instrument_id, fact.trade_id
                    ));
                }
            }
        }
        anyhow::ensure!(
            unresolved == 0,
            "Unresolved recovered execution facts ({unresolved}): {}",
            examples.join("; ")
        );
        Ok(())
    }

    /// Inspect native execution evidence instead of inferring successful
    /// application from observation admission or a cache write.
    /// The returned state concerns in-memory evidence, not durable settlement.
    #[must_use]
    pub fn execution_fact_application_state(
        &self,
        client_id: ClientId,
        fact: &ExecutionFillFact,
    ) -> ExecutionFactApplicationState {
        use ExecutionFactApplicationState::{Applied, FeePending, Pending, Settled};
        use nautilus_model::reports::FillCommission;
        let cache = self.cache.borrow();
        let Some(order_id) = fact
            .client_order_id
            .or_else(|| cache.client_order_id(&fact.venue_order_id).copied())
        else {
            return Pending;
        };
        let Some(order) = cache.order(&order_id) else {
            return Pending;
        };

        if cache.client_id(&order_id) != Some(&client_id)
            || order.account_id() != Some(fact.account_id)
            || order.instrument_id() != fact.instrument_id
            || order.venue_order_id() != Some(fact.venue_order_id)
            || order.order_side() != fact.order_side
        {
            return Pending;
        }
        let Some(source) = order.events().into_iter().find_map(|event| match event {
            OrderEventAny::Filled(fill) if fill.trade_id == fact.trade_id => Some(fill.clone()),
            _ => None,
        }) else {
            return Pending;
        };

        if source.last_qty != fact.last_qty
            || source.last_px != fact.last_px
            || source.ts_event != fact.ts_event
            || source.account_id != fact.account_id
            || source.instrument_id != fact.instrument_id
            || source.venue_order_id != fact.venue_order_id
            || source.client_order_id != order_id
            || source.order_side != fact.order_side
            || source
                .commission
                .is_some_and(|fee| fact.commission != FillCommission::Final(fee))
            || order.events().iter().any(|event| {
                matches!(event,
                OrderEventAny::FillVoided(voided) if voided.trade_id == fact.trade_id)
            })
        {
            return Applied;
        }
        let mut quantity = Quantity::zero(fact.last_qty.precision);
        let mut commission: Option<Money> = None;
        let mut missing_fee = false;
        let mut seen = std::collections::HashSet::new();

        for position in cache.positions(
            None,
            Some(&fact.instrument_id),
            None,
            Some(&fact.account_id),
            None,
        ) {
            for fragment in position.fill_fragments(order_id, fact.trade_id) {
                if fragment.event_id != source.event_id
                    && fragment.causation_id != Some(source.event_id)
                {
                    continue;
                }

                if !seen.insert(fragment.event_id)
                    || fragment.last_px != fact.last_px
                    || fragment.order_side != fact.order_side
                    || fragment.ts_event != fact.ts_event
                    || fragment.account_id != fact.account_id
                    || fragment.instrument_id != fact.instrument_id
                    || fragment.venue_order_id != fact.venue_order_id
                {
                    return Applied;
                }
                let Some(total) = quantity.checked_add(fragment.last_qty) else {
                    return Applied;
                };
                quantity = total;

                match (commission, fragment.commission) {
                    (_, None) => missing_fee = true,
                    (None, Some(fee)) => commission = Some(fee),
                    (Some(total), Some(fee)) => {
                        let Some(sum) = total.checked_add(fee) else {
                            return Applied;
                        };
                        commission = Some(sum);
                    }
                }
            }
        }

        if quantity != fact.last_qty {
            return Applied;
        }

        match fact.commission {
            FillCommission::Final(fee) if !missing_fee && commission == Some(fee) => {
                let Some(account) = cache.account(&fact.account_id) else {
                    return FeePending;
                };

                if account.calculated_account_state() && source.commission.is_none() {
                    let key = Self::deferred_fee_key(fact.instrument_id, fact.trade_id);
                    if account.deferred_commission_posting(&key) != Some(fee) {
                        return FeePending;
                    }
                }
                Settled
            }
            FillCommission::Unknown | FillCommission::Provisional(_) if commission.is_some() => {
                Applied
            }
            _ => FeePending,
        }
    }

    fn apply_retained_execution_fact(&mut self, client_id: ClientId, fact: &ExecutionFillFact) {
        let Ok(report) = fact.clone().into_final_report() else {
            self.apply_observed_quantity_without_fee(client_id, fact);
            return;
        };
        let ready = {
            let cache = self.cache.borrow();
            let order = report
                .client_order_id
                .or_else(|| cache.client_order_id(&report.venue_order_id).copied())
                .and_then(|id| cache.order(&id));
            order.is_some_and(|order| {
                (matches!(
                    order.status(),
                    OrderStatus::Accepted | OrderStatus::PartiallyFilled
                ) || (order.status() == OrderStatus::PendingCancel
                    && report.last_qty <= order.leaves_qty()))
                    && order.account_id() == Some(report.account_id)
                    && order.instrument_id() == report.instrument_id
                    && order.venue_order_id() == Some(report.venue_order_id)
                    && order.order_side() == report.order_side
                    && cache.client_id(&order.client_order_id()) == Some(&client_id)
                    && !order.trade_ids().iter().any(|id| **id == report.trade_id)
            })
        };

        if ready {
            // The canonical fact already passed durable admission.
            self.reconcile_verified_fill_report(&report);
        } else if let Err(e) = self.finalize_observed_position_fee(client_id, &report) {
            log::warn!("Deferred execution fee reconciliation: {e:#}");
        }
    }

    // Equity fills retain their existing reversal support. Other instruments
    // require explicit account-scoped admission and may only open or reduce longs.
    fn apply_observed_quantity_without_fee(
        &mut self,
        client_id: ClientId,
        fact: &ExecutionFillFact,
    ) {
        let fill = {
            let cache = self.cache.borrow();
            let Some(order_id) = fact
                .client_order_id
                .or_else(|| cache.client_order_id(&fact.venue_order_id).copied())
            else {
                return;
            };
            let Some(order) = cache.order(&order_id) else {
                return;
            };

            // A cancellation can race a genuine trade. Only a client with
            // durable facts may advance the accepted order before fees arrive.
            let eligible = match order.status() {
                OrderStatus::Accepted | OrderStatus::PartiallyFilled => true,
                OrderStatus::PendingCancel => {
                    order.ts_accepted().is_some()
                        && self
                            .clients
                            .get(&client_id)
                            .is_some_and(|client| client.requires_durable_execution_facts())
                }
                _ => false,
            };

            if !eligible
                || cache.client_id(&order_id) != Some(&client_id)
                || order.account_id() != Some(fact.account_id)
                || order.instrument_id() != fact.instrument_id
                || order.venue_order_id() != Some(fact.venue_order_id)
                || order.order_side() != fact.order_side
                || order.trade_ids().iter().any(|id| **id == fact.trade_id)
                || fact.last_qty > order.leaves_qty()
            {
                return;
            }
            let Some(instrument) = cache.instrument(&fact.instrument_id) else {
                return;
            };

            let Some(account) = cache.account(&fact.account_id) else {
                return;
            };
            let oms_type = cache.resolve_oms_type(order.strategy_id(), Some(client_id));
            let equity = matches!(instrument, InstrumentAny::Equity(_));
            // Only a scoped, broker-reported margin account below can replay
            // signed futures exposure. Cash and option fills remain long-only.
            let future = matches!(instrument, InstrumentAny::FuturesContract(_));

            if !equity {
                let Some(adapter) = self.clients.get(&client_id) else {
                    return;
                };
                let scoped = match (instrument, &*account) {
                    (
                        InstrumentAny::Bond(_)
                        | InstrumentAny::CurrencyPair(_)
                        | InstrumentAny::Commodity(_)
                        | InstrumentAny::OptionContract(_),
                        AccountAny::Cash(_),
                    ) => adapter.supports_deferred_cash_fill(fact.instrument_id),
                    (InstrumentAny::OptionContract(_), AccountAny::Margin(_)) => {
                        adapter.supports_deferred_margin_option_fill(fact.instrument_id)
                    }
                    (InstrumentAny::FuturesContract(_), AccountAny::Margin(_)) => {
                        adapter.supports_deferred_futures_fill(fact.instrument_id)
                    }
                    _ => false,
                };

                if !scoped
                    || adapter.account_id != fact.account_id
                    || !adapter.requires_durable_execution_facts()
                    || account.calculated_account_state()
                    || oms_type != OmsType::Netting
                    || order.strategy_id().is_external()
                    || !(future || order.is_buy() || order.is_reduce_only())
                {
                    return;
                }
            }

            if !matches!(&*account, AccountAny::Cash(_) | AccountAny::Margin(_))
                || if account.calculated_account_state() {
                    cache.has_backing()
                } else {
                    !cache.supports_atomic_position_fee_settlement()
                }
            {
                return;
            }
            let indexed = if oms_type == OmsType::Hedging {
                match cache.hedging_flip_position_ids(order_id) {
                    Ok(Some(ids)) => Some(ids[1]),
                    Ok(None) => cache.position_id(&order_id).copied(),
                    Err(e) => {
                        log::warn!("Cannot route deferred-fee hedging fill: {e}");
                        return;
                    }
                }
            } else {
                cache.position_id(&order_id).copied()
            };
            let position_id = match indexed {
                Some(id) => Some(id),
                None if !order.strategy_id().is_external()
                    && oms_type == OmsType::Netting
                    && order.exec_spawn_id().is_none() =>
                {
                    Some(netting_position_id(fact.instrument_id, order.strategy_id()))
                }
                None if !order.strategy_id().is_external()
                    && oms_type == OmsType::Hedging
                    && !order.is_reduce_only()
                    && order.exec_spawn_id().is_none() =>
                {
                    // Existing unindexed venue positions need explicit ownership
                    // reconciliation; new positions use the native generator.
                    if fact
                        .venue_position_id
                        .is_some_and(|id| cache.position(&id).is_some())
                    {
                        return;
                    }
                    fact.venue_position_id
                }
                None => return,
            };

            if fact
                .venue_position_id
                .is_some_and(|id| Some(id) != position_id)
            {
                return;
            }

            if let Some(position) = position_id.and_then(|id| cache.position(&id)) {
                let position_id = position.id;
                let retained_netting = self.config.carry_replay_events_on_reopen
                    && cache.oms_type(&position_id) == Some(OmsType::Netting)
                    && cache.resolve_oms_type(order.strategy_id(), Some(client_id))
                        == OmsType::Netting;

                if !equity && !future && position.is_short() {
                    return;
                }

                if (!position.is_open() && (!retained_netting || order.is_reduce_only()))
                    || position.account_id != fact.account_id
                    || position.instrument_id != fact.instrument_id
                    || (position.is_opposite_side(fact.order_side)
                        && fact.last_qty > position.quantity
                        && (order.is_reduce_only()
                            || !(retained_netting
                                || (oms_type == OmsType::Hedging
                                    && cache.oms_type(&position_id) == Some(OmsType::Hedging)
                                    && position_id.is_virtual()
                                    && matches!(
                                        cache.hedging_flip_position_ids(order_id),
                                        Ok(None)
                                    )))))
                    || (order.is_reduce_only() && !position.is_opposite_side(fact.order_side))
                    || (!retained_netting
                        && position
                            .replay_closed_cycles()
                            .map_or(true, |cycles| !cycles.is_empty()))
                    || position.has_replay_trade_id(fact.trade_id)
                {
                    return;
                }
            } else if indexed.is_some()
                || order.is_reduce_only()
                || !matches!(oms_type, OmsType::Netting | OmsType::Hedging)
                || order.strategy_id().is_external()
            {
                return;
            }
            OrderFilled::new(
                order.trader_id(),
                order.strategy_id(),
                fact.instrument_id,
                order_id,
                fact.venue_order_id,
                fact.account_id,
                fact.trade_id,
                fact.order_side,
                order.order_type(),
                fact.last_qty,
                fact.last_px,
                instrument.quote_currency(),
                fact.liquidity_side,
                UUID4::new(),
                fact.ts_event,
                fact.ts_init,
                true,
                position_id,
                None,
                Some([(DEFERRED_COMMISSION_KEY.into(), "true".into())].into()),
                None,
            )
        };
        // Only this path may apply a quantity-only fill: it has already
        // checked the deferred-fee instrument, account and position constraints.
        self.handle_event_with_fact_authority(
            &OrderEventAny::Filled(fill),
            FillAuthority::QuantityOnly,
        );
    }

    // Prepare both HEDGING fragments before updating either position. Reuse
    // native fill splitting so commission rounding matches normal execution.
    fn prepare_hedging_deferred_fee(
        &self,
        client_id: ClientId,
        report: &FillReport,
    ) -> anyhow::Result<Vec<(Position, Option<Money>)>> {
        let cache = self.cache.borrow();
        let Some(order_id) = report
            .client_order_id
            .or_else(|| cache.client_order_id(&report.venue_order_id).copied())
        else {
            return Ok(Vec::new());
        };
        let Some(order) = cache.order(&order_id) else {
            return Ok(Vec::new());
        };

        if cache.client_id(&order_id) != Some(&client_id)
            || cache.resolve_oms_type(order.strategy_id(), Some(client_id)) != OmsType::Hedging
            || order.account_id() != Some(report.account_id)
            || order.instrument_id() != report.instrument_id
            || order.venue_order_id() != Some(report.venue_order_id)
            || order.order_side() != report.order_side
        {
            return Ok(Vec::new());
        }
        let Some(source) = order.events().into_iter().find_map(|event| match event {
            OrderEventAny::Filled(fill) if fill.trade_id == report.trade_id => Some(fill.clone()),
            _ => None,
        }) else {
            return Ok(Vec::new());
        };

        if source.last_qty != report.last_qty
            || source.last_px != report.last_px
            || source.ts_event != report.ts_event
            || source.commission.is_some()
        {
            return Ok(Vec::new());
        }
        // Resolve historical fragments by execution provenance rather than the
        // order's current flip pair: subsequent orders may have moved exposure.
        let candidates = cache.positions(
            None,
            Some(&report.instrument_id),
            Some(&order.strategy_id()),
            Some(&report.account_id),
            None,
        );
        let mut closing_id = None;
        let mut opening_id = None;

        for position in candidates {
            for fragment in position.fill_fragments(order_id, report.trade_id) {
                let target = if fragment.event_id == source.event_id {
                    &mut closing_id
                } else if fragment.causation_id == Some(source.event_id) {
                    &mut opening_id
                } else {
                    continue;
                };
                anyhow::ensure!(
                    target.replace(position.id).is_none(),
                    "ambiguous hedging execution provenance"
                );
            }
        }
        let (Some(closing_id), Some(opening_id)) = (closing_id, opening_id) else {
            return Ok(Vec::new());
        };

        if closing_id == opening_id {
            return Ok(Vec::new());
        }
        let Some(closing) = cache.position(&closing_id) else {
            return Ok(Vec::new());
        };
        let Some(opening) = cache.position(&opening_id) else {
            return Ok(Vec::new());
        };
        let closing_fragments = closing.fill_fragments(order_id, report.trade_id);
        let opening_fragments = opening.fill_fragments(order_id, report.trade_id);
        let ([first], [second]) = (closing_fragments.as_slice(), opening_fragments.as_slice())
        else {
            return Ok(Vec::new());
        };
        anyhow::ensure!(
            closing.id != opening.id
                && first.event_id == source.event_id
                && second.causation_id == Some(source.event_id)
                && [*first, *second].iter().all(|fill| {
                    fill.account_id == report.account_id
                        && fill.instrument_id == report.instrument_id
                        && fill.venue_order_id == report.venue_order_id
                        && fill.order_side == report.order_side
                        && fill.last_px == report.last_px
                        && fill.ts_event == report.ts_event
                })
                && first.last_qty.checked_add(second.last_qty) == Some(report.last_qty),
            "invalid hedging execution fragments",
        );

        if first.commission.is_some()
            && second.commission.is_some()
            && !Self::needs_deferred_cash_posting(&cache, report)
        {
            return Ok(Vec::new());
        }
        let mut source = source;
        source.commission = Some(report.commission);
        let (first_fee, second_fee) =
            source.split_for_position_flip(first.last_qty, Some(opening.id), second.event_id)?;
        let mut results = Vec::with_capacity(2);

        for (mut position, fee) in [
            (closing.cloned(), first_fee.commission),
            (opening.cloned(), second_fee.commission),
        ] {
            let fee = fee.ok_or_else(|| anyhow::anyhow!("missing allocated commission"))?;
            let prior = position.finalize_execution_commission(order_id, report.trade_id, fee)?;
            anyhow::ensure!(
                prior.is_none() || self.config.carry_replay_events_on_reopen,
                "archived cycles require retained replay history"
            );
            results.push((position, prior));
        }
        Ok(results)
    }

    // Reconcile deferred fees across retained execution fragments and cycles.
    fn finalize_observed_position_fee(
        &self,
        client_id: ClientId,
        report: &FillReport,
    ) -> anyhow::Result<()> {
        if !self
            .cache
            .borrow()
            .account(&report.account_id)
            .is_some_and(|account| matches!(&*account, AccountAny::Cash(_) | AccountAny::Margin(_)))
        {
            return Ok(());
        }
        let hedging = self.prepare_hedging_deferred_fee(client_id, report)?;
        if !hedging.is_empty() {
            {
                let positions: Vec<_> = hedging.iter().map(|(position, _)| position).collect();
                self.commit_observed_fee_settlement(client_id, report, &positions)?;
            }

            for (position, prior) in hedging {
                self.publish_observed_fee_position(&position, prior, report);
            }
            return Ok(());
        }
        let (mut position, order_id) = {
            let cache = self.cache.borrow();
            let Some(order_id) = report
                .client_order_id
                .or_else(|| cache.client_order_id(&report.venue_order_id).copied())
            else {
                return Ok(());
            };
            let Some(order) = cache.order(&order_id) else {
                return Ok(());
            };

            if cache.client_id(&order_id) != Some(&client_id)
                || order.account_id() != Some(report.account_id)
                || order.instrument_id() != report.instrument_id
                || order.venue_order_id() != Some(report.venue_order_id)
                || order.order_side() != report.order_side
            {
                return Ok(());
            }
            let Some(source) = order.events().into_iter().find_map(|event| match event {
                OrderEventAny::Filled(fill) if fill.trade_id == report.trade_id => {
                    Some(fill.clone())
                }
                _ => None,
            }) else {
                return Ok(());
            };

            if source.commission.is_some()
                || source.last_qty != report.last_qty
                || source.last_px != report.last_px
                || source.ts_event != report.ts_event
            {
                return Ok(());
            }
            let position_id = if cache.resolve_oms_type(order.strategy_id(), Some(client_id))
                == OmsType::Hedging
            {
                let source_id = order.events().into_iter().find_map(|event| match event {
                    OrderEventAny::Filled(fill) if fill.trade_id == report.trade_id => {
                        fill.position_id
                    }
                    _ => None,
                });
                source_id.or_else(|| cache.position_id(&order_id).copied())
            } else {
                cache.position_id(&order_id).copied()
            };
            let Some(position_id) = position_id else {
                return Ok(());
            };
            let Some(position) = cache.position(&position_id) else {
                return Ok(());
            };

            if position.account_id != report.account_id {
                return Ok(());
            }
            let fragments = position.fill_fragments(order_id, report.trade_id);
            if fragments.is_empty()
                || fragments.len() > 2
                || (fragments.iter().all(|fill| fill.commission.is_some())
                    && !Self::needs_deferred_cash_posting(&cache, report))
                || fragments.iter().any(|fill| {
                    (fill.event_id != source.event_id && fill.causation_id != Some(source.event_id))
                        || fill.account_id != report.account_id
                        || fill.instrument_id != report.instrument_id
                        || fill.venue_order_id != report.venue_order_id
                        || fill.last_px != report.last_px
                        || fill.order_side != report.order_side
                        || fill.ts_event != report.ts_event
                })
            {
                return Ok(());
            }
            let total = fragments
                .iter()
                .try_fold(Quantity::zero(report.last_qty.precision), |total, fill| {
                    total.checked_add(fill.last_qty)
                });

            if total != Some(report.last_qty) {
                return Ok(());
            }

            if !self.config.carry_replay_events_on_reopen
                && (fragments.len() != 1
                    || !position
                        .events
                        .iter()
                        .any(|event| event.event_id == fragments[0].event_id))
            {
                return Ok(());
            }
            (position.cloned(), order_id)
        };

        let prior_cycles =
            position.finalize_execution_commission(order_id, report.trade_id, report.commission)?;
        anyhow::ensure!(
            prior_cycles.is_none() || self.config.carry_replay_events_on_reopen,
            "archived cycles require retained replay history",
        );
        self.commit_observed_fee_settlement(client_id, report, &[&position])?;
        self.publish_observed_fee_position(&position, prior_cycles, report);
        Ok(())
    }

    // A fully commissioned position is not necessarily a fully settled
    // execution. Retry only when the calculated account lacks matching
    // posting evidence; the commit path independently checks the original
    // commission-free order event and rejects conflicting receipt amounts.
    fn needs_deferred_cash_posting(cache: &Cache, report: &FillReport) -> bool {
        cache.account(&report.account_id).is_some_and(|account| {
            account.calculated_account_state()
                && account.deferred_commission_posting(&Self::deferred_fee_key(
                    report.instrument_id,
                    report.trade_id,
                )) != Some(report.commission)
        })
    }

    // Prepare the cash posting before changing any positions. Keep broker
    // balances authoritative for accounts whose state is externally reported.
    fn commit_observed_fee_settlement(
        &self,
        client_id: ClientId,
        report: &FillReport,
        positions: &[&Position],
    ) -> anyhow::Result<()> {
        let mut account = {
            let cache = self.cache.borrow();
            let account = cache
                .account(&report.account_id)
                .ok_or_else(|| anyhow::anyhow!("missing fee settlement account"))?;

            if !account.calculated_account_state() {
                drop(account);
                drop(cache);
                return self
                    .cache
                    .borrow_mut()
                    .update_positions_for_fee_settlement(positions);
            }
            let order_id = report
                .client_order_id
                .or_else(|| cache.client_order_id(&report.venue_order_id).copied())
                .ok_or_else(|| anyhow::anyhow!("missing fee settlement order identity"))?;
            let order = cache
                .order(&order_id)
                .ok_or_else(|| anyhow::anyhow!("missing fee settlement order"))?;
            anyhow::ensure!(
                cache.client_id(&order_id) == Some(&client_id)
                    && order.account_id() == Some(report.account_id)
                    && order.instrument_id() == report.instrument_id
                    && order.venue_order_id() == Some(report.venue_order_id)
                    && order.order_side() == report.order_side,
                "fee settlement order ownership mismatch"
            );
            anyhow::ensure!(
                order.events().iter().any(|event| {
                    matches!(event, OrderEventAny::Filled(fill)
                    if fill.trade_id == report.trade_id
                        && fill.commission.is_none()
                        && fill.last_qty == report.last_qty
                        && fill.last_px == report.last_px
                        && fill.ts_event == report.ts_event)
                }),
                "fee-only posting requires original execution without commission"
            );
            account.cloned()
        };
        let key = Self::deferred_fee_key(report.instrument_id, report.trade_id);
        let ts_init = self.clock.borrow().timestamp_ns();
        let state = account.settle_deferred_commission(&key, report.commission, ts_init)?;
        self.cache
            .borrow_mut()
            .update_account_and_positions_for_fee_settlement(account, positions)?;

        if let Some(state) = state {
            msgbus::publish_account_state(
                format!("events.account.{}", state.account_id).into(),
                &state,
            );
        }
        Ok(())
    }

    fn deferred_fee_key(instrument_id: InstrumentId, trade_id: TradeId) -> String {
        nautilus_model::reports::deferred_execution_fee_key(instrument_id, trade_id)
    }

    fn publish_observed_fee_position(
        &self,
        position: &Position,
        prior_cycles: Option<Money>,
        report: &FillReport,
    ) {
        if position.instrument_class == InstrumentClass::Bond
            && prior_cycles.is_none()
            && self.config.carry_replay_events_on_reopen
            && !position
                .events
                .iter()
                .any(|fill| fill.trade_id == report.trade_id)
        {
            self.cache
                .borrow_mut()
                .settle_position_snapshots(position, None);
        }
        self.publish_financial_projection_update(
            position,
            prior_cycles,
            report.ts_event,
            "execution commission finalized",
        );
    }

    fn publish_financial_projection_update(
        &self,
        position: &Position,
        prior_cycles: Option<Money>,
        ts_event: UnixNanos,
        reason: &str,
    ) {
        if prior_cycles.is_some() {
            self.cache
                .borrow_mut()
                .settle_position_snapshots(position, prior_cycles);
        }

        if self.config.snapshot_positions {
            self.create_position_state_snapshot(position, false);
        }
        let ts_init = self.clock.borrow().timestamp_ns();
        let event = PositionAdjusted::new(
            position.trader_id,
            position.strategy_id,
            position.instrument_id,
            position.id,
            position.account_id,
            PositionAdjustmentType::Commission,
            None,
            None,
            Some(Ustr::from(reason)),
            UUID4::new(),
            ts_event,
            ts_init,
        );
        self.publish_position_events(vec![PositionEvent::PositionAdjusted(event)]);
    }

    /// Reconciles an order status report received at runtime.
    ///
    /// Handles order status transitions by generating appropriate events when the venue
    /// reports a different status than our local state. Supports all order states including
    /// fills with inferred fill generation when instruments are available. Clients requiring
    /// authoritative fills accept submitted orders but defer fill-dependent status transitions when
    /// the report has missing executions.
    ///
    /// Restores recently purged orders with their original state and trades. Defers reports
    /// for orders identified by position fills alone.
    ///
    /// Creates an external order when neither the cache nor retained history identifies the order.
    /// When the client requires authoritative fills, accepts the order and defers its fills and
    /// dependent status transitions. This includes exchange-generated orders such as
    /// liquidations, ADL, and settlements.
    pub fn reconcile_order_status_report(&mut self, report: &OrderStatusReport) {
        ReportReconciler::without_snapshot(self).handle_order_status_report(report, false);
    }

    fn requires_authoritative_fills(
        &self,
        report: &OrderStatusReport,
        order: Option<&OrderAny>,
    ) -> bool {
        let client = order
            .and_then(|order| {
                self.cache
                    .borrow()
                    .client_id(&order.client_order_id())
                    .copied()
            })
            .and_then(|id| self.clients.get(&id));

        client.map_or_else(
            || {
                self.clients.values().any(|client| {
                    client.account_id == report.account_id
                        && client.handles_order_venue(report.instrument_id.venue)
                        && client.requires_authoritative_fills()
                })
            },
            |client| client.requires_authoritative_fills(),
        )
    }

    /// Builds and registers an external order from an [`OrderStatusReport`] without
    /// emitting status events. Returns the registered order.
    fn materialize_external_order_from_status(
        &mut self,
        report: &OrderStatusReport,
        has_fills: bool,
    ) -> Option<OrderAny> {
        let strategy_id = self.resolve_external_strategy(
            "order",
            report.instrument_id,
            report.client_order_id,
            report.venue_order_id,
        )?;

        self.materialize_external_order_from_status_with_strategy(report, strategy_id, has_fills)
    }

    fn materialize_external_order_from_status_with_strategy(
        &self,
        report: &OrderStatusReport,
        strategy_id: StrategyId,
        has_fills: bool,
    ) -> Option<OrderAny> {
        let client_order_id = report
            .client_order_id
            .unwrap_or_else(|| ClientOrderId::from(report.venue_order_id.as_str()));

        let trader_id = get_message_bus().borrow().trader_id;
        let ts_now = self.clock.borrow().timestamp_ns();
        let Some(order_side) = report.order_side else {
            log::error!(
                "Skipping external order {} ({}) for {}: order side is not specified",
                client_order_id,
                report.venue_order_id,
                report.instrument_id,
            );
            return None;
        };

        let mut initialized = match OrderInitialized::new_checked(
            trader_id,
            strategy_id,
            report.instrument_id,
            client_order_id,
            order_side,
            report.order_type,
            report.quantity,
            report.time_in_force,
            report.post_only,
            report.reduce_only,
            false, // quote_quantity
            true,  // reconciliation
            UUID4::new(),
            ts_now,
            ts_now,
            report.price,
            report.activation_price,
            report.trigger_price,
            report.trigger_type,
            report.limit_offset,
            report.trailing_offset,
            report.trailing_offset_type,
            report.expire_time,
            report.display_qty,
            None, // emulation_trigger
            None, // trigger_instrument_id
            report.contingency_type,
            report.order_list_id,
            report.linked_order_ids.clone(),
            report.parent_order_id,
            None, // exec_algorithm_id
            None, // exec_algorithm_params
            None, // exec_spawn_id
            None, // tags
            Some(report.report_id),
        ) {
            Ok(initialized) => initialized,
            Err(e) => {
                log::error!("Failed to create external order from report: {e}");
                return None;
            }
        };

        initialize_external_order_price(&mut initialized, report, has_fills);

        self.materialize_external_order(
            initialized,
            report.venue_order_id,
            Some(report.order_status),
            self.source_client_id_for_account(report.account_id, &report.instrument_id),
        )
    }

    /// Builds and registers an external order from a [`FillReport`] when no matching
    /// order exists in cache. The order is created with `OrderType::Market` and a
    /// quantity equal to the fill's `last_qty`, so the fill consumes the entire
    /// order on application.
    ///
    /// Venues can report liquidation fills without publishing a corresponding order.
    fn materialize_external_order_from_fill(&mut self, report: &FillReport) -> Option<OrderAny> {
        let strategy_id = self.resolve_external_strategy(
            "fill",
            report.instrument_id,
            report.client_order_id,
            report.venue_order_id,
        )?;

        let client_order_id = report
            .client_order_id
            .unwrap_or_else(|| ClientOrderId::from(report.venue_order_id.as_str()));

        let trader_id = get_message_bus().borrow().trader_id;
        let ts_now = self.clock.borrow().timestamp_ns();

        let tags = Some(vec![Ustr::from(FILL_REPORT_ORDER_TAG)]);

        let initialized = OrderInitialized::new(
            trader_id,
            strategy_id,
            report.instrument_id,
            client_order_id,
            report.order_side,
            OrderType::Market,
            report.last_qty,
            TimeInForce::Ioc,
            false, // post_only
            true,  // reduce_only: venue-initiated closes always reduce
            false, // quote_quantity
            true,  // reconciliation
            UUID4::new(),
            ts_now,
            ts_now,
            None, // price
            None, // activation_price
            None, // trigger_price
            None, // trigger_type
            None, // limit_offset
            None, // trailing_offset
            None,
            None, // expire_time
            None, // display_qty
            None, // emulation_trigger
            None, // trigger_instrument_id
            None,
            None, // order_list_id
            None, // linked_order_ids
            None, // parent_order_id
            None, // exec_algorithm_id
            None, // exec_algorithm_params
            None, // exec_spawn_id
            tags, // tags
            Some(report.report_id),
        );

        self.materialize_external_order(
            initialized,
            report.venue_order_id,
            None,
            self.source_client_id_for_account(report.account_id, &report.instrument_id),
        )
    }

    fn resolve_external_strategy(
        &mut self,
        kind: &str,
        instrument_id: InstrumentId,
        client_order_id: Option<ClientOrderId>,
        venue_order_id: VenueOrderId,
    ) -> Option<StrategyId> {
        let strategy_id = self
            .get_external_order_claim(&instrument_id)
            .unwrap_or_else(StrategyId::external);

        if !self.config.filter_unclaimed_external_orders || !strategy_id.is_external() {
            return Some(strategy_id);
        }

        self.filtered_unclaimed_external_order_count += 1;
        let external_order_id = client_order_id
            .as_ref()
            .map_or(venue_order_id.as_str(), ClientOrderId::as_str);

        if self.filtered_unclaimed_external_order_count == 1 {
            log::info!(
                "Filtering unclaimed external orders; first filtered {kind} \
                 {external_order_id} ({venue_order_id}) for {instrument_id}"
            );
        } else {
            log::debug!(
                "Filtered unclaimed external {kind} {external_order_id} \
                 ({venue_order_id}) for {instrument_id}"
            );
        }

        None
    }

    /// Adds an external order to the cache and registers it for adapter routing.
    /// Returns the registered order on success.
    fn materialize_external_order(
        &self,
        initialized: OrderInitialized,
        venue_order_id: VenueOrderId,
        order_status: Option<OrderStatus>,
        source_client_id: Option<ClientId>,
    ) -> Option<OrderAny> {
        let client_order_id = initialized.client_order_id;
        let instrument_id = initialized.instrument_id;
        let strategy_id = initialized.strategy_id;
        let ts_init = initialized.ts_init;
        let initialized = OrderEventAny::Initialized(initialized);

        let order = match OrderAny::from_events(vec![initialized.clone()]) {
            Ok(order) => order,
            Err(e) => {
                log::error!("Failed to create external order from report: {e}");
                return None;
            }
        };

        {
            let mut cache = self.cache.borrow_mut();
            if let Err(e) = cache.add_venue_order_id(&client_order_id, &venue_order_id, false) {
                log::warn!("Failed to claim venue order ID for external order: {e}");
                return None;
            }

            if let Err(e) = cache.add_order(order.clone(), None, source_client_id, false) {
                log::error!("Failed to add external order to cache: {e}");
                return None;
            }
        }

        self.publish_order_event(&initialized);

        match order_status {
            Some(status) => log::info!(
                "Created external order {client_order_id} ({venue_order_id}) for {instrument_id} [{status}]",
            ),
            None => log::info!(
                "Created external order {client_order_id} ({venue_order_id}) for {instrument_id}",
            ),
        }

        self.register_external_order(
            client_order_id,
            venue_order_id,
            instrument_id,
            strategy_id,
            ts_init,
        );

        Some(order)
    }

    /// Resolves the OMS type used to apply a fill, including orders without a cached client.
    #[must_use]
    pub fn resolve_oms_type(
        &self,
        strategy_id: StrategyId,
        client_order_id: ClientOrderId,
        account_id: AccountId,
        instrument_id: &InstrumentId,
    ) -> OmsType {
        let client_id = self.cache.borrow().client_id(&client_order_id).copied();

        let client_id = client_id
            .filter(|id| self.clients.contains_key(id))
            .or_else(|| self.source_client_id_for_account(account_id, instrument_id));

        // Missing or ambiguous ownership retains the origin-free NETTING fallback
        self.cache.borrow().resolve_oms_type(strategy_id, client_id)
    }

    /// Returns the sole registered client for the account that handles the instrument venue.
    ///
    /// Returns `None` when no client matches or more than one client matches.
    #[must_use]
    pub fn source_client_id_for_account(
        &self,
        account_id: AccountId,
        instrument_id: &InstrumentId,
    ) -> Option<ClientId> {
        let mut matches = self
            .clients
            .values()
            .filter(|adapter| {
                adapter.account_id == account_id && adapter.handles_order_venue(instrument_id.venue)
            })
            .map(|adapter| adapter.client_id);

        let first = matches.next()?;

        matches.next().is_none().then_some(first)
    }

    /// Reconciles a fill report received at runtime.
    ///
    /// Finds the associated order, validates the fill, and generates an `OrderFilled` event
    /// if the fill is not a duplicate and won't cause an overfill. When `allow_overfills` is
    /// disabled and the execution client allows a reconciliation overfill, the engine raises
    /// the order quantity to the filled quantity plus this fill before applying it. An already
    /// filled order is not raised by this policy.
    ///
    /// Restores recently purged orders with their original state and trades. Defers the fill
    /// when only position fills identify the order or the report conflicts with a known order.
    /// Creates an external order from an unidentified fill so venue-initiated closures
    /// such as liquidations can update the local position without a status report.
    /// The external order's quantity can grow with each distinct fill, even after it is filled.
    ///
    /// Replayed fills update their orders only when a cached synthetic correction already covers
    /// them. Standalone reports check all strategies for the instrument and account.
    pub fn reconcile_fill_report(&mut self, report: &FillReport) {
        ReportReconciler::without_snapshot(self).handle_fill_report(report, false);
    }

    fn requires_execution_facts(&self, account_id: AccountId, instrument_id: InstrumentId) -> bool {
        self.clients.values().any(|client| {
            client.requires_durable_execution_facts()
                && client.account_id == account_id
                && client.handles_order_venue(instrument_id.venue)
        })
    }

    /// Applies an account position settlement after capture of its raw report.
    ///
    /// Returns whether the report could be reconciled against the cached account exposure.
    pub fn reconcile_position_settlement(&self, report: &FillReport) -> bool {
        if self.requires_execution_facts(report.account_id, report.instrument_id) {
            log::warn!("Position settlement cannot replace durable execution evidence");
            return false;
        }
        let result = settlement::settle_position_report(&mut self.cache.borrow_mut(), report);
        match result {
            Ok((close, positions)) if !positions.is_empty() => {
                let topic = MessagingSwitchboard::position_settlement_applied_topic();
                msgbus::publish_any(topic, report);
                self.publish_settled_positions(&close, positions);
                true
            }
            Ok(_) => true,
            Err(e) => {
                log::warn!("Cannot reconcile position settlement: {e}");
                false
            }
        }
    }

    fn reconcile_verified_fill_report(&mut self, report: &FillReport) {
        ReportReconciler::without_snapshot(self).handle_verified_fill_report(report, false);
    }

    // Resolve ownership without using an untrusted report to claim a new
    // order. Detect either alias pointing to a fact-gated client even when
    // the report supplies a conflicting account or instrument.
    fn fact_gated_report_owner(
        &self,
        account_id: AccountId,
        instrument_id: InstrumentId,
        client_order_id: Option<ClientOrderId>,
        venue_order_id: VenueOrderId,
    ) -> anyhow::Result<Option<(ClientId, ClientOrderId)>> {
        let cache = self.cache.borrow();
        let mapped = cache.client_order_id(&venue_order_id).copied();
        let gated_scope = self.requires_execution_facts(account_id, instrument_id);
        let gated_owner = [client_order_id, mapped]
            .into_iter()
            .flatten()
            .any(|order_id| {
                cache
                    .client_id(&order_id)
                    .and_then(|id| self.clients.get(id))
                    .is_some_and(|client| client.requires_durable_execution_facts())
            });

        if !gated_scope && !gated_owner {
            return Ok(None);
        }
        anyhow::ensure!(
            client_order_id.is_none() || mapped.is_none() || client_order_id == mapped,
            "conflicting fact-gated order aliases"
        );
        let order_id = client_order_id
            .or(mapped)
            .ok_or_else(|| anyhow::anyhow!("fact-gated report requires a retained native order"))?;
        let order = cache.order(&order_id).ok_or_else(|| {
            anyhow::anyhow!("fact-gated report cannot bootstrap an external order")
        })?;
        let client_id = cache.client_id(&order_id).copied().ok_or_else(|| {
            anyhow::anyhow!("fact-gated report requires retained client ownership")
        })?;
        let client = self
            .clients
            .get(&client_id)
            .ok_or_else(|| anyhow::anyhow!("fact-gated report source is not registered"))?;
        anyhow::ensure!(
            client.requires_durable_execution_facts()
                && client.account_id == account_id
                && client.handles_order_venue(instrument_id.venue)
                && order.account_id() == Some(account_id)
                && order.instrument_id() == instrument_id
                && order.venue_order_id().is_none_or(|id| id == venue_order_id),
            "fact-gated report conflicts with native order ownership"
        );
        Ok(Some((client_id, order_id)))
    }

    // Validate the entire protected bundle before any acceptance, fill, or
    // terminal status mutation. Even restored facts must pass the durable
    // barrier again; legacy v1 checkpoints alone are not acknowledgements.
    fn verify_fact_backed_reports(
        &mut self,
        order_report: Option<&OrderStatusReport>,
        fills: &[FillReport],
    ) -> anyhow::Result<()> {
        if fills.is_empty() {
            return Ok(());
        }
        let bundle_owner = order_report
            .map(|report| {
                self.fact_gated_report_owner(
                    report.account_id,
                    report.instrument_id,
                    report.client_order_id,
                    report.venue_order_id,
                )
            })
            .transpose()?
            .flatten();
        let mut source = None;
        let mut facts = Vec::new();

        for fill in fills {
            let owner = self.fact_gated_report_owner(
                fill.account_id,
                fill.instrument_id,
                fill.client_order_id,
                fill.venue_order_id,
            )?;

            if order_report.is_some() {
                anyhow::ensure!(
                    bundle_owner == owner,
                    "legacy bundle crosses fact-gated order ownership"
                );
            }
            let Some((client_id, order_id)) = owner else {
                continue;
            };

            if let Some(report) = order_report {
                anyhow::ensure!(
                    fill.account_id == report.account_id
                        && fill.instrument_id == report.instrument_id
                        && fill.venue_order_id == report.venue_order_id
                        && Some(fill.order_side) == report.order_side,
                    "legacy bundle fill conflicts with order report identity"
                );
            }
            {
                let cache = self.cache.borrow();
                let order = cache
                    .order(&order_id)
                    .ok_or_else(|| anyhow::anyhow!("missing fact-gated order"))?;
                anyhow::ensure!(
                    order.order_side() == fill.order_side,
                    "legacy fill conflicts with native order side"
                );
            }
            anyhow::ensure!(
                source.is_none_or(|id| id == client_id),
                "legacy fill bundle contains multiple execution sources"
            );
            source = Some(client_id);
            facts.push(
                self.execution_facts
                    .verified_final_report(client_id, order_id, fill)?,
            );
        }

        if let Some(client_id) = source {
            let batch = ExecutionFactBatch { client_id, facts };
            self.admit_execution_facts(&batch)?;
        }
        Ok(())
    }

    fn client_allows_reconciliation_overfill(&self, order: &OrderAny, report: &FillReport) -> bool {
        self.resolve_client_for_order(order.client_order_id(), order.instrument_id().venue)
            .is_some_and(|client| client.allows_reconciliation_overfill(order, report))
    }

    /// Reconciles a streamed [`OrderStatusReport`] paired with companion [`FillReport`]s
    /// for the same venue event.
    ///
    /// Real fills supplied by the adapter are applied first so their `trade_id` and
    /// `commission` are preserved; any residual quantity not covered by the fills is
    /// then synthesized as an inferred fill from the status report's `avg_px`, unless the client
    /// requires authoritative fills. In that case, residual quantity and dependent status transitions
    /// remain pending.
    /// Adapters use this to emit ADL / liquidation / settlement events without
    /// losing real fill metadata.
    ///
    /// Uses the same purged-order restoration rules as [`Self::reconcile_order_status_report`].
    ///
    /// A decrease in cumulative filled quantity voids retained fills only for
    /// [`OrderStatus::Voided`] reports. Authoritative snapshot corrections use
    /// [`Self::reconcile_execution_mass_status`].
    pub fn reconcile_order_with_fills(&mut self, report: &OrderStatusReport, fills: &[FillReport]) {
        ReportReconciler::without_snapshot(self).handle_order_with_fills(report, fills, false);
    }

    /// Reconciles a position status report received at runtime.
    ///
    /// Compares the venue-reported position with cached positions and logs any discrepancies.
    /// Handles both hedging (with `venue_position_id`) and netting (without) modes.
    pub fn reconcile_position_report(&mut self, report: &PositionStatusReport) {
        msgbus::publish_any(
            MessagingSwitchboard::reconciliation_raw_position_status_report_topic(),
            report,
        );

        let cache = self.cache.borrow();

        let size_precision = cache
            .instrument(&report.instrument_id)
            .map(InstrumentAny::size_precision);

        if let Some(venue_position_id) = report.venue_position_id {
            self.reconcile_position_report_hedging(report, venue_position_id, &cache);
        } else {
            self.reconcile_position_report_netting(report, &cache, size_precision);
        }
    }

    fn reconcile_position_report_hedging(
        &self,
        report: &PositionStatusReport,
        venue_position_id: PositionId,
        cache: &Cache,
    ) {
        log::debug!(
            "Reconciling HEDGE position for {}, venue_position_id={}",
            report.instrument_id,
            venue_position_id
        );

        let Some(position) = cache.position(&venue_position_id) else {
            if report.signed_decimal_qty == Decimal::ZERO {
                return;
            }

            log::error!("Cannot reconcile position: {venue_position_id} not found in cache");
            return;
        };

        let cached_signed_qty = Self::position_signed_decimal_qty(&position);
        let venue_signed_qty = report.signed_decimal_qty;

        if cached_signed_qty != venue_signed_qty {
            log::error!(
                "Position mismatch for {} {}: cached={}, venue={}",
                report.instrument_id,
                venue_position_id,
                cached_signed_qty,
                venue_signed_qty
            );
        }
    }

    fn reconcile_position_report_netting(
        &self,
        report: &PositionStatusReport,
        cache: &Cache,
        size_precision: Option<u8>,
    ) {
        log::debug!("Reconciling NET position for {}", report.instrument_id);

        let positions_open = Self::netting_positions_open_for_report(cache, report);

        let position_refs = positions_open
            .iter()
            .map(|position| &**position)
            .collect::<Vec<_>>();

        if let Some(message) =
            Self::netting_split_position_ownership_message(report, &position_refs)
        {
            log::warn!("{message}");
        }

        // Sum up cached position quantities using domain types to avoid f64 precision loss
        let cached_signed_qty: Decimal = positions_open
            .iter()
            .map(|position| Self::position_signed_decimal_qty(position))
            .sum();

        log::debug!(
            "Position report: venue_signed_qty={}, cached_signed_qty={}",
            report.signed_decimal_qty,
            cached_signed_qty
        );

        let _ = check_position_reconciliation(report, cached_signed_qty, size_precision);
    }

    fn netting_positions_open_for_report<'a>(
        cache: &'a Cache,
        report: &PositionStatusReport,
    ) -> Vec<PositionRef<'a>> {
        cache.positions_open(
            None,
            Some(&report.instrument_id),
            None,
            Some(&report.account_id),
            None,
        )
    }

    fn netting_split_position_ownership_message(
        report: &PositionStatusReport,
        positions_open: &[&Position],
    ) -> Option<String> {
        let mut strategy_ids = positions_open
            .iter()
            .map(|position| position.strategy_id.to_string())
            .collect::<Vec<_>>();
        strategy_ids.sort();
        strategy_ids.dedup();

        if strategy_ids.len() <= 1 {
            return None;
        }

        let position_details = Self::position_details(positions_open.iter().copied());

        Some(format!(
            "NETTING reconciliation found split ownership for account_id={}, instrument_id={}: \
             strategies=[{}], positions=[{}]",
            report.account_id,
            report.instrument_id,
            strategy_ids.join(", "),
            position_details
        ))
    }

    /// Reconciles an execution mass status report.
    ///
    /// Processes all order reports, fill reports, and position reports contained
    /// in the mass status. Order reports are paired with their companion fills so
    /// real trade IDs and commissions are applied before any residual inferred fill.
    /// Filled-quantity decreases generate fill voids even when no companion fills are present.
    /// Order snapshots are skipped when cached fill activity is initialized at or after
    /// collection starts (`mass_status.ts_init`); companion trades still reconcile.
    pub fn reconcile_execution_mass_status(&mut self, mass_status: &ExecutionMassStatus) {
        ReportReconciler::without_snapshot(self).reconcile_execution_mass_status(mass_status);
    }

    /// Executes a trading command by routing it to the appropriate execution client.
    pub fn execute(&self, command: TradingCommand) {
        self.execute_command(command);
    }

    /// Processes an order event, updating internal state and routing as needed.
    ///
    /// # Replayed Fills
    ///
    /// A reconciliation fill updates its order but no position when a cached position for its
    /// instrument and account:
    /// - Has a synthetic reconciliation fill later than the execution's `ts_event`.
    /// - Does not hold the fill's trade.
    ///
    /// The venue position report behind that correction already includes the fill, so this stops
    /// a venue that replays executions after a restart from doubling the position.
    /// NETTING fills check all strategies; HEDGING fills check the routed position.
    /// Ordinary private fills and price restatements still apply to positions.
    pub fn process(&mut self, event: &OrderEventAny) {
        self.handle_event(event);
    }

    /// Dispatches a first acknowledgement through the execution engine on this thread.
    pub fn dispatch_order_acknowledgement(event: &OrderAccepted) {
        let handler = get_message_bus()
            .borrow_mut()
            .endpoint_map::<OrderAccepted>()
            .get(EXEC_PROCESS_ORDER_ACKNOWLEDGEMENT.into())
            .cloned();

        let Some(handler) = handler else {
            log::error!(
                "Cannot dispatch order acknowledgement: no execution engine registered for {event}"
            );
            return;
        };

        handler.handle(event);
    }

    /// Returns the first valid acceptance with the cached client order ID.
    ///
    /// A prior acceptance, trigger, or fill makes the acknowledgement redundant,
    /// even during a pending cancel or update. A venue update that confirms
    /// submission also protects a pending command from a late acknowledgement.
    #[must_use]
    pub fn resolve_order_acknowledgement(&self, mut event: OrderAccepted) -> Option<OrderAccepted> {
        let cache = self.cache.borrow();
        let mapped_id = cache.client_order_id(&event.venue_order_id);
        let order = cache
            .order_ref(&event.client_order_id)
            .or_else(|| mapped_id.and_then(|id| cache.order_ref(id)));

        let Some(order) = order else {
            log::error!(
                "Cannot apply event to any order: {} and {} not found in the cache",
                event.client_order_id,
                event.venue_order_id,
            );
            return None;
        };

        if order.ts_accepted().is_some() || order.is_triggered() == Some(true) {
            return None;
        }

        if order.venue_order_id().is_some()
            && (order.is_pending_cancel() || order.is_pending_update())
        {
            return None;
        }

        let client_order_id = order.client_order_id();

        let account_id = order.account_id().or_else(|| {
            cache
                .client_id(&client_order_id)
                .and_then(|id| cache.account_id_for_client(id))
                .copied()
        });

        if mapped_id.is_some_and(|id| *id != client_order_id)
            || cache
                .venue_order_id(&client_order_id)
                .is_some_and(|id| *id != event.venue_order_id)
            || event.trader_id != order.trader_id()
            || event.strategy_id != order.strategy_id()
            || event.instrument_id != order.instrument_id()
            || account_id.is_some_and(|id| id != event.account_id)
        {
            log::error!(
                "Order acknowledgement conflicts with cached order {client_order_id}: {event}"
            );
            return None;
        }

        event.client_order_id = client_order_id;
        order
            .status()
            .transition(&OrderEventAny::Accepted(event))
            .ok()?;
        Some(event)
    }

    /// Projects a reconciled fill onto its order without applying position or portfolio economics.
    pub fn project_reconciliation_fill(&mut self, fill: &OrderFilled) {
        self.handle_event_with_position_application(
            &OrderEventAny::Filled(fill.clone()),
            PositionApplication::Project,
        );
    }

    /// Projects a reconciliation fill onto its order and records snapshot coverage for OTO recovery.
    ///
    /// When reconciliation replaces the lifecycle in the same batch, pass the replacement venue
    /// order ID. Its opening fill must already be applied to the position.
    pub fn project_reconciliation_fill_with_snapshot(
        &mut self,
        fill: &OrderFilled,
        replacement: Option<VenueOrderId>,
    ) {
        self.handle_event_with_position_application(
            &OrderEventAny::Filled(fill.clone()),
            PositionApplication::SnapshotCovered { replacement },
        );
    }

    /// Returns a cached position ID for a reconciliation fill without changing routing state.
    ///
    /// Requires a cached order and resolves indexed orders, explicit HEDGING IDs, and NETTING
    /// routing. Returns `None` for routing conflicts, missing positions, or unindexed HEDGING
    /// orders whose fill has no `position_id`.
    /// The destination can change before application.
    #[must_use]
    pub fn reconciliation_position_id(&self, fill: &OrderFilled) -> Option<PositionId> {
        let oms_type = self.determine_oms_type(fill);
        let indexed = self.cached_fill_position_id(fill, oms_type).ok()?;
        let cache = self.cache.borrow();
        let order = cache.order(&fill.client_order_id)?;

        let position_id = match (indexed, oms_type) {
            (Some(id), _) => id,
            (None, OmsType::Hedging) => fill.position_id?,
            (None, _) => self.determine_netting_position_id(fill, Some(&order))?,
        };

        cache.position_ref(&position_id).map(|position| position.id)
    }

    /// Starts the execution engine and all registered execution clients.
    pub fn start(&mut self) {
        for client in self.get_clients_mut() {
            if client.start().is_err() {
                log::error!("Failed to start execution client {}", client.client_id());
            }
        }

        self.start_snapshot_timer();
        self.start_purge_timers();

        log::info!("Started");
    }

    /// Stops the execution engine and all registered execution clients.
    ///
    /// Adapters are expected to be idempotent on repeated `stop()` calls
    /// (e.g. via an internal `is_stopped` guard); the backtest teardown
    /// sequence calls `stop()` more than once per run.
    pub fn stop(&mut self) {
        self.stop_clients();

        self.stop_snapshot_timer();
        self.stop_purge_timers();

        log::info!("Stopped");
    }

    /// Stops all registered execution clients without stopping the engine itself.
    pub fn stop_clients(&mut self) {
        for client in self.get_clients_mut() {
            if client.stop().is_err() {
                log::error!("Failed to stop execution client {}", client.client_id());
            }
        }
    }

    /// Resets the execution engine and all registered execution clients to initial state.
    ///
    /// Cancels engine-owned timers (snapshot, purge) but leaves timers owned by
    /// other components on the shared clock untouched.
    pub fn reset(&mut self) {
        for client in self.get_clients_mut() {
            if client.reset().is_err() {
                log::error!("Failed to reset execution client {}", client.client_id());
            }
        }

        self.cache.borrow_mut().reset();
        self.pos_id_generator.reset();
        self.execution_facts.clear();

        self.stop_snapshot_timer();
        self.stop_purge_timers();

        self.command_count.set(0);
        self.event_count = 0;
        self.report_count = 0;
        self.filtered_unclaimed_external_order_count = 0;
        log::info!("Reset");
    }

    /// Disposes of the execution engine, releasing resources from all clients and timers.
    ///
    /// Cancels engine-owned timers (snapshot, purge) but leaves timers owned by
    /// other components on the shared clock untouched.
    pub fn dispose(&mut self) {
        for client in self.get_clients_mut() {
            if client.dispose().is_err() {
                log::error!("Failed to dispose execution client {}", client.client_id());
            }
        }

        self.stop_snapshot_timer();
        self.stop_purge_timers();

        log::info!("Disposed");
    }

    /// Register an isolated dated bond cancellation route.
    ///
    /// # Errors
    /// Returns an error if it encounters missing/non-bond instruments and duplicate registration.
    pub fn register_bond_cancel_route(
        &mut self,
        instrument: InstrumentId,
        route: BondCancelRoute,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.cache
                .borrow()
                .instrument(&instrument)
                .is_some_and(|i| i.instrument_class() == InstrumentClass::Bond)
                && !self.bond_cancel_routes.contains_key(&instrument)
                && !self.has_mixed_cancel_route(instrument),
            "invalid or duplicate bond cancel route"
        );
        self.bond_cancel_routes.insert(instrument, route);
        Ok(())
    }

    /// Register single and grouped cancellation for an isolated bond wallet.
    ///
    /// # Errors
    /// Returns an error if the instrument or route is invalid or already registered.
    pub fn register_bond_cancel_lane(
        &mut self,
        instrument: InstrumentId,
        lane: BondCommandLane,
        route: BondCancelRoute,
    ) -> anyhow::Result<()> {
        self.register_bond_cancel_route(instrument, route)?;
        self.bond_cancel_lanes.insert(instrument, lane);
        Ok(())
    }

    fn route_bond_cancellations(&self, command: &TradingCommand) -> bool {
        let instrument = command.instrument_id();
        let Some(lane) = self.bond_cancel_lanes.get(&instrument) else {
            return false;
        };
        // A broker reporting settlement retains its own execution path.
        if command.client_id().is_some_and(|id| {
            self.clients
                .get(&id)
                .is_some_and(|entry| entry.client.reports_bond_settlement(instrument))
        }) || matches!(command, TradingCommand::CancelOrders(batch) if !batch.cancels.is_empty() && batch.cancels.iter().all(|cmd| {
            let account = self.cache.borrow().order(&cmd.client_order_id).and_then(|order| order.account_id());
            self.is_reported_bond(instrument, account)
        })) {
            return false;
        }
        let plan = lane.plan_cancellations(
            &self.cache.borrow(),
            command,
            self.clock.borrow().timestamp_ns(),
        );

        match plan {
            Ok(children) => {
                let route = &self.bond_cancel_routes[&instrument];

                for child in children {
                    // A previous callback can close a later target.
                    if self
                        .cache
                        .borrow()
                        .order(&child.client_order_id)
                        .is_some_and(|order| order.is_closed())
                    {
                        continue;
                    }

                    if let Err(e) = route(&child) {
                        self.reject_bond_cancel(&child, &format!("{e:#}"));
                        log::warn!("Dated bond cancellation failed: {e:#}");
                    }
                }
            }
            Err(e) => {
                log::warn!("Invalid dated bond cancellation group: {e:#}");

                if let TradingCommand::CancelOrders(batch) = command {
                    for child in &batch.cancels {
                        if self.matches_mixed_cancel(child) {
                            self.reject_bond_cancel(child, &format!("{e:#}"));
                        }
                    }
                }
            }
        }
        true
    }

    #[must_use]
    pub fn has_bond_cancel_route(&self, instrument: InstrumentId) -> bool {
        self.bond_cancel_routes.contains_key(&instrument)
    }

    fn is_reported_bond(&self, instrument: InstrumentId, account: Option<AccountId>) -> bool {
        account.is_some_and(|account| {
            self.clients.values().any(|adapter| {
                adapter.client.account_id() == account
                    && adapter.client.reports_bond_settlement(instrument)
            })
        })
    }

    fn position_from_execution(
        &self,
        instrument: &InstrumentAny,
        fill: OrderFilled,
    ) -> anyhow::Result<Position> {
        if instrument.instrument_class() == InstrumentClass::Bond
            && self.is_reported_bond(fill.instrument_id, Some(fill.account_id))
        {
            Ok(Position::from_reported_bond_fill(instrument, fill)?)
        } else {
            Ok(Position::new_checked(instrument, fill)?)
        }
    }

    /// Register the dedicated financial owner for cancellations of one futures contract.
    ///
    /// # Errors
    /// Returns an error if the operation encounters missing, incompatible, or conflicting futures
    /// routes.
    pub fn register_futures_cancel_route(
        &mut self,
        instrument: InstrumentId,
        route: BondCancelRoute,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.cache
                .borrow()
                .instrument(&instrument)
                .is_some_and(|i| i.instrument_class() == InstrumentClass::Future)
                && !self.futures_cancel_routes.contains_key(&instrument)
                && !self.has_mixed_cancel_route(instrument),
            "invalid or duplicate futures cancel route"
        );
        self.futures_cancel_routes.insert(instrument, route);
        Ok(())
    }

    pub fn has_futures_cancel_route(&self, instrument: InstrumentId) -> bool {
        self.futures_cancel_routes.contains_key(&instrument)
    }

    /// Register the exclusive mixed financial cancellation owner.
    ///
    /// # Errors
    /// Returns an error if it encounters missing/unsupported instruments or conflicting routes.
    pub fn register_mixed_cancel_route(
        &mut self,
        instrument: InstrumentId,
        route: BondCancelRoute,
    ) -> anyhow::Result<()> {
        use nautilus_model::enums::InstrumentClass;
        anyhow::ensure!(
            self.cache
                .borrow()
                .instrument(&instrument)
                .is_some_and(|i| matches!(
                    i.instrument_class(),
                    InstrumentClass::Spot
                        | InstrumentClass::Bond
                        | InstrumentClass::Future
                        | InstrumentClass::Option
                ))
                && !self.has_mixed_cancel_route(instrument)
                && !self.has_bond_cancel_route(instrument)
                && !self.has_futures_cancel_route(instrument),
            "invalid or conflicting mixed cancel route"
        );
        self.mixed_cancel_routes.insert(instrument, route);
        Ok(())
    }

    #[must_use]
    pub fn has_mixed_cancel_route(&self, instrument: InstrumentId) -> bool {
        self.mixed_cancel_routes.contains_key(&instrument)
    }

    fn reject_bond_cancel(&self, command: &CancelOrder, reason: &str) {
        let order = self.cache.borrow().order_owned(&command.client_order_id);
        let Some(order) = order else {
            return;
        };

        if !order.is_pending_cancel()
            || order.strategy_id() != command.strategy_id
            || order.trader_id() != command.trader_id
            || order.instrument_id() != command.instrument_id
        {
            return;
        }
        let now = self.clock.borrow().timestamp_ns();
        let event = OrderEventAny::CancelRejected(OrderCancelRejected::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            reason.into(),
            UUID4::new(),
            now,
            now,
            false,
            order.venue_order_id(),
            order.account_id(),
            Some(command.command_id),
        ));

        if self.update_cached_order(&event, false).is_some() {
            self.publish_order_event(&event);
        }
    }

    fn matches_mixed_cancel(&self, cmd: &CancelOrder) -> bool {
        self.cache
            .borrow()
            .order(&cmd.client_order_id)
            .is_some_and(|order| {
                order.is_pending_cancel()
                    && order.trader_id() == cmd.trader_id
                    && order.strategy_id() == cmd.strategy_id
                    && order.instrument_id() == cmd.instrument_id
                    && order.venue_order_id() == cmd.venue_order_id
                    && matches!(order.last_event(), OrderEventAny::PendingCancel(request)
                    if request.causation_id == Some(cmd.command_id))
            })
    }

    fn route_mixed_cancel(&self, route: &BondCancelRoute, cmd: &CancelOrder) {
        if let Err(e) = route(cmd)
            && self.matches_mixed_cancel(cmd)
        {
            self.deny_cancel_command(cmd, &format!("{e:#}"));
        }
    }

    fn route_mixed_cancels(&self, route: &BondCancelRoute, batch: &BatchCancelOrders) {
        // Check the whole envelope before releasing any reservation. Each
        // child then receives its own wallet acknowledgement or denial.
        let mut ids = AHashSet::new();
        let valid = batch.params.is_none()
            && batch.cancels.iter().all(|cmd| {
                ids.insert(cmd.client_order_id)
                    && cmd.instrument_id == batch.instrument_id
                    && cmd.trader_id == batch.trader_id
                    && cmd.strategy_id == batch.strategy_id
                    && cmd.client_id == batch.client_id
                    && cmd.ts_init == batch.ts_init
                    && cmd.params.is_none()
                    && self.matches_mixed_cancel(cmd)
            });

        for cmd in &batch.cancels {
            if valid {
                self.route_mixed_cancel(route, cmd);
            } else if self.matches_mixed_cancel(cmd) {
                self.deny_cancel_command(cmd, "Invalid mixed cancellation batch");
            }
        }
    }

    fn dispatch_denial(&self, submission: Option<&SubmitOrder>) -> Option<&'static str> {
        if self
            .journal_halt_probe
            .as_ref()
            .is_some_and(|halted| halted())
        {
            return Some("Event store halted");
        }

        self.persistence_check
            .and_then(|check| check(&self.cache.borrow(), submission))
    }

    fn execute_command(&self, command: TradingCommand) {
        self.command_count.set(self.command_count.get() + 1);

        if self.config.debug {
            log::debug!("{RECV}{CMD} {command}");
        }

        if let TradingCommand::CancelOrder(cmd) = &command
            && let Some(route) = self.mixed_cancel_routes.get(&cmd.instrument_id)
        {
            self.route_mixed_cancel(route, cmd);
            return;
        }

        if let TradingCommand::CancelOrders(batch) = &command
            && let Some(route) = self.mixed_cancel_routes.get(&batch.instrument_id)
        {
            self.route_mixed_cancels(route, batch);
            return;
        }

        // Refuse alternate execution entry points on mixed-owned instruments.
        // QueryAccount is the sole command without an instrument identifier.
        let mixed_owned = match &command {
            TradingCommand::QueryAccount(_) => false,
            TradingCommand::SubmitOrderList(cmd) => {
                self.has_mixed_cancel_route(cmd.instrument_id)
                    || cmd
                        .order_inits
                        .iter()
                        .any(|init| self.has_mixed_cancel_route(init.instrument_id))
            }
            TradingCommand::ModifyOrders(cmd) => {
                self.has_mixed_cancel_route(cmd.instrument_id)
                    || cmd
                        .modifies
                        .iter()
                        .any(|child| self.has_mixed_cancel_route(child.instrument_id))
            }
            TradingCommand::CancelOrders(cmd) => {
                self.has_mixed_cancel_route(cmd.instrument_id)
                    || cmd
                        .cancels
                        .iter()
                        .any(|child| self.has_mixed_cancel_route(child.instrument_id))
            }
            _ => self.has_mixed_cancel_route(command.instrument_id()),
        };

        if mixed_owned {
            let reason = "Unsupported command for mixed financial owner";

            match &command {
                TradingCommand::SubmitOrder(_) | TradingCommand::SubmitOrderList(_) => {
                    if matches!(
                        self.validate_submission(&command),
                        SubmissionValidationResult::Valid
                    ) {
                        self.deny_unroutable_command(command);
                    }
                }
                TradingCommand::ModifyOrder(cmd) => self.deny_modify_command(cmd, reason),
                TradingCommand::ModifyOrders(cmd) => {
                    for child in &cmd.modifies {
                        self.deny_modify_command(child, reason);
                    }
                }
                TradingCommand::CancelOrders(cmd) => {
                    for child in &cmd.cancels {
                        self.deny_cancel_command(child, reason);
                    }
                }
                _ => log::warn!("{reason}"),
            }
            return;
        }

        if let TradingCommand::CancelOrder(cmd) = &command
            && let Some(route) = self.futures_cancel_routes.get(&cmd.instrument_id)
        {
            if let Err(e) = route(cmd) {
                self.reject_bond_cancel(cmd, &format!("{e:#}"));
            }
            return;
        }

        if matches!(
            &command,
            TradingCommand::CancelOrders(_) | TradingCommand::CancelAllOrders(_)
        ) && self.route_bond_cancellations(&command)
        {
            return;
        }

        let is_bond_cancel = match &command {
            TradingCommand::CancelOrder(cmd) => self
                .cache
                .borrow()
                .instrument(&cmd.instrument_id)
                .is_some_and(|i| i.instrument_class() == InstrumentClass::Bond),
            _ => false,
        };

        if let TradingCommand::CancelOrder(cmd) = &command
            && is_bond_cancel
            && !self.is_reported_bond(
                cmd.instrument_id,
                self.cache
                    .borrow()
                    .order(&cmd.client_order_id)
                    .and_then(|order| order.account_id()),
            )
        {
            let result = self
                .bond_cancel_routes
                .get(&cmd.instrument_id)
                .ok_or_else(|| anyhow::anyhow!("No dated bond cancel route"))
                .and_then(|route| route(cmd));
            if let Err(e) = result {
                self.reject_bond_cancel(cmd, &format!("{e:#}"));
            }
            return;
        }

        match self.validate_submission(&command) {
            SubmissionValidationResult::Valid => {}
            SubmissionValidationResult::StaleOrder {
                client_order_id,
                status,
            } => {
                log::warn!(
                    "Skipping stale submit command for {client_order_id} in status {status}"
                );
                return;
            }
            SubmissionValidationResult::Dispatched { client_order_id } => {
                log::warn!(
                    "Skipping duplicate submit command for {client_order_id} already dispatched to an execution client"
                );
                return;
            }
            SubmissionValidationResult::Deny(reason) => {
                self.deny_submission(&command, &reason.to_string());
                return;
            }
        }

        // A writer can fail while an admitted command is waiting for dispatch.
        match &command {
            TradingCommand::SubmitOrder(cmd) => {
                if let Some(reason) = self.dispatch_denial(Some(cmd)) {
                    self.deny_submission(&command, reason);
                    return;
                }
            }
            TradingCommand::SubmitOrderList(_) => {
                if let Some(reason) = self.dispatch_denial(None) {
                    self.deny_submission(&command, reason);
                    return;
                }
            }
            TradingCommand::ModifyOrder(_) | TradingCommand::ModifyOrders(_) => {
                if let Some(reason) = self.dispatch_denial(None) {
                    self.deny_routed_command(command, reason);
                    return;
                }
            }
            _ => {}
        }

        // Status may have changed while the command waited in a queue.
        let unavailable = Self::unavailable_trading_status_at(
            &self.cache.borrow(),
            &command,
            Some(self.clock.borrow().timestamp_ns()),
        );

        if let Some(id) = unavailable {
            self.deny_routed_command(command, &format!("Trading status unavailable for {id}"));
            return;
        }

        let conflict = Self::conflicting_contract_position_at(
            &self.cache.borrow(),
            &command,
            Some(self.clock.borrow().timestamp_ns()),
        );

        if let Some(id) = conflict {
            self.deny_routed_command(
                command,
                &format!("Open position outside contract lifetime or unavailable at decision time for {id}"),
            );
            return;
        }

        let conflict = Self::conflicting_contract_order_at(
            &self.cache.borrow(),
            &command,
            Some(self.clock.borrow().timestamp_ns()),
        );

        if let Some(id) = conflict {
            self.deny_routed_command(
                command,
                &format!(
                    "Order outside contract lifetime or unavailable at decision time for {id}"
                ),
            );
            return;
        }

        let restricted = Self::restricted_order_entry(&self.cache.borrow(), &command);

        if let Some(id) = restricted {
            self.deny_routed_command(command, &format!("Order type unavailable for {id}"));
            return;
        }

        let retained = Self::retained_client_for_command(&self.cache.borrow(), &command);
        let retained_client_id = match retained {
            Ok(client_id) => client_id,
            Err(e) => {
                log::warn!("Rejected conflicting execution route: {e}");
                self.deny_unroutable_command(command);
                return;
            }
        };

        if let Some(cid) = retained_client_id.or_else(|| command.client_id())
            && self.external_clients.contains(&cid)
        {
            // A synchronous subscriber can cancel or acknowledge during publication
            match &command {
                TradingCommand::SubmitOrder(cmd) => {
                    self.cache
                        .borrow_mut()
                        .mark_orders_dispatched([cmd.client_order_id]);
                }
                TradingCommand::SubmitOrderList(cmd) => {
                    self.cache
                        .borrow_mut()
                        .mark_orders_dispatched(cmd.order_list.client_order_ids.iter().copied());
                }
                _ => {}
            }

            let topic = format!("commands.trading.{cid}");
            msgbus::publish_any(topic.into(), &command);

            if self.config.debug {
                log::debug!("Skipping execution command for external client {cid}: {command}");
            }
            return;
        }

        let client = if let Some(adapter) = self.find_client_for_command(&command) {
            adapter.client.as_ref()
        } else {
            self.deny_unroutable_command(command);

            return;
        };

        match command {
            TradingCommand::SubmitOrder(cmd) => self.handle_submit_order(client, cmd),
            TradingCommand::SubmitOrderList(cmd) => self.handle_submit_order_list(client, cmd),
            TradingCommand::ModifyOrder(cmd) => self.handle_modify_order(client, cmd),
            TradingCommand::ModifyOrders(cmd) => self.handle_batch_modify_orders(client, cmd),
            TradingCommand::CancelOrder(cmd) => self.handle_cancel_order(client, cmd),
            TradingCommand::CancelOrders(cmd) => self.handle_batch_cancel_orders(client, cmd),
            TradingCommand::CancelAllOrders(cmd) => self.handle_cancel_all_orders(client, &cmd),
            TradingCommand::QueryOrder(cmd) => self.handle_query_order(client, cmd),
            TradingCommand::QueryAccount(cmd) => self.handle_query_account(client, cmd),
        }
    }

    fn deny_unroutable_command(&self, command: TradingCommand) {
        let routing_context = Self::routing_context_for_command(&command);

        log::error!(
            "No execution client found for command: client_id={:?}, {routing_context}, command={command}",
            command.client_id(),
        );

        let reason = OrderDeniedReason::NoExecutionClient {
            client_id: command.client_id(),
            routing_context,
        }
        .to_string();

        self.deny_routed_command(command, &reason);
    }

    fn deny_routed_command(&self, command: TradingCommand, reason: &str) {
        match command {
            TradingCommand::SubmitOrder(cmd) => {
                let order = self.cache.borrow().order_owned(&cmd.client_order_id);
                if let Some(order) = order {
                    self.deny_order(&order, reason, Some(cmd.command_id));
                }
            }
            TradingCommand::SubmitOrderList(cmd) => {
                let orders: Vec<OrderAny> = self
                    .cache
                    .borrow()
                    .orders_for_ids(&cmd.order_list.client_order_ids, &cmd);

                self.deny_orders(&orders, reason, Some(cmd.command_id));
            }
            TradingCommand::ModifyOrder(cmd) => self.deny_modify_command(&cmd, reason),
            TradingCommand::ModifyOrders(cmd) => {
                for modify in &cmd.modifies {
                    self.deny_modify_command(modify, reason);
                }
            }
            TradingCommand::CancelOrder(cmd) => self.deny_cancel_command(&cmd, reason),
            TradingCommand::CancelOrders(cmd) => {
                for cancel in &cmd.cancels {
                    self.deny_cancel_command(cancel, reason);
                }
            }
            _ => {}
        }
    }

    fn validate_submission(&self, command: &TradingCommand) -> SubmissionValidationResult {
        match command {
            TradingCommand::SubmitOrder(cmd) => {
                let client_order_id = cmd.client_order_id;
                let cache = self.cache.borrow();

                if let Some(order) = cache.order(&client_order_id)
                    && !Self::has_submittable_status(&order)
                {
                    return SubmissionValidationResult::StaleOrder {
                        client_order_id,
                        status: order.status(),
                    };
                }

                if cache.is_order_dispatched(&client_order_id) {
                    return SubmissionValidationResult::Dispatched { client_order_id };
                }

                SubmissionValidationResult::Valid
            }
            TradingCommand::SubmitOrderList(cmd) => {
                let cache = self.cache.borrow();
                let client_order_ids = &cmd.order_list.client_order_ids;

                let has_ineligible_order = client_order_ids.iter().any(|client_order_id| {
                    cache.is_order_dispatched(client_order_id)
                        || cache
                            .order(client_order_id)
                            .is_some_and(|order| !Self::has_submittable_status(&order))
                });

                if !has_ineligible_order {
                    return SubmissionValidationResult::Valid;
                }

                SubmissionValidationResult::Deny(OrderDeniedReason::OrderListDenied {
                    order_list_id: cmd.order_list.id,
                })
            }
            _ => SubmissionValidationResult::Valid,
        }
    }

    fn has_submittable_status(order: &OrderAny) -> bool {
        matches!(
            order.status(),
            OrderStatus::Initialized | OrderStatus::Released
        )
    }

    // External client dispatches are recorded even when their orders are not cached
    fn is_dispatched(&self, client_order_id: ClientOrderId) -> bool {
        self.cache.borrow().is_order_dispatched(&client_order_id)
    }

    // A cached order accepts a submit command only while it has a submittable status and has not
    // already been dispatched to an execution client.
    fn is_eligible_for_submission(&self, order: &OrderAny) -> bool {
        Self::has_submittable_status(order) && !self.is_dispatched(order.client_order_id())
    }

    fn deny_submission(&self, command: &TradingCommand, reason: &str) {
        if let TradingCommand::SubmitOrder(cmd) = command {
            let cached = self.cache.borrow().order_owned(&cmd.client_order_id);

            if let Some(order) =
                cached.or_else(|| self.add_order_from_init(&cmd.order_init, cmd.position_id, cmd))
            {
                self.deny_order(&order, reason, Some(cmd.command_id));
            }
            return;
        }

        let TradingCommand::SubmitOrderList(cmd) = command else {
            return;
        };

        let cache = self.cache.borrow();
        let mut orders: Vec<OrderAny> = cmd
            .order_list
            .client_order_ids
            .iter()
            .filter_map(|client_order_id| cache.order_owned(client_order_id))
            .collect();
        drop(cache);

        for client_order_id in &cmd.order_list.client_order_ids {
            if orders
                .iter()
                .any(|order| order.client_order_id() == *client_order_id)
            {
                continue;
            }

            let Some(order_init) = cmd
                .order_inits
                .iter()
                .find(|init| init.client_order_id == *client_order_id)
            else {
                continue;
            };

            if let Some(order) = self.add_order_from_init(order_init, cmd.position_id, cmd) {
                orders.push(order);
            }
        }

        let mut eligible_orders = Vec::with_capacity(orders.len());

        for order in &orders {
            if self.is_eligible_for_submission(order) {
                eligible_orders.push(order);
            } else if Self::has_submittable_status(order) {
                log::warn!(
                    "Preserving {} already dispatched to an execution client, not denying for order list {}",
                    order.client_order_id(),
                    cmd.order_list.id,
                );
            }
        }

        if eligible_orders.is_empty() {
            log::warn!(
                "Skipping stale submit command for order list {}",
                cmd.order_list.id
            );
            return;
        }

        for order in eligible_orders {
            self.deny_order(order, reason, Some(cmd.command_id));
        }
    }

    fn routing_context_for_command(command: &TradingCommand) -> String {
        match command {
            TradingCommand::QueryAccount(cmd) => {
                let issuer = cmd.account_id.get_issuer();
                format!("account_id={}, issuer={issuer}", cmd.account_id)
            }
            _ => format!("venue={}", command.instrument_id().venue),
        }
    }

    fn retained_client_for_command(
        cache: &Cache,
        command: &TradingCommand,
    ) -> anyhow::Result<Option<ClientId>> {
        let mut selected = command.client_id();
        let mut retained = false;
        let mut check_order = |order_id, requested| {
            let origin = cache.client_id(&order_id).copied();
            for candidate in [requested, origin].into_iter().flatten() {
                anyhow::ensure!(
                    selected.is_none_or(|client_id| client_id == candidate),
                    "order {order_id} belongs to a different execution route",
                );
                selected = Some(candidate);
            }
            retained |= origin.is_some() || requested.is_some();
            Ok(())
        };

        // A broker bond was valued against a specific wallet. Never fall
        // back to a venue default if that client disappears after admission.
        let bond = !matches!(command, TradingCommand::QueryAccount(_))
            && matches!(
                cache.instrument(&command.instrument_id()),
                Some(InstrumentAny::Bond(_))
            );

        match command {
            TradingCommand::SubmitOrder(cmd) if bond => {
                check_order(cmd.client_order_id, cmd.client_id)?;
            }
            TradingCommand::SubmitOrderList(cmd) if bond => {
                for &id in &cmd.order_list.client_order_ids {
                    check_order(id, cmd.client_id)?;
                }
            }
            TradingCommand::ModifyOrder(cmd) => {
                // External subscribers may redirect a single amendment without taking
                // ownership. Never redirect a wallet-bound order or a broker route.
                if !bond
                    && let Some(target) = cmd.client_id
                    && let Some(origin) = cache.client_id(&cmd.client_order_id)
                    && [origin, &target].into_iter().all(|id| {
                        cache.is_external_exec_client(id)
                            && cache.account_id_for_client(id).is_none()
                    })
                {
                    return Ok(Some(target));
                }
                check_order(cmd.client_order_id, None)?;
            }
            TradingCommand::CancelOrder(cmd) => check_order(cmd.client_order_id, None)?,
            TradingCommand::QueryOrder(cmd) => check_order(cmd.client_order_id, None)?,
            TradingCommand::ModifyOrders(cmd) => {
                for child in &cmd.modifies {
                    check_order(child.client_order_id, child.client_id)?;
                }
            }
            TradingCommand::CancelOrders(cmd) => {
                for child in &cmd.cancels {
                    check_order(child.client_order_id, child.client_id)?;
                }
            }
            _ => {}
        }

        if bond
            && let Some(client) = selected
            && let Some(account) = cache.reported_bond_account(&client)
        {
            anyhow::ensure!(
                cache.account_id_for_client(&client) == Some(account),
                "reported bond execution account changed for {client}"
            );
            retained = true;
        }
        Ok(selected.filter(|_| retained))
    }

    /// Returns the execution client selected by the command routing rules.
    pub fn find_client_for_command(
        &self,
        command: &TradingCommand,
    ) -> Option<&ExecutionClientAdapter> {
        let cache = self.cache.borrow();
        let retained = Self::retained_client_for_command(&cache, command).ok()?;
        let id = retained.or_else(|| {
            Self::routed_client(
                &cache,
                command,
                |id| self.clients.contains_key(&id),
                |venue| self.routing_map.get(&venue).copied(),
                self.default_client_id,
            )
        })?;
        self.clients.get(&id)
    }

    fn status_unavailable_at(
        cache: &Cache,
        id: &InstrumentId,
        at: UnixNanos,
        now: Option<UnixNanos>,
    ) -> bool {
        cache.has_trading_status_gap(id)
            || (id.venue.as_str() == "MOEX"
                && cache.instrument(id).is_some_and(|instrument| {
                    !instrument.accepts_price_time(at, now.unwrap_or(at))
                        || now.is_some_and(|arrival| !instrument.contract_available_at(arrival))
                }))
            || cache
                .trading_status_recovery(id)
                .is_some_and(|(event, received)| at < event || at < received)
    }

    // Recheck the trigger and destination after each queue, including simulated network latency.
    pub(crate) fn unavailable_release(
        cache: &Cache,
        instrument_id: InstrumentId,
        trigger: Option<InstrumentId>,
        at: UnixNanos,
        now: Option<UnixNanos>,
    ) -> Option<InstrumentId> {
        trigger.into_iter().chain([instrument_id]).find(|id| {
            Self::status_unavailable_at(cache, id, at, now)
                || cache.continuous_trading_session(id).is_some_and(|session| {
                    !session.is_open || at < session.ts_event || at < session.ts_init
                })
                || cache
                    .order_grid_change(id)
                    .is_some_and(|(event, received)| at < event || at < received)
        })
    }

    /// Returns the first instrument whose status was lost or recovered after the decision,
    /// whose contract was inactive at the decision, or whose order grid changed after a local release.
    #[must_use]
    pub fn unavailable_trading_status(
        cache: &Cache,
        command: &TradingCommand,
    ) -> Option<InstrumentId> {
        Self::unavailable_trading_status_at(cache, command, None)
    }

    /// Checks the decision time and, when provided, the arrival time after a queue.
    /// Both the trigger and destination must still be active for a local release.
    #[must_use]
    pub fn unavailable_trading_status_at(
        cache: &Cache,
        command: &TradingCommand,
        now: Option<UnixNanos>,
    ) -> Option<InstrumentId> {
        let unavailable =
            |id: &InstrumentId, at: UnixNanos| Self::status_unavailable_at(cache, id, at, now);

        match command {
            TradingCommand::SubmitOrder(cmd) => {
                // A stop can be held through a gap. The emulator keeps the original
                // command timestamp but decides to release against a fresh price.
                if let Some(order) = cache.order_ref(&cmd.client_order_id)
                    && let OrderEventAny::Released(release) = order.last_event()
                    && order.init_id() == cmd.order_init.event_id
                    && release.instrument_id == cmd.instrument_id
                    && release.trader_id == cmd.trader_id
                    && release.strategy_id == cmd.strategy_id
                {
                    return Self::unavailable_release(
                        cache,
                        cmd.instrument_id,
                        order.init_event().trigger_instrument_id,
                        release.ts_init,
                        now,
                    );
                }
                unavailable(&cmd.instrument_id, cmd.ts_init).then_some(cmd.instrument_id)
            }
            TradingCommand::ModifyOrder(cmd) => {
                unavailable(&cmd.instrument_id, cmd.ts_init).then_some(cmd.instrument_id)
            }
            TradingCommand::SubmitOrderList(cmd) => std::iter::once(cmd.instrument_id)
                .chain(cmd.order_inits.iter().map(|init| init.instrument_id))
                .find(|id| unavailable(id, cmd.ts_init)),
            TradingCommand::ModifyOrders(cmd) => {
                if unavailable(&cmd.instrument_id, cmd.ts_init) {
                    return Some(cmd.instrument_id);
                }
                cmd.modifies.iter().find_map(|child| {
                    (unavailable(&child.instrument_id, child.ts_init)
                        || unavailable(&child.instrument_id, cmd.ts_init))
                    .then_some(child.instrument_id)
                })
            }
            _ => None,
        }
    }

    fn contract_account<'a>(cache: &'a Cache, command: &TradingCommand) -> Option<&'a AccountId> {
        let client = Self::retained_client_for_command(cache, command)
            .ok()?
            .or_else(|| {
                Self::routed_client(
                    cache,
                    command,
                    |id| cache.account_id_for_client(&id).is_some(),
                    |venue| cache.client_route_for_venue(&venue).copied(),
                    cache.default_client_id(),
                )
            })?;
        cache.account_id_for_client(&client)
    }

    /// Checks the original decision and outstanding orders before submission or amendment.
    #[must_use]
    pub fn conflicting_contract_order(
        cache: &Cache,
        command: &TradingCommand,
    ) -> Option<InstrumentId> {
        Self::conflicting_contract_order_at(cache, command, None)
    }

    /// Checks outstanding MOEX orders at the risk or dispatch clock.
    #[must_use]
    pub fn conflicting_contract_order_at(
        cache: &Cache,
        command: &TradingCommand,
        cutoff: Option<UnixNanos>,
    ) -> Option<InstrumentId> {
        let account = std::cell::OnceCell::new();
        let check = |init: &OrderInitialized| {
            cache.conflicting_order_contract(init).or_else(|| {
                let id = init.instrument_id;
                if id.venue.as_str() != "MOEX" {
                    return None;
                }
                let owner = account.get_or_init(|| Self::contract_account(cache, command));
                cache
                    .has_contract_order_conflict_at(&id, *owner, cutoff)
                    .then_some(id)
            })
        };
        let modification = |id| {
            let order = cache.order_ref(&id)?;
            check(order.init_event())
        };

        match command {
            TradingCommand::SubmitOrder(cmd) => check(&cmd.order_init),
            TradingCommand::SubmitOrderList(cmd) => cmd.order_inits.iter().find_map(check),
            TradingCommand::ModifyOrder(cmd) => modification(cmd.client_order_id),
            TradingCommand::ModifyOrders(cmd) => cmd
                .modifies
                .iter()
                .find_map(|child| modification(child.client_order_id)),
            _ => None,
        }
    }

    /// Checks open positions on the routed account before entry or amendment.
    /// A reused derivative symbol cannot offset exposure from an earlier issue.
    #[must_use]
    pub fn conflicting_contract_position(
        cache: &Cache,
        command: &TradingCommand,
    ) -> Option<InstrumentId> {
        Self::conflicting_contract_position_at(cache, command, None)
    }

    /// Checks the routed account's MOEX positions at the risk or dispatch clock.
    #[must_use]
    pub fn conflicting_contract_position_at(
        cache: &Cache,
        command: &TradingCommand,
        cutoff: Option<UnixNanos>,
    ) -> Option<InstrumentId> {
        let account = std::cell::OnceCell::new();
        let conflict = |id: InstrumentId| {
            if id.venue.as_str() != "MOEX" {
                return None;
            }
            let owner = account.get_or_init(|| Self::contract_account(cache, command));
            cache
                .has_contract_position_conflict_at(&id, *owner, cutoff)
                .then_some(id)
        };

        match command {
            TradingCommand::SubmitOrder(cmd) => conflict(cmd.instrument_id),
            TradingCommand::ModifyOrder(cmd) => conflict(cmd.instrument_id),
            TradingCommand::SubmitOrderList(cmd) => cmd
                .order_inits
                .iter()
                .find_map(|init| conflict(init.instrument_id)),
            TradingCommand::ModifyOrders(cmd) => cmd
                .modifies
                .iter()
                .find_map(|child| conflict(child.instrument_id)),
            _ => None,
        }
    }

    /// Returns the first instrument whose explicit entry flags prohibit this command.
    /// A locally held order is checked when the emulator releases it.
    #[must_use]
    pub fn restricted_order_entry(cache: &Cache, command: &TradingCommand) -> Option<InstrumentId> {
        let submission = |init: &OrderInitialized| {
            (init.emulation_trigger.is_none()
                && !cache
                    .order_entry_permissions(&init.instrument_id)?
                    .allows(init.order_type))
            .then_some(init.instrument_id)
        };
        let modification = |id: InstrumentId, client_order_id| {
            let permissions = cache.order_entry_permissions(&id)?;
            let order = cache.order_ref(&client_order_id)?;
            (!permissions.allows(order.order_type())).then_some(id)
        };

        match command {
            TradingCommand::SubmitOrder(cmd) => submission(&cmd.order_init),
            TradingCommand::SubmitOrderList(cmd) => cmd.order_inits.iter().find_map(submission),
            TradingCommand::ModifyOrder(cmd) => {
                modification(cmd.instrument_id, cmd.client_order_id)
            }
            TradingCommand::ModifyOrders(cmd) => cmd
                .modifies
                .iter()
                .find_map(|child| modification(child.instrument_id, child.client_order_id)),
            _ => None,
        }
    }

    fn account_id_for_command(cache: &Cache, command: &TradingCommand) -> Option<AccountId> {
        let client_order_id = match command {
            TradingCommand::QueryAccount(cmd) => return Some(cmd.account_id),
            TradingCommand::SubmitOrder(cmd) => cmd.client_order_id,
            TradingCommand::ModifyOrder(cmd) => cmd.client_order_id,
            TradingCommand::CancelOrder(cmd) => cmd.client_order_id,
            TradingCommand::SubmitOrderList(_)
            | TradingCommand::ModifyOrders(_)
            | TradingCommand::CancelOrders(_)
            | TradingCommand::CancelAllOrders(_)
            | TradingCommand::QueryOrder(_) => return None,
        };

        cache
            .order(&client_order_id)
            .and_then(|order| order.account_id())
    }

    /// Returns the execution client whose private streams currently block
    /// submission or amendment. External clients, queries and cancellations
    /// are outside this check. Route conflicts remain execution errors.
    #[must_use]
    pub fn unready_client_for_command(cache: &Cache, command: &TradingCommand) -> Option<ClientId> {
        if !cache.has_execution_stream_checks()
            || !matches!(
                command,
                TradingCommand::SubmitOrder(_)
                    | TradingCommand::SubmitOrderList(_)
                    | TradingCommand::ModifyOrder(_)
                    | TradingCommand::ModifyOrders(_)
            )
        {
            return None;
        }
        let retained = Self::retained_client_for_command(cache, command).ok()?;
        if retained
            .or_else(|| command.client_id())
            .is_some_and(|id| cache.is_external_exec_client(&id))
        {
            return None;
        }
        let client = retained.or_else(|| {
            Self::routed_client(
                cache,
                command,
                |id| cache.account_id_for_client(&id).is_some(),
                |venue| cache.client_route_for_venue(&venue).copied(),
                cache.default_client_id(),
            )
        })?;
        (cache.execution_streams_ready(client) == Some(false)).then_some(client)
    }

    // Risk reads the registration indexes in Cache. Dispatch uses the engine's
    // own registered clients and routes, with the same precedence.
    fn routed_client(
        cache: &Cache,
        command: &TradingCommand,
        registered: impl Fn(ClientId) -> bool,
        route: impl Fn(Venue) -> Option<ClientId>,
        default: Option<ClientId>,
    ) -> Option<ClientId> {
        if let Some(id) = command.client_id()
            && registered(id)
        {
            return Some(id);
        }
        let account = Self::account_id_for_command(cache, command);

        Self::fallback_client(
            account,
            Self::instrument_id_for_command(command),
            registered,
            route,
            default,
        )
    }

    // Emulated orders need the same fallback before the original stop is
    // consumed. Resolve from borrowed identities without copying a command.
    pub(crate) fn fallback_client(
        account: Option<AccountId>,
        instrument: Option<InstrumentId>,
        registered: impl Fn(ClientId) -> bool,
        route: impl Fn(Venue) -> Option<ClientId>,
        default: Option<ClientId>,
    ) -> Option<ClientId> {
        if let Some(account) = account {
            let issuer = account.get_issuer();
            let id = ClientId::from(issuer.as_str());
            if registered(id) {
                return Some(id);
            }

            if let Some(id) = route(issuer)
                && registered(id)
            {
                return Some(id);
            }
        }
        instrument
            .and_then(|instrument| route(instrument.venue))
            .filter(|id| registered(*id))
            .or(default)
    }

    const fn instrument_id_for_command(command: &TradingCommand) -> Option<InstrumentId> {
        match command {
            TradingCommand::SubmitOrder(cmd) => Some(cmd.instrument_id),
            TradingCommand::SubmitOrderList(cmd) => Some(cmd.instrument_id),
            TradingCommand::ModifyOrder(cmd) => Some(cmd.instrument_id),
            TradingCommand::ModifyOrders(cmd) => Some(cmd.instrument_id),
            TradingCommand::CancelOrder(cmd) => Some(cmd.instrument_id),
            TradingCommand::CancelOrders(cmd) => Some(cmd.instrument_id),
            TradingCommand::CancelAllOrders(cmd) => Some(cmd.instrument_id),
            TradingCommand::QueryOrder(cmd) => Some(cmd.instrument_id),
            TradingCommand::QueryAccount(_) => None,
        }
    }

    fn handle_submit_order(&self, client: &dyn ExecutionClient, cmd: SubmitOrder) {
        let client_order_id = cmd.client_order_id;
        let cached_order = { self.cache.borrow().order_owned(&client_order_id) };

        let (order, added_to_cache) = match cached_order {
            Some(order) => (order, false),
            None => {
                let Some(order) = self.add_order_from_init(&cmd.order_init, cmd.position_id, &cmd)
                else {
                    return;
                };

                (order, true)
            }
        };

        if added_to_cache && self.config.snapshot_orders {
            self.create_order_state_snapshot(&order);
        }

        let command_id = cmd.command_id;

        if let Some(reason) = Self::check_client_order_venue(client, order.instrument_id().venue)
            .or_else(|| {
                self.check_position_id_against_oms(
                    std::slice::from_ref(&order),
                    cmd.instrument_id,
                    cmd.trader_id,
                    cmd.strategy_id,
                    cmd.position_id,
                    client,
                )
            })
        {
            let reason = reason.to_string();
            self.deny_order(&order, &reason, Some(command_id));
            return;
        }

        let instrument_id = order.instrument_id();

        if !added_to_cache && self.config.snapshot_orders {
            self.create_order_state_snapshot(&order);
        }

        let has_instrument = self.cache.borrow().instrument(&instrument_id).is_some();
        if !has_instrument {
            log::error!(
                "Cannot handle submit order: no instrument found for {instrument_id}, {cmd}",
            );
            return;
        }

        let client_id = client.client_id();
        let claim_result = self
            .cache
            .borrow_mut()
            .claim_order_clients(&[(client_order_id, client_id)]);

        if let Err(e) = claim_result {
            let reason = OrderDeniedReason::ValidationFailed {
                detail: format!(
                    "Failed to claim execution client {client_id} for {client_order_id}: {e}"
                ),
            }
            .to_string();

            self.deny_order(&order, &reason, Some(command_id));
            return;
        }

        // Preparing the order and claiming its route can itself enqueue writes.
        if let Some(reason) = self.dispatch_denial(Some(&cmd)) {
            self.deny_order(&order, reason, Some(cmd.command_id));
            return;
        }

        if self.config.manage_own_order_books {
            self.add_to_own_order_book(&order);
        }

        log_info!("Submit {order}", color = LogColor::Blue);

        if let Err(e) = client.submit_order(cmd) {
            let reason = OrderDeniedReason::SubmitFailed {
                detail: e.to_string(),
            }
            .to_string();

            self.deny_order(&order, &reason, Some(command_id));
            return;
        }

        self.cache
            .borrow_mut()
            .mark_orders_dispatched([client_order_id]);
    }

    fn handle_submit_order_list(&self, client: &dyn ExecutionClient, cmd: SubmitOrderList) {
        let command_id = cmd.command_id;
        let (orders, added_client_order_ids) = self.load_order_list_orders(&cmd);
        self.snapshot_order_list_orders(&orders, &added_client_order_ids, true);

        if let Some(reason) = self.validate_order_list_submission(client, &cmd, &orders) {
            let reason = reason.to_string();
            self.deny_orders(&orders, &reason, Some(command_id));
            return;
        }

        self.snapshot_order_list_orders(&orders, &added_client_order_ids, false);

        let has_instrument = self.cache.borrow().instrument(&cmd.instrument_id).is_some();
        if !has_instrument {
            log::error!(
                "Cannot handle submit order list: no instrument found for {}, {cmd}",
                cmd.instrument_id,
            );
            return;
        }

        let client_id = client.client_id();
        let claims = orders
            .iter()
            .map(|order| (order.client_order_id(), client_id))
            .collect::<Vec<_>>();

        let claim_result = self.cache.borrow_mut().claim_order_clients(&claims);
        if let Err(e) = claim_result {
            let reason = OrderDeniedReason::ValidationFailed {
                detail: format!(
                    "Failed to claim execution client {client_id} for order list {}: {e}",
                    cmd.order_list.id,
                ),
            }
            .to_string();

            self.deny_orders(&orders, &reason, Some(command_id));
            return;
        }

        // Preparing the order and claiming its route can itself enqueue writes.
        if let Some(reason) = self.dispatch_denial(None) {
            self.deny_orders(&orders, reason, Some(command_id));
            return;
        }

        if self.config.manage_own_order_books {
            for order in &orders {
                self.add_to_own_order_book(order);
            }
        }

        log_info!("Submit {}", cmd.order_list, color = LogColor::Blue);

        if let Err(e) = client.submit_order_list(cmd) {
            log::error!(
                "Error submitting order list to client {}",
                client.client_id()
            );

            let reason = OrderDeniedReason::SubmitFailed {
                detail: e.to_string(),
            }
            .to_string();

            self.deny_orders(&orders, &reason, Some(command_id));
            return;
        }

        self.cache
            .borrow_mut()
            .mark_orders_dispatched(orders.iter().map(Order::client_order_id));
    }

    fn check_client_order_venue(
        client: &dyn ExecutionClient,
        order_venue: Venue,
    ) -> Option<OrderDeniedReason> {
        if client.handles_order_venue(order_venue) {
            return None;
        }

        let client_id = client.client_id();
        let client_venue = client.venue();
        Some(OrderDeniedReason::ClientVenueMismatch {
            client_id,
            order_venue,
            client_venue,
        })
    }

    fn load_order_list_orders(
        &self,
        cmd: &SubmitOrderList,
    ) -> (Vec<OrderAny>, AHashSet<ClientOrderId>) {
        let mut orders = Vec::with_capacity(cmd.order_list.client_order_ids.len());
        let mut added_client_order_ids = AHashSet::new();

        for client_order_id in &cmd.order_list.client_order_ids {
            let cached_order = { self.cache.borrow().order_owned(client_order_id) };

            if let Some(order) = cached_order {
                orders.push(order);
                continue;
            }

            let Some(order_init) = cmd
                .order_inits
                .iter()
                .find(|init| init.client_order_id == *client_order_id)
            else {
                log::error!(
                    "Cannot handle submit order list: order not found in cache and no initialization event for {client_order_id}, {cmd}"
                );
                continue;
            };

            let Some(order) = self.add_order_from_init(order_init, cmd.position_id, cmd) else {
                continue;
            };

            added_client_order_ids.insert(order.client_order_id());
            orders.push(order);
        }

        (orders, added_client_order_ids)
    }

    fn validate_order_list_submission(
        &self,
        client: &dyn ExecutionClient,
        cmd: &SubmitOrderList,
        orders: &[OrderAny],
    ) -> Option<OrderDeniedReason> {
        if orders.len() != cmd.order_list.client_order_ids.len() {
            return Some(OrderDeniedReason::OrderListIncomplete {
                order_list_id: cmd.order_list.id,
            });
        }

        if let Some(reason) = Self::check_client_order_venue(client, cmd.instrument_id.venue) {
            return Some(reason);
        }

        let is_uniform_instrument = orders
            .iter()
            .all(|o| o.instrument_id() == cmd.instrument_id);

        if let Some(position_id) = cmd.position_id
            && !is_uniform_instrument
        {
            return Some(OrderDeniedReason::InvalidPositionId {
                position_id,
                detail: "not valid for a mixed-instrument order list; a position belongs to a single instrument"
                    .to_string(),
            });
        }

        self.check_position_id_against_oms(
            orders,
            cmd.instrument_id,
            cmd.trader_id,
            cmd.strategy_id,
            cmd.position_id,
            client,
        )
    }

    fn snapshot_order_list_orders(
        &self,
        orders: &[OrderAny],
        added_client_order_ids: &AHashSet<ClientOrderId>,
        newly_added: bool,
    ) {
        if !self.config.snapshot_orders {
            return;
        }

        for order in orders {
            if added_client_order_ids.contains(&order.client_order_id()) == newly_added {
                self.create_order_state_snapshot(order);
            }
        }
    }

    fn add_order_from_init(
        &self,
        order_init: &OrderInitialized,
        position_id: Option<PositionId>,
        context: &dyn Display,
    ) -> Option<OrderAny> {
        let client_order_id = order_init.client_order_id;
        let order = match OrderAny::from_events(vec![OrderEventAny::Initialized(
            order_init.clone(),
        )]) {
            Ok(order) => order,
            Err(e) => {
                log::error!(
                    "Cannot reconstruct order from initialization event for {client_order_id}: {e}, {context}"
                );
                return None;
            }
        };

        if let Err(e) = self
            .cache
            .borrow_mut()
            .add_order(order.clone(), position_id, None, true)
        {
            log::error!(
                "Cannot add reconstructed order to cache for {client_order_id}: {e}, {context}"
            );
            return None;
        }

        Some(order)
    }

    fn handle_modify_order(&self, client: &dyn ExecutionClient, cmd: ModifyOrder) {
        let venue_str = cmd
            .venue_order_id
            .map_or_else(String::new, |venue_order_id| format!(" {venue_order_id}"));

        log_info!(
            "Modify {}{venue_str}",
            cmd.client_order_id,
            color = LogColor::Blue
        );

        let command_id = cmd.command_id;
        if client.modify_order(cmd).is_err() {
            log::error!(
                "Error modifying order: client {}, command {command_id}",
                client.client_id()
            );
        }
    }

    fn handle_batch_modify_orders(&self, client: &dyn ExecutionClient, cmd: BatchModifyOrders) {
        let command_id = cmd.command_id;
        if client.batch_modify_orders(cmd).is_err() {
            log::error!(
                "Error batch modifying orders: client {}, command {command_id}",
                client.client_id()
            );
        }
    }

    fn handle_cancel_order(&self, client: &dyn ExecutionClient, cmd: CancelOrder) {
        let venue_str = cmd
            .venue_order_id
            .map_or_else(String::new, |venue_order_id| format!(" {venue_order_id}"));

        log_info!(
            "Cancel {}{venue_str}",
            cmd.client_order_id,
            color = LogColor::Blue
        );

        let command_id = cmd.command_id;
        if client.cancel_order(cmd).is_err() {
            log::error!(
                "Error canceling order: client {}, command {command_id}",
                client.client_id()
            );
        }
    }

    fn handle_cancel_all_orders(&self, client: &dyn ExecutionClient, command: &CancelAllOrders) {
        let client_id = client.client_id();
        let account_id = client.account_id();
        let algorithm_commands = self.plan_cancel_all_orders(command, client_id, account_id);
        let venue_command = Self::create_cancel_all_child(command, client_id);
        let emulator_command = Self::create_cancel_all_child(command, client_id);
        let side_str = command
            .order_side
            .map_or_else(|| " ".to_string(), |order_side| format!(" {order_side} "));

        log_info!("Cancel all{side_str}orders", color = LogColor::Blue);

        let command_id = command.command_id;

        if client.cancel_all_orders(venue_command).is_err() {
            log::error!(
                "Error canceling all orders: client {}, command {command_id}",
                client.client_id()
            );
        }

        msgbus::send_trading_command(
            MessagingSwitchboard::order_emulator_execute(),
            TradingCommand::CancelAllOrders(emulator_command),
        );

        for (exec_algorithm_id, algorithm_command) in algorithm_commands {
            let algorithm_command_id = algorithm_command.command_id;
            self.cache
                .borrow_mut()
                .mark_cancel_all_derived_command(algorithm_command_id);
            let endpoint = format!("{exec_algorithm_id}.execute");
            msgbus::send_any(
                endpoint.into(),
                &TradingCommand::CancelOrder(algorithm_command),
            );
            self.cache
                .borrow_mut()
                .take_cancel_all_derived_command(&algorithm_command_id);
        }
    }

    fn plan_cancel_all_orders(
        &self,
        command: &CancelAllOrders,
        client_id: ClientId,
        account_id: AccountId,
    ) -> Vec<(ExecAlgorithmId, CancelOrder)> {
        let targets = self.collect_cancel_all_targets(command, client_id, account_id);

        let claims_succeeded = targets.claims.is_empty()
            || match self.cache.borrow_mut().claim_order_clients(&targets.claims) {
                Ok(()) => true,
                Err(e) => {
                    log::error!(
                        "Cannot scope local cancel-all orders to execution client {client_id}: {e}"
                    );
                    false
                }
            };
        let correlation_id = command.correlation_id.or(Some(command.command_id));
        let mut algorithm_commands = Vec::new();

        for (exec_algorithm_id, order, needs_claim) in targets.algorithm_orders {
            if needs_claim && !claims_succeeded {
                continue;
            }

            let child = CancelOrder::new(
                command.trader_id,
                Some(client_id),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                order.venue_order_id(),
                UUID4::new(),
                command.ts_init,
                command.params.clone(),
                correlation_id,
                Some(command.command_id),
            );

            algorithm_commands.push((exec_algorithm_id, child));
        }

        algorithm_commands.sort_by_key(|(exec_algorithm_id, command)| {
            (*exec_algorithm_id, command.client_order_id)
        });

        algorithm_commands.dedup_by_key(|(_, command)| command.client_order_id);

        algorithm_commands
    }

    fn collect_cancel_all_targets(
        &self,
        command: &CancelAllOrders,
        client_id: ClientId,
        account_id: AccountId,
    ) -> CancelAllTargets {
        let mut claims = Vec::new();
        let mut algorithm_orders = Vec::new();
        let cache = self.cache.borrow();
        for order in cache.orders_active_local_refs(
            None,
            Some(&command.instrument_id),
            None,
            None,
            command.order_side,
        ) {
            if order.account_id().is_some_and(|id| id != account_id) {
                continue;
            }

            let client_order_id = order.client_order_id();
            let needs_claim = match cache.client_id(&client_order_id) {
                Some(id) if *id == client_id => false,
                None if command.client_id.is_none() => true,
                _ => continue,
            };

            if !order.is_emulated() && order.emulation_trigger().is_none() {
                let Some(exec_algorithm_id) = order.exec_algorithm_id() else {
                    continue;
                };

                let candidate = (exec_algorithm_id, order.cloned(), needs_claim);
                algorithm_orders.push(candidate);
            }

            if needs_claim {
                claims.push((client_order_id, client_id));
            }
        }

        CancelAllTargets {
            claims,
            algorithm_orders,
        }
    }

    fn create_cancel_all_child(command: &CancelAllOrders, client_id: ClientId) -> CancelAllOrders {
        CancelAllOrders::new(
            command.trader_id,
            Some(client_id),
            command.strategy_id,
            command.instrument_id,
            command.order_side,
            UUID4::new(),
            command.ts_init,
            command.params.clone(),
            command.correlation_id.or(Some(command.command_id)),
            Some(command.command_id),
        )
    }

    fn handle_batch_cancel_orders(&self, client: &dyn ExecutionClient, cmd: BatchCancelOrders) {
        let client_order_ids: Vec<ClientOrderId> = cmd
            .cancels
            .iter()
            .map(|cancel| cancel.client_order_id)
            .collect();

        log_info!(
            "Batch cancel orders {client_order_ids:?}",
            color = LogColor::Blue
        );

        let command_id = cmd.command_id;
        if client.batch_cancel_orders(cmd).is_err() {
            log::error!(
                "Error batch canceling orders: client {}, command {command_id}",
                client.client_id()
            );
        }
    }

    fn handle_query_account(&self, client: &dyn ExecutionClient, cmd: QueryAccount) {
        log_info!("Query {}", cmd.account_id, color = LogColor::Blue);

        let command_id = cmd.command_id;
        if client.query_account(cmd).is_err() {
            log::warn!(
                "Error querying account: client {}, command {command_id}",
                client.client_id()
            );
        }
    }

    fn handle_query_order(&self, client: &dyn ExecutionClient, cmd: QueryOrder) {
        log_info!("Query {}", cmd.client_order_id, color = LogColor::Blue);

        let command_id = cmd.command_id;
        if client.query_order(cmd).is_err() {
            log::warn!(
                "Error querying order: client {}, command {command_id}",
                client.client_id()
            );
        }
    }

    fn create_order_state_snapshot(&self, order: &OrderAny) {
        if self.config.debug {
            log::debug!("Creating order state snapshot for {order}");
        }

        let cache = self.cache.borrow();
        if cache.has_backing()
            && let Err(e) = cache.snapshot_order_state(order)
        {
            log::warn!("Failed to snapshot order state: {e}");
        }
    }

    fn create_position_state_snapshot(&self, position: &Position, open_only: bool) {
        Self::publish_position_state_snapshot(
            &self.clock,
            &self.cache,
            self.config.debug,
            position,
            open_only,
        );
    }

    fn publish_position_state_snapshot(
        clock: &Rc<RefCell<dyn Clock>>,
        cache: &Rc<RefCell<Cache>>,
        debug: bool,
        position: &Position,
        open_only: bool,
    ) {
        if debug {
            log::debug!("Creating position state snapshot for {position}");
        }

        let ts_snapshot = clock.borrow().timestamp_ns();
        let unrealized_pnl = cache.borrow().calculate_unrealized_pnl(position);

        let snapshot = PositionStateSnapshot {
            position: position.clone(),
            unrealized_pnl,
            ts_snapshot,
        };

        let topic = switchboard::get_snapshot_position_topic(position.id);
        msgbus::publish_any(topic, &snapshot);

        let has_backing = cache.borrow().has_backing();
        if has_backing
            && let Err(e) = cache.borrow_mut().snapshot_position_state(
                position,
                ts_snapshot,
                unrealized_pnl,
                Some(open_only),
            )
        {
            log::warn!("Failed to snapshot position state: {e}");
        }
    }

    fn handle_event(&mut self, event: &OrderEventAny) {
        self.handle_event_with_fact_authority(event, FillAuthority::Native);
    }

    fn handle_event_with_fact_authority(
        &mut self,
        event: &OrderEventAny,
        authority: FillAuthority,
    ) {
        let application = self.position_application(event);
        self.handle_event_with_position_application_authority(event, application, authority);
    }

    fn position_application(&self, event: &OrderEventAny) -> PositionApplication {
        match event {
            OrderEventAny::Filled(fill)
                if fill.reconciliation && self.fill_precedes_reconciliation_snapshot(fill) =>
            {
                PositionApplication::SnapshotCovered { replacement: None }
            }
            _ => PositionApplication::Apply,
        }
    }

    fn fill_precedes_reconciliation_snapshot(&self, fill: &OrderFilled) -> bool {
        let oms_type = self.determine_oms_type(fill);
        let cache = self.cache.borrow();

        if cache
            .order(&fill.client_order_id)
            .is_some_and(|order| is_fill_price_restatement(&order, fill))
        {
            return false;
        }

        let is_covered = |position: &Position| {
            position.account_id == fill.account_id
                && position.instrument_id == fill.instrument_id
                && fill_precedes_reconciled_position(&cache, position, fill.trade_id, fill.ts_event)
        };

        if oms_type != OmsType::Hedging {
            let positions = cache.positions_refs(
                None,
                Some(&fill.instrument_id),
                None,
                Some(&fill.account_id),
                None,
            );
            return positions.into_iter().any(|position| is_covered(&position));
        }

        let Ok(indexed) = self.cached_fill_position_id(fill, oms_type) else {
            return false;
        };

        let Some(order) = cache.order(&fill.client_order_id) else {
            return false;
        };

        let Some(position_id) = indexed
            .or(fill.position_id)
            .or_else(|| self.cached_hedging_position_id(fill, &order))
        else {
            return false;
        };

        cache
            .position_ref(&position_id)
            .is_some_and(|position| is_covered(&position))
    }

    // All native fills, including reconciliation-generated and synthetic
    // events, enter through the same gate before changing any projections.
    fn verify_fact_gated_event(
        &mut self,
        event: &OrderEventAny,
        application: &PositionApplication,
        authority: FillAuthority,
    ) -> anyhow::Result<()> {
        use nautilus_model::reports::FillCommission;
        let allow_nonfinal = matches!(authority, FillAuthority::QuantityOnly);
        let report_id = match authority {
            FillAuthority::VerifiedReport(id) => Some(id),
            FillAuthority::Native | FillAuthority::QuantityOnly => None,
        };
        let fill = match event {
            OrderEventAny::Filled(fill) => fill,
            OrderEventAny::FillVoided(voided) => {
                let owner = self.fact_gated_report_owner(
                    voided.account_id,
                    voided.instrument_id,
                    Some(voided.client_order_id),
                    voided.venue_order_id,
                )?;
                anyhow::ensure!(
                    owner.is_none(),
                    "fact-gated execution correction requires explicit journal reconciliation"
                );
                return Ok(());
            }
            _ => return Ok(()),
        };
        let Some((client_id, order_id)) = self.fact_gated_report_owner(
            fill.account_id,
            fill.instrument_id,
            Some(fill.client_order_id),
            fill.venue_order_id,
        )?
        else {
            return Ok(());
        };
        anyhow::ensure!(
            matches!(application, PositionApplication::Apply),
            "fact-gated execution cannot be projected without position accounting"
        );
        {
            let cache = self.cache.borrow();
            let order = cache
                .order(&order_id)
                .ok_or_else(|| anyhow::anyhow!("missing fact-gated order"))?;
            let instrument = cache
                .instrument(&fill.instrument_id)
                .ok_or_else(|| anyhow::anyhow!("missing fact-gated instrument"))?;
            anyhow::ensure!(
                fill.trader_id == order.trader_id()
                    && fill.strategy_id == order.strategy_id()
                    && fill.order_side == order.order_side()
                    && fill.order_type == order.order_type()
                    && order.venue_order_id() == Some(fill.venue_order_id)
                    && fill.currency == instrument.quote_currency()
                    && fill.causation_id == report_id
                    && (report_id.is_none() || fill.reconciliation)
                    && if allow_nonfinal {
                        fill.info.as_ref().is_some_and(|info| {
                            info.len() == 1
                                && info.get(&Ustr::from(DEFERRED_COMMISSION_KEY))
                                    == Some(&Ustr::from("true"))
                        })
                    } else {
                        fill.info.is_none()
                    }
                    && !is_synthetic_position_fill(&cache, fill)
                    && !is_fill_price_restatement(&order, fill),
                "native event conflicts with fact-gated order or carries synthetic/correction metadata"
            );
        }
        let (source, fact) = self
            .execution_facts
            .retained_fill(fill.account_id, fill.instrument_id, fill.trade_id)
            .ok_or_else(|| anyhow::anyhow!("missing independently admitted execution fact"))?;
        anyhow::ensure!(
            *source == client_id
                && fact.client_order_id.is_none_or(|id| id == order_id)
                && fact.venue_order_id == fill.venue_order_id
                && fact.order_side == fill.order_side
                && fact.last_qty == fill.last_qty
                && fact.last_px == fill.last_px
                && fact.liquidity_side == fill.liquidity_side
                && fact.ts_event == fill.ts_event,
            "native fill conflicts with retained execution identity"
        );
        let fact = fact.clone();
        match fact.commission {
            FillCommission::Final(fee) => {
                anyhow::ensure!(
                    fill.commission == Some(fee),
                    "native fill conflicts with final execution commission"
                );
            }
            FillCommission::Unknown | FillCommission::Provisional(_) => {
                anyhow::ensure!(
                    allow_nonfinal && fill.commission.is_none(),
                    "nonfinal execution must use the dedicated quantity-only route"
                );
            }
        }
        // An optional venue position is authoritative. Otherwise a final
        // fill cannot introduce a caller-selected HEDGING position ID.
        if let Some(position_id) = fact.venue_position_id {
            anyhow::ensure!(
                fill.position_id == Some(position_id),
                "native fill conflicts with retained venue position"
            );
        } else if !allow_nonfinal && fill.position_id.is_some() {
            let oms = self.determine_oms_type(fill);
            if oms == OmsType::Hedging {
                let indexed = self
                    .cached_fill_position_id(fill, oms)
                    .map_err(|()| anyhow::anyhow!("conflicting native position route"))?;
                anyhow::ensure!(
                    fill.position_id == indexed,
                    "native fill cannot select an unverified hedging position"
                );
            }
        }
        self.admit_execution_facts(&ExecutionFactBatch {
            client_id,
            facts: vec![fact],
        })?;
        Ok(())
    }

    fn handle_event_with_position_application(
        &mut self,
        event: &OrderEventAny,
        application: PositionApplication,
    ) -> bool {
        self.handle_event_with_position_application_authority(
            event,
            application,
            FillAuthority::Native,
        )
    }

    fn handle_event_with_position_application_authority(
        &mut self,
        event: &OrderEventAny,
        application: PositionApplication,
        authority: FillAuthority,
    ) -> bool {
        let applied = match self.verify_fact_gated_event(event, &application, authority) {
            Ok(()) => self.apply_order_event(event, application),
            Err(e) => {
                log::warn!("Fact-gated native event rejected: {e:#}");
                false
            }
        };

        // Negative acknowledgment for clients awaiting application of an enqueued fill or void.
        // The declined event itself is the acknowledgment; each drop site logs its reason.
        if matches!(application, PositionApplication::Apply)
            && !applied
            && matches!(
                event,
                OrderEventAny::Filled(_) | OrderEventAny::FillVoided(_)
            )
        {
            let topic = switchboard::get_order_fill_declined_topic(event.instrument_id());
            msgbus::publish_order_event(topic, event);
        }

        applied
    }

    /// Applies an order event, returning whether it was applied and published.
    fn apply_order_event(
        &mut self,
        event: &OrderEventAny,
        application: PositionApplication,
    ) -> bool {
        // Native bond execution observations belong to the dated financial
        // ledger. Never let a percent quote enter immediate fill accounting.
        if (self.has_mixed_cancel_route(event.instrument_id())
            || self.has_futures_cancel_route(event.instrument_id())
            || self
                .cache
                .borrow()
                .instrument(&event.instrument_id())
                .is_some_and(|instrument| {
                    instrument.instrument_class() == InstrumentClass::Bond
                        && !self.is_reported_bond(event.instrument_id(), event.account_id())
                }))
            && !matches!(
                event,
                OrderEventAny::Denied(_)
                    | OrderEventAny::Rejected(_)
                    | OrderEventAny::CancelDenied(_)
                    | OrderEventAny::ModifyDenied(_)
                    | OrderEventAny::CancelRejected(_)
                    | OrderEventAny::ModifyRejected(_)
            )
        {
            log::error!(
                "Rejecting generic dated order event; dedicated financial routing required"
            );
            return false;
        }

        if let OrderEventAny::Filled(fill) = event
            && fill.last_qty.is_zero()
        {
            log::warn!("Skipping zero-quantity fill event: {fill}");
            return false;
        }

        self.event_count += 1;

        if self.config.debug {
            log::debug!("{RECV}{EVT} {event}");
        }

        if self.publish_absent_order_denial(event) {
            return true;
        }

        let client_order_id = match self.resolve_event_client_order_id(event) {
            EventOrderResolution::Matched(client_order_id) => client_order_id,
            EventOrderResolution::OrderlessLegFill => {
                let OrderEventAny::Filled(fill) = event else {
                    return false;
                };

                return self.handle_leg_fill_without_order(fill.clone());
            }
            EventOrderResolution::NotFound => return false,
        };

        let event = if event.client_order_id() == client_order_id {
            event.clone()
        } else {
            event.clone().with_client_order_id(client_order_id)
        };

        match event {
            OrderEventAny::Filled(fill) => self.apply_order_fill(fill, application),
            OrderEventAny::FillVoided(voided) => self.apply_order_fill_void(voided, application),
            _ => {
                if self.update_cached_order(&event, true).is_some() {
                    self.publish_order_event(&event);
                }

                true
            }
        }
    }

    fn resolve_event_client_order_id(&self, event: &OrderEventAny) -> EventOrderResolution {
        let event_client_order_id = event.client_order_id();
        if self.cache.borrow().order_exists(&event_client_order_id) {
            return EventOrderResolution::Matched(event_client_order_id);
        }

        let leg_fill = match event {
            OrderEventAny::Filled(fill) if self.is_leg_fill(fill) => Some(fill),
            _ => None,
        };

        let cache = self.cache.borrow();

        if leg_fill.is_none() {
            log::warn!(
                "Order with {event_client_order_id} not found in the cache to apply {event}"
            );
        }

        let Some(venue_order_id) = event.venue_order_id() else {
            log::error!(
                "Cannot apply event to any order: {event_client_order_id} not found in the cache with no VenueOrderId"
            );
            return EventOrderResolution::NotFound;
        };

        let mapped_id = cache.client_order_id(&venue_order_id).copied();
        if let Some(client_order_id) = mapped_id
            && cache.order_exists(&client_order_id)
        {
            log::info!("Order with {client_order_id} was found in the cache");
            return EventOrderResolution::Matched(client_order_id);
        }

        if let Some(fill) = leg_fill {
            log::info!(
                "Processing leg fill without corresponding order: {} for instrument {}",
                fill.client_order_id,
                fill.instrument_id
            );
            return EventOrderResolution::OrderlessLegFill;
        }

        match mapped_id {
            Some(client_order_id) => log::error!(
                "Cannot apply event to any order: {client_order_id} and {venue_order_id} not found in cache",
            ),
            None => log::error!(
                "Cannot apply event to any order: {event_client_order_id} and {venue_order_id} not found in the cache",
            ),
        }

        EventOrderResolution::NotFound
    }

    fn apply_order_fill(
        &mut self,
        mut fill: OrderFilled,
        application: PositionApplication,
    ) -> bool {
        let client_order_id = fill.client_order_id;
        let apply_position = matches!(application, PositionApplication::Apply);

        let Some(order_before_fill) = self.cache.borrow().order_owned(&client_order_id) else {
            log::error!("Cannot apply fill: order {client_order_id} not found in the cache");
            return false;
        };

        let configured_oms_type = self.determine_oms_type(&fill);

        let Ok(position_id) =
            self.determine_position_id(&fill, configured_oms_type, &order_before_fill)
        else {
            return false;
        };

        let previous = previous_fill(&order_before_fill, &fill);
        let restatement = previous.is_some();
        let affects_quantity = fill_affects_quantity(apply_position, restatement);
        if affects_quantity
            && position_id.is_none()
            && !self
                .load_fill_instrument(&fill.instrument_id)
                .is_some_and(|instrument| instrument.is_spread())
        {
            return false;
        }

        let oms_type = position_id
            .and_then(|id| self.cache.borrow().oms_type(&id))
            .unwrap_or(configured_oms_type);

        fill.position_id = position_id;
        let validation = if apply_position {
            self.validate_fill_for_order(&order_before_fill, &fill)
        } else {
            self.validate_fill_for_order_projection(&order_before_fill, &fill)
        };

        if validation.is_err() {
            return false;
        }

        if affects_quantity
            && let Some(position_id) = position_id
            && !self.validate_fill_for_external_position(
                &order_before_fill,
                &fill,
                oms_type,
                position_id,
            )
        {
            return false;
        }

        self.record_oto_fill_coverage(&order_before_fill, &mut fill, oms_type, application);
        fill.position_id = application
            .position_id(oms_type, position_id)
            .filter(|_| previous.is_none_or(|prior| prior.position_id.is_some()));

        let event = OrderEventAny::Filled(fill.clone());

        let Some(order) = self.update_cached_order(&event, false) else {
            return false;
        };

        let position_events = if apply_position {
            self.handle_order_fill(&order, fill, oms_type, restatement)
        } else {
            Vec::new()
        };

        self.publish_order_event(&event);
        self.publish_position_events(position_events);
        true
    }

    fn apply_order_fill_void(
        &self,
        mut voided: OrderFillVoided,
        application: PositionApplication,
    ) -> bool {
        let client_order_id = voided.client_order_id;

        let Some(order_before_void) = self.cache.borrow().order_owned(&client_order_id) else {
            log::error!("Cannot apply fill void: order {client_order_id} not found");
            return false;
        };

        let original_fill =
            order_before_void
                .events_ref()
                .iter()
                .find_map(|candidate| match candidate {
                    OrderEventAny::Filled(fill) if fill.trade_id == voided.trade_id => Some(fill),
                    _ => None,
                });

        if voided.position_id.is_none() {
            voided.position_id = original_fill.and_then(|fill| fill.position_id);
        }

        let event = OrderEventAny::FillVoided(voided.clone());

        let mut validated_order = order_before_void.clone();
        match validated_order.apply(event.clone()) {
            Ok(()) => {}
            Err(OrderError::DuplicateFillVoid(trade_id)) => {
                log::warn!("Duplicate fill void rejected at order level: trade_id={trade_id}");
                return false;
            }
            Err(e) => {
                log::error!("Cannot apply fill void to order: {e}");
                return false;
            }
        }

        let corrected_positions = if matches!(application, PositionApplication::Apply)
            && let Some(fill) = original_fill
            && fill.position_id.is_some()
            && !self.skips_settled_position_change(
                "Fill void",
                voided.account_id,
                voided.instrument_id,
                voided.trade_id,
            ) {
            match self.prepare_order_fill_void_positions(&order_before_void, &voided, fill.event_id)
            {
                Ok(positions) => positions,
                Err(e) => {
                    log::error!("Cannot apply fill void to positions: {e}");
                    return false;
                }
            }
        } else {
            Vec::new()
        };

        let Some(position_events) =
            self.apply_order_fill_void_positions(corrected_positions, &voided)
        else {
            return false;
        };

        if self.update_cached_order(&event, true).is_none() {
            return false;
        }

        if original_fill.is_some() {
            let portfolio_endpoint = MessagingSwitchboard::portfolio_update_order();
            msgbus::send_order_event(portfolio_endpoint, event.clone());
        }

        self.publish_order_event(&event);
        self.publish_position_events(position_events);
        true
    }

    fn record_oto_fill_coverage(
        &self,
        order: &OrderAny,
        fill: &mut OrderFilled,
        oms_type: OmsType,
        application: PositionApplication,
    ) {
        if !fill.reconciliation
            || oms_type == OmsType::Hedging
            || order.contingency_type() != Some(ContingencyType::Oto)
        {
            return;
        }

        let covering_fill_id = match application {
            PositionApplication::Correction(id) => Some(id),
            PositionApplication::SnapshotCovered { replacement } => {
                self.snapshot_covering_fill_id(fill, replacement)
            }
            PositionApplication::Apply | PositionApplication::Project => None,
        };

        let covering_fill_id = covering_fill_id.as_ref().map_or("", UUID4::as_str);
        fill.info.get_or_insert_with(Default::default).insert(
            Ustr::from(SNAPSHOT_COVERING_FILL_ID),
            Ustr::from(covering_fill_id),
        );
    }

    fn snapshot_covering_fill_id(
        &self,
        fill: &OrderFilled,
        replacement: Option<VenueOrderId>,
    ) -> Option<UUID4> {
        let cache = self.cache.borrow();
        let position_id = fill.position_id.as_ref()?;
        let position = cache.position_ref(position_id)?;
        if !position.is_open()
            || position.account_id != fill.account_id
            || position.instrument_id != fill.instrument_id
        {
            return None;
        }

        let opening = position.events.first()?;

        if let Some(replacement) = replacement {
            // The replacement timestamp immediately precedes the first fill it covers
            return (opening.venue_order_id == replacement && opening.ts_event < fill.ts_event)
                .then_some(opening.event_id);
        }

        if fill.ts_event < position.ts_opened
            && (is_lifecycle_replacement_fill(opening)
                || !is_synthetic_position_fill(&cache, opening))
        {
            return None;
        }

        snapshot_covering_fill(&cache, &position, fill.trade_id, fill.ts_event)
            .map(|snapshot| snapshot.event_id)
    }

    fn apply_order_fill_void_positions(
        &self,
        corrected_positions: Vec<CorrectedPosition>,
        voided: &OrderFillVoided,
    ) -> Option<Vec<PositionEvent>> {
        let mut position_events = Vec::new();

        for CorrectedPosition {
            position,
            corrected_qty,
            absorbed_prior_cycles,
            closed_cycles_pnl,
        } in corrected_positions
        {
            if let Err(e) = self.cache.borrow_mut().update_position(&position) {
                log::error!("Cannot apply fill void to position {}: {e}", position.id);
                return None;
            }

            if absorbed_prior_cycles {
                log::info!(
                    "Settling archived NETTING cycles rebuilt by fill void {} for position {}: realized={closed_cycles_pnl:?}",
                    voided.trade_id,
                    position.id,
                );

                self.cache
                    .borrow_mut()
                    .settle_position_snapshots(&position, closed_cycles_pnl);
            }

            if self.config.snapshot_positions {
                self.create_position_state_snapshot(&position, false);
            }

            position_events.push(Self::create_fill_void_position_event(
                &position,
                voided,
                corrected_qty,
            ));
        }

        Some(position_events)
    }

    fn handle_leg_fill_without_order(&mut self, mut fill: OrderFilled) -> bool {
        let Some(instrument) = self.load_fill_instrument(&fill.instrument_id) else {
            return false;
        };

        if let Err(e) = self.cache.borrow().try_account(&fill.account_id) {
            log::error!("Cannot handle leg fill: {e}, {fill}");
            return false;
        }

        let oms_type = self.determine_oms_type(&fill);

        let Some(position_id) = self.determine_leg_fill_position_id(&fill, oms_type) else {
            return false;
        };

        fill.position_id = Some(position_id);

        if !self.validate_fill_for_position(position_id, &fill) {
            return false;
        }

        let duplicate_position_fill = self.position_contains_trade_id(position_id, fill.trade_id);

        let event = OrderEventAny::Filled(fill.clone());

        if duplicate_position_fill {
            log::warn!(
                "Duplicate leg fill: {} trade_id={} already applied to position {}, skipping",
                fill.client_order_id,
                fill.trade_id,
                position_id
            );
            return false;
        }

        let portfolio_endpoint = MessagingSwitchboard::portfolio_update_order();
        msgbus::send_order_event(portfolio_endpoint, event.clone());
        let position_events = self.handle_position_update(&instrument, fill, oms_type);
        self.publish_order_event(&event);
        self.publish_position_events(position_events);

        true
    }

    fn determine_leg_fill_position_id(
        &mut self,
        fill: &OrderFilled,
        oms_type: OmsType,
    ) -> Option<PositionId> {
        let cache = self.cache.borrow();
        let cached_position_id = cache.position_id(&fill.client_order_id()).copied();
        drop(cache);

        if let Some(position_id) = cached_position_id {
            if let Some(fill_position_id) = fill.position_id
                && fill_position_id != position_id
            {
                log::warn!(
                    "Incorrect position ID assigned to leg fill: \
                     cached={position_id}, assigned={fill_position_id}; \
                     re-assigning from cache",
                );
            }

            return Some(position_id);
        }

        match oms_type {
            OmsType::Hedging => Some(
                self.orderless_hedging_leg_position_id(fill)
                    .or(fill.position_id)
                    .unwrap_or_else(|| self.pos_id_generator.generate(fill.strategy_id, false)),
            ),
            _ => self.determine_netting_position_id(fill, None),
        }
    }

    fn orderless_hedging_leg_position_id(&self, fill: &OrderFilled) -> Option<PositionId> {
        if !self.is_leg_fill(fill) {
            return None;
        }

        let cache = self.cache.borrow();
        if cache.order_exists(&fill.client_order_id()) {
            return None;
        }

        let matching_positions: Vec<PositionId> = cache
            .positions_open(
                Some(&fill.instrument_id.venue),
                Some(&fill.instrument_id),
                Some(&fill.strategy_id),
                Some(&fill.account_id),
                None,
            )
            .iter()
            .filter(|position| position.opening_order_id == fill.client_order_id)
            .map(|position| position.id)
            .collect();

        match matching_positions.as_slice() {
            [position_id] => Some(*position_id),
            [] => None,
            _ => {
                log::warn!(
                    "Cannot uniquely correlate HEDGING leg fill {} to an orderless position: \
                     found {} positions with opening_order_id={}",
                    fill.trade_id,
                    matching_positions.len(),
                    fill.client_order_id,
                );
                None
            }
        }
    }

    fn is_leg_fill(&self, fill: &OrderFilled) -> bool {
        if !fill.client_order_id.as_str().contains("-LEG-")
            && !fill.venue_order_id.as_str().contains("-LEG-")
        {
            return false;
        }

        self.load_fill_instrument(&fill.instrument_id)
            .is_some_and(|instrument| !instrument.is_spread())
    }

    fn determine_oms_type(&self, fill: &OrderFilled) -> OmsType {
        self.resolve_oms_type(
            fill.strategy_id,
            fill.client_order_id,
            fill.account_id,
            &fill.instrument_id,
        )
    }

    fn check_position_id_against_oms(
        &self,
        orders: &[OrderAny],
        instrument_id: InstrumentId,
        trader_id: TraderId,
        strategy_id: StrategyId,
        position_id: Option<PositionId>,
        client: &dyn ExecutionClient,
    ) -> Option<OrderDeniedReason> {
        let cache = self.cache.borrow();
        let oms = cache.resolve_oms_type(strategy_id, Some(client.client_id()));

        if oms == OmsType::Hedging {
            // A custom ID may start a new cycle. Once a position exists,
            // both the request and the cached order must belong to its owner.
            for order in orders {
                let linked = position_id_for_order(&cache, order);
                let Some(target) = position_id.or(linked) else {
                    continue;
                };

                if linked.is_some_and(|id| id != target) {
                    return Some(OrderDeniedReason::InvalidPositionId {
                        position_id: target,
                        detail: "conflicts with the cached order position".to_string(),
                    });
                }
                let Some(position) = cache.position_ref(&target) else {
                    continue;
                };

                if position.instrument_id != order.instrument_id()
                    || (position_id.is_some() && position.instrument_id != instrument_id)
                    || position.account_id != client.account_id()
                    || position.strategy_id != strategy_id
                    || position.trader_id != trader_id
                    || order.strategy_id() != strategy_id
                    || order.trader_id() != trader_id
                    || cache.oms_type(&target) != Some(OmsType::Hedging)
                {
                    return Some(OrderDeniedReason::InvalidPositionId {
                        position_id: target,
                        detail: "HEDGING position ownership or instrument mismatch".to_string(),
                    });
                }
            }
        }

        if oms != OmsType::Netting {
            return None;
        }
        let position_id = position_id?;
        let expected = netting_position_id(instrument_id, strategy_id);
        if position_id == expected {
            if strategy_id.is_external()
                && let Some(position) = cache.position_ref(&position_id)
                && position.instrument_id != instrument_id
            {
                return Some(OrderDeniedReason::InvalidPositionId {
                    position_id,
                    detail: format!(
                        "position belongs to {}, order targets {instrument_id}",
                        position.instrument_id
                    ),
                });
            }

            return None;
        }

        let alternative = if strategy_id.is_external() {
            let account_id = client.account_id();
            if position_id == external_netting_position_id(instrument_id, account_id)
                && cache.position_ref(&position_id).is_some_and(|position| {
                    position.account_id == account_id
                        && position.instrument_id == instrument_id
                        && position.strategy_id == strategy_id
                        && cache.oms_type(&position_id) == Some(OmsType::Netting)
                })
            {
                return None;
            }

            " or a recovered EXTERNAL NETTING position for the submitting account"
        } else {
            ""
        };

        Some(OrderDeniedReason::InvalidPositionId {
            position_id,
            detail: format!(
                "not valid for NETTING OMS; expected '{expected}'{alternative} (use HEDGING for custom position IDs)"
            ),
        })
    }

    fn determine_position_id(
        &mut self,
        fill: &OrderFilled,
        oms_type: OmsType,
        order: &OrderAny,
    ) -> Result<Option<PositionId>, ()> {
        let cached_position_id = self.cached_fill_position_id(fill, oms_type)?;
        if let Some(position_id) = cached_position_id {
            if self.config.debug {
                log::debug!("Assigned {position_id} to {}", fill.client_order_id());
            }

            if !self.validate_fill_for_position(position_id, fill) {
                return Err(());
            }

            return Ok(Some(position_id));
        }

        let position_id = match (oms_type, fill.position_id) {
            (OmsType::Hedging, Some(position_id)) => Some(position_id),
            (OmsType::Hedging, None) => Some(self.determine_hedging_position_id(fill, order)),
            _ => self.determine_netting_position_id(fill, Some(order)),
        };

        let Some(position_id) = position_id else {
            return Ok(None);
        };

        if !self.validate_fill_for_position(position_id, fill) {
            return Err(());
        }

        self.index_exec_spawn_position(order, position_id);

        Ok(Some(position_id))
    }

    fn cached_fill_position_id(
        &self,
        fill: &OrderFilled,
        oms_type: OmsType,
    ) -> Result<Option<PositionId>, ()> {
        let cache = self.cache.borrow();

        let flip = match (oms_type == OmsType::Hedging)
            .then(|| cache.hedging_flip_position_ids(fill.client_order_id))
            .transpose()
        {
            Ok(flip) => flip.flatten(),
            Err(e) => {
                log::error!("Cannot route hedging fill {}: {e}", fill.trade_id);
                return Err(());
            }
        };

        let cached_position_id = flip
            .map(|ids| ids[1])
            .or_else(|| cache.position_id(&fill.client_order_id()).copied());
        drop(cache);

        if self.config.debug {
            log::debug!(
                "Determining position ID for {}, position_id={:?}",
                fill.client_order_id(),
                cached_position_id,
            );
        }

        if let Some(cached_position_id) = cached_position_id
            && let Some(fill_position_id) = fill.position_id
            && cached_position_id != fill_position_id
        {
            if oms_type == OmsType::Hedging
                && !flip.is_some_and(|ids| ids.contains(&fill_position_id))
            {
                log::error!(
                    "Cannot apply hedging fill {} for {}: venue position ID {fill_position_id} conflicts with cached position ID {cached_position_id}",
                    fill.trade_id,
                    fill.client_order_id(),
                );

                return Err(());
            }

            if oms_type != OmsType::Hedging {
                log::warn!(
                    "Incorrect position ID assigned to fill: \
                     cached={cached_position_id}, assigned={fill_position_id}; \
                     re-assigning from cache",
                );
            }
        }

        Ok(cached_position_id)
    }

    fn index_exec_spawn_position(&self, order: &OrderAny, position_id: PositionId) {
        if order.exec_algorithm_id().is_some()
            && let Some(exec_spawn_id) = order.exec_spawn_id()
        {
            let cache = self.cache.borrow();

            let Some(primary) = cache.order_owned(&exec_spawn_id) else {
                log::warn!(
                    "Primary exec spawn order {exec_spawn_id} not found, \
                     skipping position ID propagation"
                );
                return;
            };
            let primary_already_indexed = cache.position_id(&primary.client_order_id()).is_some();
            drop(cache);

            if primary.position_id().is_none() && !primary_already_indexed {
                if let Some(mut primary_mut) = self.cache.borrow_mut().order_mut(&exec_spawn_id) {
                    primary_mut.set_position_id(Some(position_id));
                }
                let _ = self.cache.borrow_mut().add_position_id(
                    &position_id,
                    &primary.instrument_id().venue,
                    &primary.client_order_id(),
                    &primary.strategy_id(),
                );
                log::debug!("Assigned primary order {position_id}");
            }
        }
    }

    /// Returns whether `fill` may be applied to the position assigned to `position_id`.
    ///
    /// Only `instrument_id` is compared. A position's instrument never changes, and a fill
    /// for another instrument would be priced with this position's precision, multiplier,
    /// currencies, and PnL rules.
    ///
    /// `account_id` and `strategy_id` are deliberately NOT compared, because each has a
    /// legitimate mismatch path. Netting position IDs are `{instrument_id}-{strategy_id}`,
    /// so two accounts trading one instrument under one strategy share a position ID.
    /// External order claims can be handed to a successor strategy while the predecessor's
    /// positions stay cached, so a later venue fill can carry the new strategy against them.
    fn validate_fill_for_position(&self, position_id: PositionId, fill: &OrderFilled) -> bool {
        let cache = self.cache.borrow();
        let Some(position) = cache.position_ref(&position_id) else {
            return true;
        };

        if position.instrument_id != fill.instrument_id {
            log::error!(
                "Cannot apply fill {} to position {position_id}: instrument_id mismatch, expected={}, received={}",
                fill.trade_id,
                position.instrument_id,
                fill.instrument_id
            );
            return false;
        }

        true
    }

    fn validate_fill_for_external_position(
        &self,
        order: &OrderAny,
        fill: &OrderFilled,
        oms_type: OmsType,
        position_id: PositionId,
    ) -> bool {
        if oms_type != OmsType::Netting || !order.is_reduce_only() {
            return true;
        }

        let cache = self.cache.borrow();

        let Some(position) = cache.position_ref(&position_id) else {
            return true;
        };

        // A settled position takes no further fills, so only the order applies this one
        if position.is_settled() {
            return true;
        }

        if position.strategy_id.is_external()
            && position.strategy_id != fill.strategy_id
            && (position.account_id != fill.account_id
                || !position.is_opposite_side(fill.order_side)
                || fill.last_qty > position.quantity)
        {
            log::error!(
                "Cannot apply reduce-only fill {} to external NETTING position {position_id}: \
                 account, side, or quantity does not match the open position",
                fill.trade_id,
            );
            return false;
        }

        true
    }

    fn determine_hedging_position_id(
        &mut self,
        fill: &OrderFilled,
        order: &OrderAny,
    ) -> PositionId {
        if let Some(position_id) = self.cached_hedging_position_id(fill, order) {
            return position_id;
        }

        // Generate new position ID
        let position_id = self.pos_id_generator.generate(fill.strategy_id, false);

        if self.config.debug {
            log::debug!("Generated {} for {}", position_id, fill.client_order_id());
        }
        position_id
    }

    fn cached_hedging_position_id(
        &self,
        fill: &OrderFilled,
        order: &OrderAny,
    ) -> Option<PositionId> {
        let cache = self.cache.borrow();

        if let Some(position_id) = order.exec_spawn_id().and_then(|spawn_id| {
            cache
                .orders_for_exec_spawn(&spawn_id)
                .into_iter()
                .find_map(|order| order.position_id())
        }) {
            return Some(position_id);
        }

        if !order.is_reduce_only() {
            return None;
        }

        let mut candidates = cache
            .positions_open(
                None,
                Some(&fill.instrument_id),
                Some(&fill.strategy_id),
                Some(&fill.account_id),
                None,
            )
            .into_iter()
            .filter(|position| position.is_opposite_side(fill.order_side));
        let position = candidates.next()?;
        if candidates.next().is_some() || !order.would_reduce_only(position.side, position.quantity)
        {
            return None;
        }

        Some(position.id)
    }

    fn determine_netting_position_id(
        &self,
        fill: &OrderFilled,
        order: Option<&OrderAny>,
    ) -> Option<PositionId> {
        let cache = self.cache.borrow();
        let external = fill.strategy_id.is_external();
        let position_id = if external {
            cache.external_netting_position_id(fill.instrument_id, fill.account_id)
        } else {
            Some(netting_position_id(fill.instrument_id, fill.strategy_id))
        };

        if !external
            && order.is_some_and(|order| order.is_reduce_only())
            && !position_id
                .and_then(|id| cache.position_ref(&id))
                .is_some_and(|position| position.is_open())
        {
            let mut candidates = cache
                .positions_open(
                    None,
                    Some(&fill.instrument_id),
                    Some(&StrategyId::external()),
                    Some(&fill.account_id),
                    None,
                )
                .into_iter()
                .filter(|position| {
                    position.is_opposite_side(fill.order_side)
                        && cache.oms_type(&position.id) == Some(OmsType::Netting)
                });

            if let Some(position) = candidates.next()
                && candidates.next().is_none()
                && fill.last_qty <= position.quantity
            {
                return Some(position.id);
            }
        }

        if position_id.is_none() {
            log::warn!(
                "Cannot route automatic EXTERNAL NETTING fill {} for {}/{}",
                fill.trade_id,
                fill.instrument_id,
                fill.account_id,
            );
        }

        position_id
    }

    fn validate_fill_for_order(&self, order: &OrderAny, fill: &OrderFilled) -> anyhow::Result<()> {
        if order.is_duplicate_fill(fill) {
            log::warn!(
                "Duplicate fill: {} trade_id={} already applied, skipping",
                order.client_order_id(),
                fill.trade_id
            );
            anyhow::bail!("Duplicate fill");
        }

        if is_fill_price_restatement(order, fill) {
            return Ok(());
        }

        if let Some(position_id) = fill.position_id
            && self.position_contains_trade_id(position_id, fill.trade_id)
        {
            log::warn!(
                "Duplicate fill: {} trade_id={} already applied to position {}, skipping",
                order.client_order_id(),
                fill.trade_id,
                position_id
            );
            anyhow::bail!("Duplicate position fill");
        }

        self.check_overfill(order, fill)
    }

    fn validate_fill_for_order_projection(
        &self,
        order: &OrderAny,
        fill: &OrderFilled,
    ) -> anyhow::Result<()> {
        if order.is_duplicate_fill(fill) {
            anyhow::bail!("Duplicate fill");
        }

        if is_fill_price_restatement(order, fill) {
            return Ok(());
        }

        self.check_overfill(order, fill)
    }

    fn position_contains_trade_id(&self, position_id: PositionId, trade_id: TradeId) -> bool {
        self.cache
            .borrow()
            .position(&position_id)
            .is_some_and(|position| position.trade_ids.contains(&trade_id))
    }

    fn update_cached_order(
        &self,
        event: &OrderEventAny,
        send_portfolio_update: bool,
    ) -> Option<OrderAny> {
        let result = { self.cache.borrow_mut().update_order(event) };

        let order = match result {
            Ok(order) => order,
            Err(e) => {
                self.handle_order_update_error(event, &e);
                return None;
            }
        };

        // The client's first status transition closes the dispatch window
        if !Self::has_submittable_status(&order) {
            self.cache
                .borrow_mut()
                .clear_order_dispatch(&event.client_order_id());
        }

        if self.config.manage_own_order_books && should_handle_own_book_order(&order) {
            let needs_own_book = {
                self.cache
                    .borrow()
                    .own_order_book(&order.instrument_id())
                    .is_none()
            };

            if needs_own_book {
                self.cache.borrow_mut().update_own_order_book(&order);
            }
        }

        if self.config.debug {
            log::debug!("{SEND}{EVT} {event}");
        }

        if self.config.snapshot_orders {
            self.create_order_state_snapshot(&order);
        }

        if send_portfolio_update {
            self.send_order_update_to_portfolio(event);
        }

        Some(order)
    }

    fn handle_order_update_error(&self, event: &OrderEventAny, e: &anyhow::Error) {
        let client_order_id = event.client_order_id();

        match e.downcast_ref::<OrderError>() {
            Some(OrderError::InvalidStateTransition) => {
                // A non-fill event that fails to apply to an already-closed order is an
                // expected venue race (e.g. a place reject then a stream cancel for the same
                // order), not an anomaly. A dropped fill stays at warn even on a closed order,
                // since it represents real, possibly lost, execution.
                let already_closed = self
                    .cache
                    .borrow()
                    .order(&client_order_id)
                    .is_some_and(|o| o.is_closed());

                if already_closed && !matches!(event, OrderEventAny::Filled(_)) {
                    log::debug!("InvalidStateTrigger: {e}, did not apply {event}");
                } else {
                    log::warn!("InvalidStateTrigger: {e}, did not apply {event}");
                }
            }
            Some(OrderError::DuplicateFill(trade_id)) => {
                log::warn!(
                    "Duplicate fill rejected at order level: trade_id={trade_id}, did not apply {event}"
                );
            }
            Some(OrderError::DuplicateFillVoid(trade_id)) => {
                log::warn!(
                    "Duplicate fill void rejected at order level: trade_id={trade_id}, did not apply {event}"
                );
            }
            _ => {
                log::error!("Error applying event: {e}, did not apply {event}");

                // Failed updates leave the order unchanged, so only terminal events need cleanup
                if matches!(
                    event,
                    OrderEventAny::Denied(_)
                        | OrderEventAny::Rejected(_)
                        | OrderEventAny::Canceled(_)
                        | OrderEventAny::Expired(_)
                ) {
                    log::warn!(
                        "Terminal event {event} failed to apply to {client_order_id}, forcing cleanup from own book"
                    );
                    self.cache
                        .borrow_mut()
                        .force_remove_from_own_order_book(&client_order_id);
                }
            }
        }
    }

    fn send_order_update_to_portfolio(&self, event: &OrderEventAny) {
        let is_wallet = event.account_id().is_some_and(|account_id| {
            self.cache
                .borrow()
                .account(&account_id)
                .is_some_and(|account| account.account_type() == AccountType::Wallet)
        });
        let send_to_portfolio = match event {
            OrderEventAny::Filled(fill) => self
                .cache
                .borrow()
                .account(&fill.account_id)
                .is_none_or(|account| !account.is_margin_account()),
            OrderEventAny::Accepted(_)
            | OrderEventAny::Canceled(_)
            | OrderEventAny::Expired(_)
            | OrderEventAny::Rejected(_)
            | OrderEventAny::Updated(_) => true,
            OrderEventAny::Submitted(_)
            | OrderEventAny::Triggered(_)
            | OrderEventAny::PendingUpdate(_)
            | OrderEventAny::PendingCancel(_)
            | OrderEventAny::ModifyDenied(_)
            | OrderEventAny::ModifyRejected(_)
            | OrderEventAny::CancelDenied(_)
            | OrderEventAny::CancelRejected(_)
            | OrderEventAny::FillVoided(_) => is_wallet,
            _ => false,
        };

        if send_to_portfolio {
            let portfolio_endpoint = MessagingSwitchboard::portfolio_update_order();
            msgbus::send_order_event(portfolio_endpoint, event.clone());
        }
    }

    fn publish_order_event(&self, event: &OrderEventAny) {
        let topic = switchboard::get_event_order_topic(event.strategy_id());
        msgbus::publish_order_event(topic, event);

        #[rustfmt::skip]
        let topic = match event {
            OrderEventAny::Submitted(_) => switchboard::get_order_submitted_topic(event.instrument_id()),
            OrderEventAny::Rejected(_) => switchboard::get_order_rejected_topic(event.instrument_id()),
            OrderEventAny::PendingUpdate(_) => switchboard::get_order_pending_update_topic(event.instrument_id()),
            OrderEventAny::PendingCancel(_) => switchboard::get_order_pending_cancel_topic(event.instrument_id()),
            OrderEventAny::ModifyDenied(_) => switchboard::get_order_modify_denied_topic(event.instrument_id()),
            OrderEventAny::ModifyRejected(_) => switchboard::get_order_modify_rejected_topic(event.instrument_id()),
            OrderEventAny::CancelDenied(_) => switchboard::get_order_cancel_denied_topic(event.instrument_id()),
            OrderEventAny::CancelRejected(_) => switchboard::get_order_cancel_rejected_topic(event.instrument_id()),
            OrderEventAny::Canceled(_) => switchboard::get_order_canceled_topic(event.instrument_id()),
            OrderEventAny::FillVoided(_) => switchboard::get_order_fill_voided_topic(event.instrument_id()),
            // Keep Filled out of this generic fanout: handle_order_fill publishes the instrument
            // topic, while leg fills stay on the strategy topic.
            _ => return,
        };

        msgbus::publish_order_event(topic, event);
    }

    fn publish_position_events(&self, events: Vec<PositionEvent>) {
        for event in events {
            let strategy_id = match &event {
                PositionEvent::PositionOpened(event) => event.strategy_id,
                PositionEvent::PositionChanged(event) => event.strategy_id,
                PositionEvent::PositionClosed(event) => event.strategy_id,
                PositionEvent::PositionAdjusted(event) => event.strategy_id,
            };
            let topic = switchboard::get_event_position_topic(strategy_id);
            msgbus::publish_position_event(topic, &event);
        }
    }

    fn check_overfill(&self, order: &OrderAny, fill: &OrderFilled) -> anyhow::Result<()> {
        if order.is_fill_report_order() {
            return Ok(());
        }

        let potential_filled = order
            .filled_qty()
            .checked_add(fill.last_qty)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Order fill quantity overflowed Quantity raw bounds for {}: {} + {}",
                    order.client_order_id(),
                    order.filled_qty(),
                    fill.last_qty
                )
            })?;

        if potential_filled <= order.quantity() {
            return Ok(());
        }

        let quantity_limit = order.pending_fill_quantity_limit();

        let Some(potential_overfill) = potential_filled
            .checked_sub(quantity_limit)
            .filter(|overfill| overfill.is_positive())
        else {
            return Ok(());
        };

        if self.config.allow_overfills {
            log::warn!(
                "Order overfill detected: {} potential_overfill={}, current_filled={}, last_qty={}, quantity={}",
                order.client_order_id(),
                potential_overfill,
                order.filled_qty(),
                fill.last_qty,
                quantity_limit
            );
        } else {
            let msg = format!(
                "Order overfill rejected: {} potential_overfill={}, current_filled={}, last_qty={}, quantity={}. \
                Set `allow_overfills=true` in ExecutionEngineConfig to allow overfills.",
                order.client_order_id(),
                potential_overfill,
                order.filled_qty(),
                fill.last_qty,
                quantity_limit
            );
            log::warn!("{msg}");
            anyhow::bail!("{msg}");
        }

        Ok(())
    }

    fn handle_order_fill(
        &mut self,
        order: &OrderAny,
        fill: OrderFilled,
        oms_type: OmsType,
        restatement: bool,
    ) -> Vec<PositionEvent> {
        let Some(instrument) = self.load_fill_instrument(&fill.instrument_id) else {
            return Vec::new();
        };

        let is_margin_account = {
            let cache = self.cache.borrow();
            let account = match cache.try_account(&fill.account_id) {
                Ok(account) => account,
                Err(e) => {
                    log::error!("Cannot handle order fill: {e}, {fill}");
                    return Vec::new();
                }
            };

            account.is_margin_account()
        };

        // Margin combo fills update order state only; price restatements do not change quantity
        if !restatement && (!is_margin_account || !instrument.is_spread()) {
            let portfolio_endpoint = MessagingSwitchboard::portfolio_update_order();
            msgbus::send_order_event(portfolio_endpoint, OrderEventAny::Filled(fill.clone()));
        }

        let (position, position_events) = if instrument.is_spread() {
            (None, Vec::new())
        } else {
            let position_events = if restatement {
                self.restate_open_position_price(&fill)
            } else {
                self.handle_position_update(&instrument, fill.clone(), oms_type)
            };

            let position = fill.position_id.and_then(|position_id| {
                self.cache
                    .borrow()
                    .position(&position_id)
                    .map(|position| position.clone_without_events())
            });

            (position, position_events)
        };

        if !position_events.is_empty() {
            self.index_netting_fill(order, &fill, oms_type, position.as_ref());
        }

        // Spread fills can trigger contingent orders without creating a position to link
        if order.contingency_type() == Some(ContingencyType::Oto)
            && let Some(position) = position
            && position.is_open()
        {
            self.link_contingent_orders(order, position.id);
        }

        let topic = switchboard::get_order_filled_topic(fill.instrument_id);
        let event = OrderEventAny::Filled(fill);
        msgbus::publish_order_event(topic, &event);

        position_events
    }

    fn link_contingent_orders(&self, order: &OrderAny, position_id: PositionId) {
        for client_order_id in order.linked_order_ids().unwrap_or_default() {
            // Release the order cell before indexing the link in the cache
            let (venue, contingent_id, strategy_id) = {
                let mut cache = self.cache.borrow_mut();

                let Some(mut contingent) = cache.order_mut(client_order_id) else {
                    continue;
                };

                if contingent.position_id().is_some() {
                    continue;
                }

                contingent.set_position_id(Some(position_id));

                (
                    contingent.instrument_id().venue,
                    contingent.client_order_id(),
                    contingent.strategy_id(),
                )
            };

            if let Err(e) = self.cache.borrow_mut().add_position_id(
                &position_id,
                &venue,
                &contingent_id,
                &strategy_id,
            ) {
                log::error!("Failed to add position ID: {e}");
            }
        }
    }

    fn load_fill_instrument(&self, instrument_id: &InstrumentId) -> Option<InstrumentAny> {
        if let Some(instrument) = self.cache.borrow().instrument(instrument_id) {
            return Some(instrument.clone());
        }

        let loaded = self.cache.borrow_mut().load_instrument(instrument_id);
        match loaded {
            Ok(Some(instrument)) => Some(instrument),
            Ok(None) => {
                log::error!("Cannot handle fill: no instrument found for {instrument_id}");
                None
            }
            Err(e) => {
                log::error!("Cannot load instrument {instrument_id} for fill: {e}");
                None
            }
        }
    }

    fn index_netting_fill(
        &self,
        order: &OrderAny,
        fill: &OrderFilled,
        oms_type: OmsType,
        position: Option<&Position>,
    ) {
        let Some(position) = position else { return };
        if oms_type != OmsType::Netting || position.account_id != fill.account_id {
            return;
        }
        // Opening a position indexes the first order. A subsequent fill
        // changes the same position in place without adding its order ID.
        let external_reduction = order.is_reduce_only() && position.strategy_id.is_external();
        if !external_reduction
            && (position.strategy_id != order.strategy_id()
                || position.trader_id != order.trader_id()
                || self
                    .cache
                    .borrow()
                    .position_id(&fill.client_order_id)
                    .is_some())
        {
            return;
        }

        if let Err(e) = self.cache.borrow_mut().add_position_id(
            &position.id,
            &fill.instrument_id.venue,
            &fill.client_order_id,
            &position.strategy_id,
        ) {
            log::error!("Failed to index netting position for filled order: {e}");
        }
    }

    fn prepare_order_fill_void_positions(
        &self,
        order: &OrderAny,
        event: &OrderFillVoided,
        source_event_id: UUID4,
    ) -> anyhow::Result<Vec<CorrectedPosition>> {
        let positions: Vec<Position> = {
            let cache = self.cache.borrow();

            let strategy_id = event
                .position_id
                .and_then(|id| cache.position_ref(&id))
                .filter(|position| {
                    order.is_reduce_only()
                        && position.strategy_id.is_external()
                        && cache.oms_type(&position.id) == Some(OmsType::Netting)
                })
                .map_or(event.strategy_id, |position| position.strategy_id);

            cache
                .positions(
                    None,
                    Some(&event.instrument_id),
                    Some(&strategy_id),
                    Some(&event.account_id),
                    None,
                )
                .into_iter()
                .map(|position| position.cloned())
                .collect()
        };

        position::prepare_fill_void_positions(
            &positions,
            event,
            source_event_id,
            self.config.carry_replay_events_on_reopen,
        )
    }

    fn create_fill_void_position_event(
        position: &Position,
        fill_voided: &OrderFillVoided,
        corrected_qty: Quantity,
    ) -> PositionEvent {
        let event_id = UUID4::new();
        let ts_init = fill_voided.ts_init;

        if position.is_closed() {
            PositionEvent::PositionClosed(PositionClosed {
                trader_id: position.trader_id,
                strategy_id: position.strategy_id,
                instrument_id: position.instrument_id,
                position_id: position.id,
                account_id: position.account_id,
                opening_order_id: position.opening_order_id,
                closing_order_id: position.closing_order_id,
                entry: position.entry,
                side: position.side,
                signed_qty: position.signed_qty,
                quantity: position.quantity,
                peak_quantity: position.peak_qty,
                last_qty: corrected_qty,
                last_px: fill_voided.last_px,
                currency: position.quote_currency,
                avg_px_open: position.avg_px_open,
                avg_px_close: position.avg_px_close,
                realized_return: position.realized_return,
                realized_pnl: position.realized_pnl,
                unrealized_pnl: Money::zero(position.quote_currency),
                duration: position.duration_ns,
                event_id,
                ts_opened: position.ts_opened,
                ts_closed: position.ts_closed,
                ts_event: fill_voided.ts_event,
                ts_init,
            })
        } else {
            let unrealized_pnl = position
                .unrealized_pnl(fill_voided.last_px)
                .unwrap_or_else(|e| {
                    log::error!(
                        "Failed to calculate unrealized PnL for position {}: {e}",
                        position.id,
                    );
                    Money::zero(position.settlement_currency)
                });

            PositionEvent::PositionChanged(PositionChanged {
                trader_id: position.trader_id,
                strategy_id: position.strategy_id,
                instrument_id: position.instrument_id,
                position_id: position.id,
                account_id: position.account_id,
                opening_order_id: position.opening_order_id,
                entry: position.entry,
                side: position.side,
                signed_qty: position.signed_qty,
                quantity: position.quantity,
                peak_quantity: position.peak_qty,
                last_qty: corrected_qty,
                last_px: fill_voided.last_px,
                currency: position.quote_currency,
                avg_px_open: position.avg_px_open,
                avg_px_close: position.avg_px_close,
                realized_return: position.realized_return,
                realized_pnl: position.realized_pnl,
                unrealized_pnl,
                event_id,
                ts_opened: position.ts_opened,
                ts_event: fill_voided.ts_event,
                ts_init,
            })
        }
    }

    /// Handle position creation or update for a fill.
    ///
    /// This function mirrors the Python `_handle_position_update` method.
    fn handle_position_update(
        &mut self,
        instrument: &InstrumentAny,
        fill: OrderFilled,
        oms_type: OmsType,
    ) -> Vec<PositionEvent> {
        enum Action {
            Open(Option<PositionId>),
            Flip(Box<Position>),
            Update,
        }

        let position_id = if let Some(position_id) = fill.position_id {
            position_id
        } else {
            log::error!("Cannot handle position update: no position ID found for fill {fill}");
            return Vec::new();
        };

        if self.skips_settled_position_change(
            "Fill",
            fill.account_id,
            fill.instrument_id,
            fill.trade_id,
        ) {
            return Vec::new();
        }

        let action = {
            let cache = self.cache.borrow();
            match cache.position(&position_id) {
                None => Action::Open(None),
                Some(position) if position.is_closed() => Action::Open(Some(position_id)),
                Some(position) if self.will_flip_position(&position, &fill) => {
                    Action::Flip(Box::new(position.clone()))
                }
                Some(_) => Action::Update,
            }
        };

        match action {
            Action::Open(prior_position_id) => {
                if self.reject_reduce_only_position_open(&fill, oms_type) {
                    return Vec::new();
                }

                // Copy these before `fill` moves into `open_position`
                let instrument_id = fill.instrument_id;
                let trade_id = fill.trade_id;

                self.open_position(instrument, prior_position_id, true, fill, oms_type)
                    .unwrap_or_else(|e| {
                        let action = if prior_position_id.is_some() {
                            "reopen"
                        } else {
                            "open"
                        };

                        log::error!(
                            "Failed to {action} position {position_id} for instrument \
                             {instrument_id} from fill {trade_id}: {e:?}"
                        );
                        Vec::new()
                    })
            }
            Action::Flip(mut position) => {
                self.flip_position(instrument, &mut position, &fill, oms_type)
            }
            Action::Update => self
                .update_position_from_fill(position_id, &fill)
                .into_iter()
                .collect(),
        }
    }

    fn reject_reduce_only_position_open(&self, fill: &OrderFilled, oms_type: OmsType) -> bool {
        let cache = self.cache.borrow();
        let Some(order) = cache.order_owned(&fill.client_order_id) else {
            return false;
        };

        if !order.is_reduce_only() {
            return false;
        }

        let positions_open = cache.positions_open(
            None,
            Some(&fill.instrument_id),
            None,
            Some(&fill.account_id),
            None,
        );
        let position_id = fill
            .position_id
            .map_or_else(|| "None".to_string(), |position_id| position_id.to_string());
        let matching_position_details = Self::position_details(
            positions_open
                .iter()
                .filter(|position| position.is_opposite_side(fill.order_side))
                .map(|position| &**position),
        );
        let open_position_details =
            Self::position_details(positions_open.iter().map(|position| &**position));

        log::error!(
            "Cannot open {oms_type} position {position_id} from reduce-only fill {} for {}; \
             matching_reduce_positions=[{}], open_positions=[{}]",
            fill.trade_id,
            fill.instrument_id,
            matching_position_details,
            open_position_details
        );

        true
    }

    #[allow(
        clippy::needless_pass_by_value,
        reason = "takes the opening fill by value to seed the new position"
    )]
    fn open_position(
        &self,
        instrument: &InstrumentAny,
        prior_position_id: Option<PositionId>,
        archive_prior: bool,
        fill: OrderFilled,
        oms_type: OmsType,
    ) -> anyhow::Result<Vec<PositionEvent>> {
        let position = self.position_from_execution(instrument, fill.clone())?;
        let carry_replay = self.config.carry_replay_events_on_reopen
            || (oms_type == OmsType::Hedging
                && prior_position_id.is_some_and(|id| id.is_virtual()));

        if let Some(position_id) = prior_position_id
            && matches!(
                self.prepare_prior_position_for_reopen(
                    position_id,
                    &fill,
                    oms_type,
                    archive_prior,
                    carry_replay,
                )?,
                ReopenPreparation::DuplicateIgnored
            )
        {
            return Ok(Vec::new());
        }

        let is_orderless_leg = self.is_leg_fill(&fill)
            && !self.cache.borrow().order_exists(&position.opening_order_id);
        if let Some(position_id) = prior_position_id {
            debug_assert_eq!(position_id, position.id);

            self.cache.borrow_mut().replace_position(
                &position,
                oms_type,
                !is_orderless_leg,
                carry_replay,
            )?;
        } else if is_orderless_leg {
            self.cache
                .borrow_mut()
                .add_position_without_order(&position, oms_type)?;
        } else {
            self.cache.borrow_mut().add_position(&position, oms_type)?;
        }

        let (position, snapshot_position) = {
            let cache = self.cache.borrow();
            let position = cache
                .position(&fill.position_id.expect("Opening fill has no position ID"))
                .expect("Opened position is no longer cached");
            (
                position.clone_for_snapshot(),
                self.config.snapshot_positions.then(|| position.clone()),
            )
        };

        if let Some(snapshot_position) = snapshot_position {
            self.create_position_state_snapshot(&snapshot_position, true);
        }

        let ts_init = self.clock.borrow().timestamp_ns();
        let event = PositionOpened::create(&position, &fill, UUID4::new(), ts_init);

        Ok(vec![PositionEvent::PositionOpened(event)])
    }

    fn prepare_prior_position_for_reopen(
        &self,
        position_id: PositionId,
        fill: &OrderFilled,
        oms_type: OmsType,
        archive_prior: bool,
        carry_replay: bool,
    ) -> anyhow::Result<ReopenPreparation> {
        let prior_snapshot = {
            let cache = self.cache.borrow();
            let position = cache
                .position(&position_id)
                .ok_or_else(|| anyhow::anyhow!("position {position_id} is not cached"))?;

            let duplicate = archive_prior
                && if carry_replay {
                    position.has_replay_trade_id(fill.trade_id)
                } else {
                    // Do not build an index for history that the reopen will discard.
                    position.replay_events.iter().any(|event| {
                        matches!(event, PositionReplayEvent::Filled(prior) if prior.trade_id == fill.trade_id)
                    })
                };

            if duplicate {
                log::warn!(
                    "Ignoring duplicate fill {} for closed position {}; no position reopened (side={:?}, qty={}, px={})",
                    fill.trade_id,
                    position.id,
                    fill.order_side,
                    fill.last_qty,
                    fill.last_px
                );
                return Ok(ReopenPreparation::DuplicateIgnored);
            }

            archive_prior.then(|| position.clone_for_snapshot())
        };

        if let Some(position) = prior_snapshot {
            self.reopen_position(&position, oms_type)?;
        }

        Ok(ReopenPreparation::Proceed)
    }

    fn reopen_position(&self, position: &Position, oms_type: OmsType) -> anyhow::Result<()> {
        if oms_type == OmsType::Netting {
            if position.is_open() {
                anyhow::bail!(
                    "Cannot reopen position {} (oms_type=NETTING): reopening is only valid for closed positions in NETTING mode",
                    position.id
                );
            }
        } else {
            // HEDGING mode
            log::warn!(
                "Received fill for closed position {} in HEDGING mode; archiving closed cycle and creating new position",
                position.id
            );
        }

        // Snapshot the closed cycle before its ID is reused: `add_position` replaces the
        // cached position, and realized PnL totals read closed cycles from the snapshots
        self.snapshot_position(position)?;

        Ok(())
    }

    /// Archives the closed `position` and anchors the frame when an anchorer is installed.
    ///
    /// An installed anchorer needs the encoded frame, so this takes the eager path. Without one
    /// the cache defers the encode unless a backing database has to persist the frame.
    fn snapshot_position(&self, position: &Position) -> anyhow::Result<()> {
        let mut cache = self.cache.borrow_mut();

        let Some(anchorer) = &self.snapshot_anchorer else {
            return cache.snapshot_position(position);
        };

        let previous_count = cache.position_snapshot_count(&position.id);
        let snapshot_ref = cache.snapshot_position_encoded(position)?;
        // A reloaded closed cycle retains its original bytes and status clocks.
        // Re-anchoring it here would skip newer status events in the journal.
        if cache.position_snapshot_count(&position.id) == previous_count {
            return Ok(());
        }
        drop(cache);

        if let Err(e) = anchorer(snapshot_ref) {
            log::warn!("Failed to record cache snapshot anchor: {e}");
        }

        Ok(())
    }

    fn update_position(
        &self,
        position: &mut Position,
        fill: &OrderFilled,
    ) -> anyhow::Result<Option<PositionEvent>> {
        if position.try_apply_with_outcome(fill)? == PositionFillOutcome::Ignored {
            return Ok(None);
        }

        // Persist and refresh cache state only for a fill the position applied.
        self.cache.borrow_mut().update_position(position)?;

        // Create position state snapshot if enabled
        if self.config.snapshot_positions {
            self.create_position_state_snapshot(position, false);
        }

        let event = self.create_position_event(position, fill);
        Ok(Some(event))
    }

    fn restate_open_position_price(&self, fill: &OrderFilled) -> Vec<PositionEvent> {
        let Some(position_id) = fill.position_id else {
            return Vec::new();
        };

        {
            let cache = self.cache.borrow();

            let Some(position) = cache.position(&position_id) else {
                return Vec::new();
            };

            if !position.accepts_price_restatement(fill) {
                log::warn!(
                    "Price restatement for {} trade_id={} was not applied to position {}: \
                     the trade is not an opening fill of the current cycle with a matching quantity",
                    fill.client_order_id,
                    fill.trade_id,
                    position.id,
                );
                return Vec::new();
            }
        }

        self.update_position_from_fill(position_id, fill)
            .into_iter()
            .collect()
    }

    fn update_position_from_fill(
        &self,
        position_id: PositionId,
        fill: &OrderFilled,
    ) -> Option<PositionEvent> {
        let position = match self
            .cache
            .borrow_mut()
            .update_position_from_fill_if_applied(position_id, fill)
        {
            Ok(Some(position)) => position,
            Ok(None) => return None,
            Err(e) => {
                log::error!("Failed to update position: {e:?}");
                return None;
            }
        };

        if self.config.snapshot_positions {
            let position = self
                .cache
                .borrow()
                .position_owned(&position_id)
                .expect("Updated position is no longer cached");
            self.create_position_state_snapshot(&position, false);
        }

        let event = self.create_position_event(&position, fill);
        Some(event)
    }

    fn create_position_event(&self, position: &Position, fill: &OrderFilled) -> PositionEvent {
        let ts_init = self.clock.borrow().timestamp_ns();
        if position.is_closed() {
            let event = PositionClosed::create(position, fill, UUID4::new(), ts_init);
            PositionEvent::PositionClosed(event)
        } else {
            let event = PositionChanged::create(position, fill, UUID4::new(), ts_init);
            PositionEvent::PositionChanged(event)
        }
    }

    fn settle_instrument_close(&self, close: &InstrumentClose) {
        let instrument_id = close.instrument_id;

        let settled =
            match settlement::settle_instrument_close(&mut self.cache.borrow_mut(), *close) {
                Ok(settled) => settled,
                Err(e) => {
                    log::error!("Cannot settle {instrument_id}: {e}");
                    return;
                }
            };

        let Some(close) = settlement::settlement_close(&self.cache.borrow(), &instrument_id) else {
            return;
        };

        self.publish_settled_positions(&close, settled);
    }

    /// Reconcile the broker-owned option settlements in one account snapshot.
    /// Returns false when there are no deliveries or the client uses exchange settlement.
    ///
    /// # Errors
    /// Returns an error if ownership, settlement evidence or persistence checks fail.
    pub fn reconcile_reported_option_deliveries(
        &self,
        status: &ExecutionMassStatus,
    ) -> anyhow::Result<bool> {
        let deliveries = status.option_deliveries();
        if deliveries.is_empty() {
            return Ok(false);
        }
        let Some(adapter) = self.clients.get(&status.client_id) else {
            return Ok(false);
        };
        let Some(scope) = adapter.client.reported_option_instruments() else {
            return Ok(false);
        };
        anyhow::ensure!(
            adapter.client.account_id() == status.account_id
                && deliveries
                    .iter()
                    .all(|delivery| delivery.close.instrument_id.venue == status.venue),
            "broker option delivery account or venue mismatch"
        );
        self.apply_reported_option_deliveries(status.account_id, &scope, deliveries)?;
        Ok(true)
    }

    fn reconcile_option_deliveries(&self, status: &ExecutionMassStatus) -> anyhow::Result<()> {
        if self.reconcile_reported_option_deliveries(status)? {
            return Ok(());
        }
        let deliveries = status.option_deliveries();
        for delivery in deliveries
            .iter()
            .filter(|delivery| delivery.close.instrument_id.venue == status.venue)
        {
            let settled = settlement::settle_option_delivery(
                &mut self.cache.borrow_mut(),
                status.account_id,
                delivery,
            );
            self.publish_settled_positions(&delivery.close, settled);
        }
        Ok(())
    }

    /// Recover a registered broker's exact cash-settled option payout after retained fills.
    ///
    /// # Errors
    ///
    /// Returns an error if it encounters an unowned payout, inconsistent native exposure, a
    /// conflicting replay, or a failed position settlement.
    pub fn recover_reported_option_delivery(
        &self,
        client_id: ClientId,
        account_id: AccountId,
        delivery: &OptionDelivery,
    ) -> anyhow::Result<()> {
        self.recover_reported_option_deliveries(
            client_id,
            account_id,
            std::slice::from_ref(delivery),
        )
    }

    /// Check the entire account batch before settling any cash option.
    /// Retained identical settlements are safe to replay after a restart.
    ///
    /// # Errors
    /// Returns an error if deliveries conflict, repeat or fall outside the scope,
    /// a position close is invalid or persistence fails.
    pub fn recover_reported_option_deliveries(
        &self,
        client_id: ClientId,
        account_id: AccountId,
        deliveries: &[OptionDelivery],
    ) -> anyhow::Result<()> {
        if deliveries.is_empty() {
            return Ok(());
        }
        let scope = self
            .clients
            .get(&client_id)
            .filter(|adapter| adapter.client.account_id() == account_id)
            .and_then(|adapter| adapter.client.reported_option_instruments())
            .ok_or_else(|| anyhow::anyhow!("unregistered broker option settlement scope"))?;
        self.apply_reported_option_deliveries(account_id, &scope, deliveries)
    }

    fn apply_reported_option_deliveries(
        &self,
        account_id: AccountId,
        scope: &[InstrumentId],
        deliveries: &[OptionDelivery],
    ) -> anyhow::Result<()> {
        use nautilus_model::enums::{InstrumentCloseType, OptionPremiumStyle, SettlementType};

        let mut available: HashSet<_> = scope.iter().copied().collect();
        let mut pending = Vec::new();
        let mut cache = self.cache.borrow_mut();

        for delivery in deliveries {
            let close = delivery.close;
            anyhow::ensure!(
                available.remove(&close.instrument_id),
                "duplicate or unregistered broker option delivery"
            );
            anyhow::ensure!(
                close.close_type == InstrumentCloseType::ContractExpired
                    && close.close_price.as_decimal() >= Decimal::ZERO
                    && close.ts_event <= close.ts_init
                    && delivery.signed_qty > Decimal::ZERO,
                "invalid broker option delivery"
            );
            anyhow::ensure!(
                matches!(cache.instrument(&close.instrument_id), Some(InstrumentAny::OptionContract(option))
                    if option.settlement_type == Some(SettlementType::Cash)
                        && option.premium_style == Some(OptionPremiumStyle::Upfront))
                    && cache
                        .account(&account_id)
                        .is_some_and(|account| !account.calculated_account_state()),
                "broker delivery requires a cash-settled premium option and broker-owned cash"
            );
            let open = cache.positions_open_refs(
                None,
                Some(&close.instrument_id),
                None,
                Some(&account_id),
                None,
            );

            {
                let closed = cache.positions_closed_refs(
                    None,
                    Some(&close.instrument_id),
                    None,
                    Some(&account_id),
                    None,
                );
                let mut settled = closed.iter().filter(|position| position.is_settled());
                if let Some(position) = settled.next() {
                    anyhow::ensure!(
                        open.is_empty()
                            && settled.next().is_none()
                            && delivery.matches_settled_position(account_id, position),
                        "conflicting retained option settlement"
                    );
                    continue;
                }
            }
            let [position] = open.as_slice() else {
                anyhow::bail!("broker delivery requires one netted option position");
            };
            anyhow::ensure!(
                position.signed_qty == delivery.signed_qty && position.ts_last <= close.ts_event,
                "broker option delivery does not match the retained position"
            );
            pending.push((position.id, close));
        }
        let settled = cache.update_positions_from_instrument_closes(&pending)?;
        drop(cache);

        for ((position, qty), (_, close)) in settled.into_iter().zip(pending) {
            self.publish_settled_positions(&close, vec![(position, qty)]);
        }
        Ok(())
    }

    fn reconcile_mass_status_settlements(
        &mut self,
        status: &ExecutionMassStatus,
    ) -> anyhow::Result<()> {
        self.reconcile_option_deliveries(status)?;

        for report in status.position_settlements().iter().filter(|report| {
            report.account_id == status.account_id && report.instrument_id.venue == status.venue
        }) {
            self.reconcile_fill_report(report);
        }
        Ok(())
    }

    fn publish_settled_positions(
        &self,
        close: &InstrumentClose,
        settled: Vec<(Position, Quantity)>,
    ) {
        let mut position_events = Vec::with_capacity(settled.len());

        for (position, last_qty) in settled {
            if self.config.snapshot_positions {
                let snapshot = self.cache.borrow().position_owned(&position.id);
                if let Some(snapshot) = snapshot {
                    self.create_position_state_snapshot(&snapshot, false);
                }
            }

            log::info!(
                "Settled position {} at {} from contract expiration, realized_pnl={:?}",
                position.id,
                close.close_price,
                position.realized_pnl,
            );

            let ts_init = self.clock.borrow().timestamp_ns();
            let event = PositionClosed::create_from_instrument_close(
                &position,
                close,
                last_qty,
                UUID4::new(),
                ts_init,
            );
            position_events.push(PositionEvent::PositionClosed(event));
        }

        self.publish_position_events(position_events);
    }

    // Only venues this engine settles count, so a close cached without that subscription,
    // such as in a backtest, leaves fills applying to positions.
    fn skips_settled_position_change(
        &self,
        kind: &str,
        account_id: AccountId,
        instrument_id: InstrumentId,
        trade_id: TradeId,
    ) -> bool {
        let cache = self.cache.borrow();
        let is_settled = (self.instrument_close_venues.contains(&instrument_id.venue)
            && settlement::settlement_close(&cache, &instrument_id).is_some())
            || settlement::option_is_settled(&cache, account_id, instrument_id);

        if is_settled {
            log::warn!(
                "{kind} {trade_id} for {instrument_id} arrived after contract settlement; positions unchanged"
            );
        }

        is_settled
    }

    fn will_flip_position(&self, position: &Position, fill: &OrderFilled) -> bool {
        position.is_opposite_side(fill.order_side) && (fill.last_qty > position.quantity)
    }

    fn position_signed_decimal_qty(position: &Position) -> Decimal {
        match position.side {
            PositionSide::Long => position.quantity.as_decimal(),
            PositionSide::Short => -position.quantity.as_decimal(),
            _ => Decimal::ZERO,
        }
    }

    fn position_details<'a>(positions: impl IntoIterator<Item = &'a Position>) -> String {
        positions
            .into_iter()
            .map(|position| {
                format!(
                    "{} strategy_id={} signed_qty={}",
                    position.id,
                    position.strategy_id,
                    Self::position_signed_decimal_qty(position)
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn flip_position(
        &mut self,
        instrument: &InstrumentAny,
        position: &mut Position,
        fill: &OrderFilled,
        oms_type: OmsType,
    ) -> Vec<PositionEvent> {
        let mut position_events = Vec::new();

        if fill.commission.is_none() {
            log::warn!(
                "Commission is not available for position flip, splitting with no commission"
            );
        }

        let virtual_flip =
            oms_type == OmsType::Hedging && fill.position_id.is_some_and(|id| id.is_virtual());

        let position_id_flip = if virtual_flip {
            // Generate new position ID for flipped virtual position (Hedging OMS only)
            Some(self.pos_id_generator.generate(fill.strategy_id, true))
        } else {
            // Default: use the same position ID as the fill (Python behavior)
            fill.position_id
        };

        let (fill_split1, fill_split2) =
            match fill.split_for_position_flip(position.quantity, position_id_flip, UUID4::new()) {
                Ok(fills) => fills,
                Err(e) => {
                    log::error!("Failed to split position flip: {e}");
                    return position_events;
                }
            };

        if let Err(e) = Position::new_checked(instrument, fill_split2.clone()) {
            log::error!("Failed to validate flipped position: {e}");
            return position_events;
        }

        match self.update_position(position, &fill_split1) {
            Ok(Some(event)) => position_events.push(event),
            Ok(None) => return position_events,
            Err(e) => {
                log::error!(
                    "Failed to apply or persist closing fill {} for position {}: {e:?}",
                    fill_split1.trade_id,
                    position.id
                );
                // A database error can leave the closing fill applied in memory.
                if !position
                    .events
                    .last()
                    .is_some_and(|event| event.event_id == fill_split1.event_id)
                {
                    return position_events;
                }
            }
        }

        // Snapshot closed position before reusing ID (NETTING mode)
        if oms_type == OmsType::Netting
            && let Err(e) = self.snapshot_position(position)
        {
            log::warn!("Failed to snapshot position during flip: {e:?}");
        }

        if virtual_flip {
            log::warn!("Closing position {fill_split1}");
            log::warn!("Flipping position {fill_split2}");
        }

        // Open flipped position
        let prior_position_id =
            (fill_split2.position_id == Some(position.id)).then_some(position.id);

        match self.open_position(instrument, prior_position_id, false, fill_split2, oms_type) {
            Ok(opened_events) => position_events.extend(opened_events),
            Err(e) => log::error!("Failed to open flipped position: {e:?}"),
        }

        position_events
    }

    /// Sets the internal position ID generator counts based on existing cached positions.
    pub fn set_position_id_counts(&mut self) {
        let cache = self.cache.borrow();
        let positions = cache.positions(None, None, None, None, None);

        let mut counts: AHashMap<StrategyId, usize> = AHashMap::new();
        for position in positions {
            *counts.entry(position.strategy_id).or_insert(0) += 1;
        }

        self.pos_id_generator.reset();

        for (strategy_id, count) in counts {
            self.pos_id_generator.set_count(count, strategy_id);
            log::info!("Set PositionId count for {strategy_id} to {count}");
        }
    }

    fn deny_orders(&self, orders: &[OrderAny], reason: &str, causation_id: Option<UUID4>) {
        for order in orders {
            self.deny_order(order, reason, causation_id);
        }
    }

    fn deny_order(&self, order: &OrderAny, reason: &str, causation_id: Option<UUID4>) {
        let denied = OrderDenied::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            reason.into(),
            UUID4::new(),
            self.clock.borrow().timestamp_ns(),
            self.clock.borrow().timestamp_ns(),
            causation_id,
        );

        let event = OrderEventAny::Denied(denied);
        let order = match self.cache.borrow_mut().update_order(&event) {
            Ok(order) => order,
            Err(e) => {
                log::error!("Failed to apply denied event to order: {e}");
                return;
            }
        };

        let topic = switchboard::get_event_order_topic(order.strategy_id());
        msgbus::publish_order_event(topic, &event);

        if self.config.snapshot_orders {
            self.create_order_state_snapshot(&order);
        }
    }

    fn publish_absent_order_denial(&self, event: &OrderEventAny) -> bool {
        if matches!(
            event,
            OrderEventAny::ModifyDenied(_) | OrderEventAny::CancelDenied(_)
        ) && !self.cache.borrow().order_exists(&event.client_order_id())
        {
            self.publish_order_event(event);
            return true;
        }

        false
    }

    fn deny_modify_command(&self, command: &ModifyOrder, reason: &str) {
        let denial = self.command_denial_metadata(
            command.trader_id,
            command.strategy_id,
            command.instrument_id,
            command.client_order_id,
            command.venue_order_id,
        );

        let event = OrderModifyDenied::new(
            denial.trader_id,
            denial.strategy_id,
            denial.instrument_id,
            command.client_order_id,
            reason.into(),
            UUID4::new(),
            denial.ts_now,
            denial.ts_now,
            denial.venue_order_id,
            denial.account_id,
            Some(command.command_id),
        );

        self.publish_command_denied(&OrderEventAny::ModifyDenied(event));
    }

    fn deny_cancel_command(&self, command: &CancelOrder, reason: &str) {
        let denial = self.command_denial_metadata(
            command.trader_id,
            command.strategy_id,
            command.instrument_id,
            command.client_order_id,
            command.venue_order_id,
        );

        let event = OrderCancelDenied::new(
            denial.trader_id,
            denial.strategy_id,
            denial.instrument_id,
            command.client_order_id,
            reason.into(),
            UUID4::new(),
            denial.ts_now,
            denial.ts_now,
            denial.venue_order_id,
            denial.account_id,
            Some(command.command_id),
        );

        self.publish_command_denied(&OrderEventAny::CancelDenied(event));
    }

    fn command_denial_metadata(
        &self,
        trader_id: TraderId,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        venue_order_id: Option<VenueOrderId>,
    ) -> CommandDenialMetadata {
        let order = self.cache.borrow().order_owned(&client_order_id);
        let ts_now = self.clock.borrow().timestamp_ns();

        CommandDenialMetadata {
            trader_id: order.as_ref().map_or(trader_id, Order::trader_id),
            strategy_id: order.as_ref().map_or(strategy_id, Order::strategy_id),
            instrument_id: order.as_ref().map_or(instrument_id, Order::instrument_id),
            venue_order_id: order
                .as_ref()
                .and_then(Order::venue_order_id)
                .or(venue_order_id),
            account_id: order.as_ref().and_then(Order::account_id),
            ts_now,
        }
    }

    fn publish_command_denied(&self, event: &OrderEventAny) {
        let order = if self.cache.borrow().order_exists(&event.client_order_id()) {
            match self.cache.borrow_mut().update_order(event) {
                Ok(order) => Some(order),
                Err(e) => {
                    log::error!("Failed to apply command denial: {e}");
                    return;
                }
            }
        } else {
            None
        };

        self.send_order_update_to_portfolio(event);
        self.publish_order_event(event);

        if self.config.snapshot_orders
            && let Some(order) = order
        {
            self.create_order_state_snapshot(&order);
        }
    }

    fn add_to_own_order_book(&self, order: &OrderAny) {
        if !should_handle_own_book_order(order) {
            return;
        }

        let mut own_book = self.get_or_init_own_order_book(&order.instrument_id());
        let own_order = order.to_own_book_order();
        own_book.add(own_order);
    }

    fn get_or_init_own_order_book(&self, instrument_id: &InstrumentId) -> RefMut<'_, OwnOrderBook> {
        let mut cache = self.cache.borrow_mut();
        if cache.own_order_book_mut(instrument_id).is_none() {
            let own_book = OwnOrderBook::new(*instrument_id);
            cache
                .add_own_order_book(own_book)
                .expect("adding an own order book cannot fail");
        }

        RefMut::map(cache, |c| {
            c.own_order_book_mut(instrument_id)
                .expect("own order book was ensured above")
        })
    }
}

fn fill_affects_quantity(apply_position: bool, restatement: bool) -> bool {
    apply_position && !restatement
}

fn previous_fill<'a>(order: &'a OrderAny, fill: &OrderFilled) -> Option<&'a OrderFilled> {
    order
        .events_ref()
        .iter()
        .rev()
        .find_map(|event| match event {
            OrderEventAny::Filled(existing)
                if existing.trade_id == fill.trade_id && existing.last_px != fill.last_px =>
            {
                Some(existing)
            }
            _ => None,
        })
}

fn is_fill_price_restatement(order: &OrderAny, fill: &OrderFilled) -> bool {
    previous_fill(order, fill).is_some()
}

// A root can retain its originating reconciliation report ID. For a flip
// the caller also verifies both event IDs and the direction of their link.
fn is_retained_execution_root(fill: &OrderFilled) -> bool {
    fill.causation_id.is_none() || (fill.reconciliation && fill.causation_id != Some(fill.event_id))
}

#[derive(Clone, Copy)]
enum FillAuthority {
    Native,
    QuantityOnly,
    VerifiedReport(UUID4),
}

#[derive(Clone, Copy)]
enum PositionApplication {
    Apply,
    Project,
    Correction(UUID4),
    SnapshotCovered { replacement: Option<VenueOrderId> },
}

impl PositionApplication {
    fn position_id(self, oms_type: OmsType, id: Option<PositionId>) -> Option<PositionId> {
        match self {
            Self::SnapshotCovered { .. } | Self::Correction(_) if oms_type != OmsType::Hedging => {
                None
            }
            _ => id,
        }
    }
}

struct CancelAllTargets {
    claims: Vec<(ClientOrderId, ClientId)>,
    algorithm_orders: Vec<(ExecAlgorithmId, OrderAny, bool)>,
}

enum EventOrderResolution {
    Matched(ClientOrderId),
    OrderlessLegFill,
    NotFound,
}

enum ReopenPreparation {
    Proceed,
    DuplicateIgnored,
}

struct CommandDenialMetadata {
    trader_id: TraderId,
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    venue_order_id: Option<VenueOrderId>,
    account_id: Option<AccountId>,
    ts_now: UnixNanos,
}

enum SubmissionValidationResult {
    Valid,
    StaleOrder {
        client_order_id: ClientOrderId,
        status: OrderStatus,
    },
    Dispatched {
        client_order_id: ClientOrderId,
    },
    Deny(OrderDeniedReason),
}

#[cfg(test)]
mod tests {
    use nautilus_common::{
        cache::CacheSnapshotRef,
        clock::VirtualClock,
        msgbus::{MessageBus, TypedHandler, set_message_bus},
    };
    use nautilus_model::{
        accounts::CashAccount,
        enums::{LiquiditySide, OrderSide, OrderType, PositionSide, TriggerType},
        events::{
            OrderFillVoided, OrderPendingCancel, OrderPendingUpdate,
            order::spec::{OrderFillVoidedSpec, OrderFilledSpec},
        },
        identifiers::{AccountId, ClientOrderId, TradeId, TraderId, VenueOrderId},
        instruments::{InstrumentAny, stubs::audusd_sim},
        orders::{
            RECONCILIATION_PRICE_UNKNOWN_TAG, builder::OrderTestBuilder, stubs::TestOrderEventStubs,
        },
        position::PositionFillVoid,
        types::Price,
    };
    use rstest::*;

    use super::*;

    #[cfg(feature = "high-precision")]
    #[rstest]
    fn open_position_rejects_unrepresentable_cost_without_mutating_cache() {
        let cache = Rc::new(RefCell::new(Cache::default()));

        let engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            cache.clone(),
            None,
        );
        let instrument = InstrumentAny::CurrencyPair(audusd_sim());
        let position_id = PositionId::from("P-COST-UNDERFLOW");
        let fill = OrderFilledSpec::builder()
            .instrument_id(instrument.id())
            .position_id(position_id)
            .last_qty(Quantity::from("0.0000000000000001"))
            .last_px(Price::from("0.0000000000000001"))
            .build();

        let result = engine.open_position(&instrument, None, false, fill, OmsType::Netting);

        assert_eq!(
            result.unwrap_err().to_string(),
            "position proportional arithmetic underflow"
        );
        assert!(cache.borrow().position(&position_id).is_none());
        assert_eq!(
            cache
                .borrow()
                .positions_total_count(None, None, None, None, None),
            0
        );
    }

    #[cfg(feature = "high-precision")]
    #[rstest]
    #[case::closing("0.0000000000000001", "1.0000000000000001", "0.0000000000000001")]
    #[case::opening("1", "1.0000000000000001", "0.0000000000000001")]
    #[case::split("1", "9999999999999.9999999999999999", "0.1234567890123456")]
    fn flip_position_rejection_preserves_open_position(
        #[case] qty: &str,
        #[case] last_qty: &str,
        #[case] last_px: &str,
    ) {
        let cache = Rc::new(RefCell::new(Cache::default()));

        let mut engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            cache.clone(),
            None,
        );
        let instrument = InstrumentAny::CurrencyPair(audusd_sim());
        let opening = OrderFilledSpec::builder()
            .instrument_id(instrument.id())
            .position_id(PositionId::from("P-FLIP-REJECT"))
            .last_qty(Quantity::from(qty))
            .last_px(Price::from("1.00000"))
            .build();
        let mut position = Position::new(&instrument, opening.clone());
        let before = serde_json::to_value(&position).unwrap();
        cache
            .borrow_mut()
            .add_position(&position, OmsType::Netting)
            .unwrap();
        let mut reversing = opening;
        reversing.trade_id = TradeId::from("T-FLIP-REJECT");
        reversing.event_id = UUID4::new();
        reversing.order_side = OrderSide::Sell;
        reversing.last_qty = Quantity::from(last_qty);
        reversing.last_px = Price::from(last_px);

        let events = engine.flip_position(&instrument, &mut position, &reversing, OmsType::Netting);

        assert!(events.is_empty());
        assert_eq!(serde_json::to_value(&position).unwrap(), before);
        assert_eq!(
            serde_json::to_value(&*cache.borrow().position(&position.id).unwrap()).unwrap(),
            before
        );
        assert!(
            cache
                .borrow()
                .position_snapshots(Some(&position.id), None)
                .is_empty()
        );
        assert!(cache.borrow().is_position_open(&position.id));
        assert!(!cache.borrow().is_position_closed(&position.id));
    }

    #[rstest]
    #[case::continuing(OrderSide::Buy, 1)]
    #[case::would_flip(OrderSide::Sell, 2)]
    fn historical_duplicate_has_no_position_effect(#[case] side: OrderSide, #[case] quantity: u64) {
        let cache = Rc::new(RefCell::new(Cache::default()));
        let mut engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            None,
        );
        let instrument = InstrumentAny::CurrencyPair(audusd_sim());
        let id = PositionId::from("AUDUSD-DUPLICATE");
        let opening = OrderFilledSpec::builder()
            .instrument_id(instrument.id())
            .position_id(id)
            .trade_id(TradeId::from("T-HISTORICAL"))
            .last_qty(Quantity::from(1))
            .last_px(Price::from("1.00000"))
            .order_side(OrderSide::Buy)
            .build();
        let mut position = Position::new(&instrument, opening.clone());
        let next = |trade, order_side, quantity| {
            let mut fill = opening.clone();
            fill.trade_id = TradeId::from(trade);
            fill.client_order_id = ClientOrderId::from(trade);
            fill.event_id = UUID4::new();
            fill.order_side = order_side;
            fill.last_qty = Quantity::from(quantity);
            fill
        };
        position
            .try_apply(&next("T-CLOSE", OrderSide::Sell, 1))
            .unwrap();
        position
            .try_apply(&next("T-REOPEN", OrderSide::Buy, 1))
            .unwrap();
        let before = serde_json::to_value(&position).unwrap();
        cache
            .borrow_mut()
            .add_position_without_order(&position, OmsType::Netting)
            .unwrap();

        let events = engine.handle_position_update(
            &instrument,
            next("T-HISTORICAL", side, quantity),
            OmsType::Netting,
        );

        assert!(events.is_empty());
        let cache = cache.borrow();
        assert!(cache.is_position_open(&id));
        assert!(!cache.is_position_closed(&id));
        assert_eq!(cache.position_snapshot_count(&id), 0);
        assert_eq!(
            serde_json::to_value(&*cache.position(&id).unwrap()).unwrap(),
            before
        );
    }

    #[rstest]
    fn external_modify_cannot_redirect_a_registered_account(
        #[values(false, true)] bind_origin: bool,
    ) {
        let mut cache = Cache::default();
        let owner = ClientId::from("OWNER");
        let target = ClientId::from("TARGET");
        cache.add_external_exec_client(owner);
        cache.add_external_exec_client(target);
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(audusd_sim().id)
            .quantity(Quantity::from(1))
            .price(Price::from("1.00000"))
            .build();
        let id = order.client_order_id();
        let command = TradingCommand::ModifyOrder(ModifyOrder::new(
            order.trader_id(),
            Some(target),
            order.strategy_id(),
            order.instrument_id(),
            id,
            None,
            Some(Quantity::from(2)),
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
            None,
        ));
        cache.add_order(order, None, Some(owner), true).unwrap();
        assert_eq!(
            ExecutionEngine::retained_client_for_command(&cache, &command).unwrap(),
            Some(target)
        );
        cache.add_client_account(
            if bind_origin { owner } else { target },
            AccountId::from("SIM-001"),
        );
        assert!(ExecutionEngine::retained_client_for_command(&cache, &command).is_err());
        assert_eq!(cache.client_id(&id), Some(&owner));
    }

    #[rstest]
    fn netting_positions_open_for_report_scopes_positions_by_account() {
        let instrument = InstrumentAny::CurrencyPair(audusd_sim());
        let account1_id = AccountId::from("SIM-001");
        let account2_id = AccountId::from("SIM-002");
        let position1 = position_for_account(
            &instrument,
            account1_id,
            StrategyId::from("S-001"),
            PositionId::from("P-ACC-1"),
            OrderSide::Buy,
            Quantity::from(1_000),
        );
        let position2 = position_for_account(
            &instrument,
            account2_id,
            StrategyId::from("S-002"),
            PositionId::from("P-ACC-2"),
            OrderSide::Buy,
            Quantity::from(2_000),
        );
        let mut cache = Cache::default();
        cache.add_position(&position1, OmsType::Netting).unwrap();
        cache.add_position(&position2, OmsType::Netting).unwrap();

        let report = PositionStatusReport::new(
            account1_id,
            instrument.id(),
            PositionSide::Long,
            Quantity::from(1_000),
            UnixNanos::from(1_000_000),
            UnixNanos::from(1_000_000),
            None,
            None,
            None,
        );

        let positions_open = ExecutionEngine::netting_positions_open_for_report(&cache, &report);
        let signed_qty: Decimal = positions_open
            .iter()
            .map(|position| ExecutionEngine::position_signed_decimal_qty(position))
            .sum();

        assert_eq!(positions_open.len(), 1);
        assert_eq!(positions_open[0].id, position1.id);
        assert_eq!(signed_qty, Decimal::from(1_000));
    }

    #[rstest]
    fn netting_split_position_ownership_message_reports_only_split_ownership() {
        let instrument = InstrumentAny::CurrencyPair(audusd_sim());
        let account_id = AccountId::from("SIM-001");
        let external_position = position_for_account(
            &instrument,
            account_id,
            StrategyId::from("EXTERNAL"),
            PositionId::from("P-EXTERNAL"),
            OrderSide::Buy,
            Quantity::from(1_000),
        );
        let strategy_position = position_for_account(
            &instrument,
            account_id,
            StrategyId::from("S-001"),
            PositionId::from("P-STRATEGY"),
            OrderSide::Buy,
            Quantity::from(500),
        );
        let same_strategy_position = position_for_account(
            &instrument,
            account_id,
            StrategyId::from("EXTERNAL"),
            PositionId::from("P-EXTERNAL-2"),
            OrderSide::Buy,
            Quantity::from(250),
        );
        let report = PositionStatusReport::new(
            account_id,
            instrument.id(),
            PositionSide::Long,
            Quantity::from(1_500),
            UnixNanos::from(1_000_000),
            UnixNanos::from(1_000_000),
            None,
            None,
            None,
        );

        let message = ExecutionEngine::netting_split_position_ownership_message(
            &report,
            &[&external_position, &strategy_position],
        )
        .expect("split ownership should produce a warning message");

        assert!(message.contains("account_id=SIM-001"));
        assert!(message.contains(&format!("instrument_id={}", instrument.id())));
        assert!(message.contains("EXTERNAL"));
        assert!(message.contains("S-001"));
        assert!(message.contains("P-EXTERNAL"));
        assert!(message.contains("P-STRATEGY"));
        assert!(message.contains("signed_qty=1000"));
        assert!(message.contains("signed_qty=500"));
        assert!(
            ExecutionEngine::netting_split_position_ownership_message(
                &report,
                &[&external_position, &same_strategy_position],
            )
            .is_none()
        );
    }

    #[rstest]
    fn explicit_client_cancel_all_skips_unclaimed_algorithm_orders() {
        let client_id = ClientId::from("ROUTED");
        let algorithm_id = ExecAlgorithmId::from("ALGO-001");
        let instrument_id = audusd_sim().id();
        let owned_id = ClientOrderId::from("O-OWNED");
        let unclaimed_id = ClientOrderId::from("O-UNCLAIMED");
        let mut cache = Cache::default();

        for (id, owner) in [(owned_id, Some(client_id)), (unclaimed_id, None)] {
            let order = OrderTestBuilder::new(OrderType::Market)
                .instrument_id(instrument_id)
                .client_order_id(id)
                .side(OrderSide::Buy)
                .quantity(Quantity::from(1))
                .exec_algorithm_id(algorithm_id)
                .exec_spawn_id(id)
                .build();
            cache.add_order(order, None, owner, false).unwrap();
        }

        let engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(cache)),
            None,
        );

        let command = cancel_all_command(instrument_id, Some(client_id));

        let commands =
            engine.plan_cancel_all_orders(&command, client_id, AccountId::from("SIM-001"));

        let [(target, cancel)] = commands.as_slice() else {
            panic!("Expected one algorithm cancel, was {commands:?}");
        };

        assert_eq!(*target, algorithm_id);
        assert_eq!(cancel.client_order_id, owned_id);
        assert_eq!(engine.cache().borrow().client_id(&unclaimed_id), None);
    }

    #[rstest]
    fn cancel_all_claims_emulated_algorithm_order_without_sending_algorithm_cancel() {
        let client_id = ClientId::from("ROUTED");
        let instrument_id = audusd_sim().id();
        let order_id = ClientOrderId::from("O-EMULATED");
        let order = OrderTestBuilder::new(OrderType::StopMarket)
            .instrument_id(instrument_id)
            .client_order_id(order_id)
            .side(OrderSide::Buy)
            .trigger_price(Price::from("1.10000"))
            .quantity(Quantity::from(1))
            .emulation_trigger(TriggerType::BidAsk)
            .exec_algorithm_id(ExecAlgorithmId::from("ALGO-001"))
            .exec_spawn_id(order_id)
            .build();
        let mut cache = Cache::default();
        cache.add_order(order, None, None, false).unwrap();

        let engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(cache)),
            None,
        );

        let command = cancel_all_command(instrument_id, None);

        let commands =
            engine.plan_cancel_all_orders(&command, client_id, AccountId::from("SIM-001"));

        assert!(commands.is_empty());
        assert_eq!(
            engine.cache().borrow().client_id(&order_id),
            Some(&client_id)
        );
    }

    fn cancel_all_command(
        instrument_id: InstrumentId,
        client_id: Option<ClientId>,
    ) -> CancelAllOrders {
        CancelAllOrders::new(
            TraderId::from("TRADER-001"),
            client_id,
            StrategyId::from("CALLER-001"),
            instrument_id,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
            None,
        )
    }

    #[rstest]
    fn oto_skips_missing_and_linked_children_before_linking_next_order() {
        let linked_id = ClientOrderId::from("O-LINKED");
        let unlinked_id = ClientOrderId::from("O-UNLINKED");
        let prior_id = PositionId::from("P-PRIOR");
        let position_id = PositionId::from("P-PARENT");
        let parent = OrderTestBuilder::new(OrderType::Market)
            .instrument_id(audusd_sim().id())
            .quantity(Quantity::from(1))
            .contingency_type(ContingencyType::Oto)
            .linked_order_ids(vec![
                ClientOrderId::from("O-MISSING"),
                linked_id,
                unlinked_id,
            ])
            .build();
        let mut cache = Cache::default();

        for (id, prior) in [(linked_id, Some(prior_id)), (unlinked_id, None)] {
            let mut child = OrderTestBuilder::new(OrderType::Market)
                .instrument_id(parent.instrument_id())
                .quantity(parent.quantity())
                .client_order_id(id)
                .parent_order_id(parent.client_order_id())
                .build();
            child.set_position_id(prior);
            cache.add_order(child, prior, None, false).unwrap();
        }

        let engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(cache)),
            None,
        );

        engine.link_contingent_orders(&parent, position_id);

        let cache = engine.cache().borrow();

        for (id, expected) in [(linked_id, prior_id), (unlinked_id, position_id)] {
            assert_eq!(cache.order(&id).unwrap().position_id(), Some(expected));
            assert_eq!(cache.position_id(&id), Some(&expected));
        }
    }

    #[rstest]
    #[case(OrderStatus::Canceled)]
    #[case(OrderStatus::Rejected)]
    #[case(OrderStatus::Expired)]
    fn materialize_external_terminal_limit_without_price(#[case] status: OrderStatus) {
        set_message_bus(Rc::new(RefCell::new(MessageBus::default())));
        let cache = Rc::new(RefCell::new(Cache::default()));

        let engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            None,
        );

        let report = OrderStatusReport::new(
            AccountId::from("SIM-001"),
            InstrumentId::from("AUD/USD.SIM"),
            Some(ClientOrderId::from("O-PRICE-UNKNOWN")),
            VenueOrderId::from("V-PRICE-UNKNOWN"),
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Gtc,
            status,
            Quantity::from(10),
            Quantity::zero(0),
            UnixNanos::default(),
            UnixNanos::default(),
            UnixNanos::default(),
            None,
        );

        let order = engine
            .materialize_external_order_from_status_with_strategy(
                &report,
                StrategyId::from("EXTERNAL"),
                false,
            )
            .unwrap();

        assert_eq!(order.price(), Some(Price::zero(0)));
        assert_eq!(order.quantity(), Quantity::from(10));
        assert_eq!(order.filled_qty(), Quantity::zero(0));
        assert_eq!(
            order.tags(),
            Some([Ustr::from(RECONCILIATION_PRICE_UNKNOWN_TAG)].as_slice())
        );
        assert_eq!(report.price, None);
    }

    #[rstest]
    fn materialize_external_order_rejects_venue_id_owned_by_another_order() {
        let cache = Rc::new(RefCell::new(Cache::default()));
        let venue_order_id = VenueOrderId::from("V-SHARED");
        let owner_id = ClientOrderId::from("O-OWNER");
        cache
            .borrow_mut()
            .add_venue_order_id(&owner_id, &venue_order_id, false)
            .unwrap();
        let engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            None,
        );
        let instrument = InstrumentAny::CurrencyPair(audusd_sim());
        let claimant_id = ClientOrderId::from("O-CLAIMANT");
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id())
            .client_order_id(claimant_id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(100_000))
            .price(Price::from("1.00000"))
            .build();
        let OrderEventAny::Initialized(initialized) = order.last_event().clone() else {
            panic!("Expected initialized order");
        };

        let result = engine.materialize_external_order(initialized, venue_order_id, None, None);

        assert!(result.is_none());
        assert!(!cache.borrow().order_exists(&claimant_id));
        assert_eq!(
            cache.borrow().client_order_id(&venue_order_id),
            Some(&owner_id)
        );
        assert_eq!(cache.borrow().venue_order_id(&claimant_id), None);
    }

    #[rstest]
    fn closed_netting_reopen_checks_full_history(
        #[values(false, true)] carry_replay: bool,
        #[values(false, true)] void_opening: bool,
        #[values(None, Some(0), Some(32), Some(64))] duplicate_index: Option<usize>,
    ) {
        let instrument = InstrumentAny::CurrencyPair(audusd_sim());
        let position_id = PositionId::from("P-CLOSED-REPLAY");
        let opening = position_fill(&instrument, position_id, "O-0", "T-0", OrderSide::Buy, 1, 1);
        let mut position = Position::new(&instrument, opening.clone());

        for index in 1..64 {
            let fill = position_fill(
                &instrument,
                position_id,
                &format!("O-{index}"),
                &format!("T-{index}"),
                OrderSide::Buy,
                1,
                index + 1,
            );
            position.try_apply(&fill).unwrap();
        }

        if void_opening {
            let void = OrderFillVoidedSpec::builder()
                .trader_id(opening.trader_id)
                .strategy_id(opening.strategy_id)
                .instrument_id(opening.instrument_id)
                .client_order_id(opening.client_order_id)
                .venue_order_id(opening.venue_order_id)
                .account_id(opening.account_id)
                .trade_id(opening.trade_id)
                .voided_qty(Quantity::from(1))
                .order_side(opening.order_side)
                .order_type(opening.order_type)
                .last_px(opening.last_px)
                .currency(opening.currency)
                .liquidity_side(opening.liquidity_side)
                .position_id(position_id)
                .event_id(UUID4::new())
                .build();
            position
                .apply_fill_void(void, Quantity::from(1), None)
                .unwrap();
        }

        let closing = position_fill(
            &instrument,
            position_id,
            "O-64",
            "T-64",
            OrderSide::Sell,
            if void_opening { 63 } else { 64 },
            66,
        );
        position.try_apply(&closing).unwrap();
        assert!(position.is_closed());
        let history_len = position.replay_events.len();
        let before = serde_json::to_value(&position).unwrap();
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_position_without_order(&position, OmsType::Netting)
            .unwrap();
        let config = ExecutionEngineConfig::builder()
            .carry_replay_events_on_reopen(carry_replay)
            .build()
            .unwrap();
        let engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            Some(config),
        );
        let trade_id =
            duplicate_index.map_or_else(|| "T-NEW".to_string(), |index| format!("T-{index}"));
        let reopening = position_fill(
            &instrument,
            position_id,
            "O-REOPEN",
            &trade_id,
            OrderSide::Buy,
            1,
            67,
        );

        let events = engine
            .open_position(
                &instrument,
                Some(position_id),
                true,
                reopening,
                OmsType::Netting,
            )
            .unwrap();

        let cache = cache.borrow();
        let current = cache.position(&position_id).unwrap();

        if duplicate_index.is_some() {
            assert!(events.is_empty());
            assert_eq!(serde_json::to_value(&*current).unwrap(), before);
        } else {
            assert_eq!(events.len(), 1);
            assert_eq!(current.quantity, Quantity::from(1));
            assert_eq!(
                current.replay_events.len(),
                if carry_replay { history_len + 1 } else { 1 }
            );
        }
    }

    #[rstest]
    #[case::netting(OmsType::Netting, true)]
    #[case::virtual_hedging(OmsType::Hedging, false)]
    fn carry_replay_reopen_transfers_history_allocations(
        #[case] oms_type: OmsType,
        #[case] carry_replay: bool,
    ) {
        let instrument = InstrumentAny::CurrencyPair(audusd_sim());
        let position_id = PositionId::from("P-REOPEN-TRANSFER");
        let opening = position_fill(
            &instrument,
            position_id,
            "O-OPEN",
            "T-OPEN",
            OrderSide::Buy,
            10,
            1,
        );
        let closing = position_fill(
            &instrument,
            position_id,
            "O-CLOSE",
            "T-CLOSE",
            OrderSide::Sell,
            10,
            2,
        );
        let reopening = position_fill(
            &instrument,
            position_id,
            "O-REOPEN",
            "T-REOPEN",
            OrderSide::Buy,
            10,
            3,
        );
        let mut position = Position::new(&instrument, opening.clone());
        position.apply(&closing);

        let fill_voided = OrderFillVoidedSpec::builder()
            .trader_id(opening.trader_id)
            .strategy_id(opening.strategy_id)
            .instrument_id(opening.instrument_id)
            .client_order_id(opening.client_order_id)
            .venue_order_id(opening.venue_order_id)
            .account_id(opening.account_id)
            .correction_id("C-TRANSFER".into())
            .trade_id(opening.trade_id)
            .voided_qty(Quantity::from(1))
            .order_side(opening.order_side)
            .order_type(opening.order_type)
            .last_px(opening.last_px)
            .currency(opening.currency)
            .liquidity_side(opening.liquidity_side)
            .maybe_position_id(opening.position_id)
            .event_id(UUID4::new())
            .ts_event(UnixNanos::from(4))
            .ts_init(UnixNanos::from(4))
            .build();
        position.fill_voids.push(PositionFillVoid {
            event: fill_voided,
            voided_qty: Quantity::from(1),
            commission_voided: None,
        });

        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_position_without_order(&position, oms_type)
            .unwrap();
        {
            let mut cached = cache.borrow_mut();
            let mut position = cached.position_mut(&position_id).unwrap();
            position.replay_events.reserve(8);
            position.fill_voids.reserve(4);
        }
        let (replay_ptr, void_ptr, replay_len, void_len, replay_before, voids_before) = {
            let cache = cache.borrow();
            let position = cache.position(&position_id).unwrap();
            (
                position.replay_events.as_ptr(),
                position.fill_voids.as_ptr(),
                position.replay_events.len(),
                position.fill_voids.len(),
                serde_json::to_value(&position.replay_events).unwrap(),
                serde_json::to_value(&position.fill_voids).unwrap(),
            )
        };
        let config = ExecutionEngineConfig::builder()
            .carry_replay_events_on_reopen(carry_replay)
            .build()
            .unwrap();
        let mut engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            Some(config),
        );

        let events = engine.handle_position_update(&instrument, reopening, oms_type);

        assert_eq!(events.len(), 1);
        let cache = cache.borrow();
        let position = cache.position(&position_id).unwrap();
        assert_eq!(position.replay_events.as_ptr(), replay_ptr);
        assert_eq!(position.fill_voids.as_ptr(), void_ptr);
        assert_eq!(position.replay_events.len(), replay_len + 1);
        assert_eq!(position.fill_voids.len(), void_len);
        assert_eq!(
            serde_json::to_value(&position.replay_events[..replay_len]).unwrap(),
            replay_before,
        );
        assert_eq!(
            serde_json::to_value(&position.fill_voids).unwrap(),
            voids_before
        );
        assert!(matches!(
            &position.replay_events[0],
            PositionReplayEvent::Filled(fill) if fill.event_id == opening.event_id
        ));
    }

    #[rstest]
    fn position_opened_uses_state_captured_before_snapshot_subscriber() {
        let instrument = InstrumentAny::CurrencyPair(audusd_sim());
        let position_id = PositionId::from("P-SNAPSHOT-SUBSCRIBER");
        let fill = position_fill(
            &instrument,
            position_id,
            "O-SNAPSHOT-SUBSCRIBER",
            "T-SNAPSHOT-SUBSCRIBER",
            OrderSide::Buy,
            10,
            1,
        );
        let cache = Rc::new(RefCell::new(Cache::default()));
        let config = ExecutionEngineConfig::builder()
            .snapshot_positions(true)
            .build()
            .unwrap();
        let engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            Some(config),
        );
        set_message_bus(Rc::new(RefCell::new(MessageBus::default())));
        let subscriber_cache = Rc::clone(&cache);
        let topic = switchboard::get_snapshot_position_topic(position_id);
        msgbus::subscribe_any(
            topic.as_str().into(),
            TypedHandler::from_typed::<PositionStateSnapshot, _>(move |_| {
                subscriber_cache
                    .borrow_mut()
                    .position_mut(&position_id)
                    .unwrap()
                    .quantity = Quantity::from(99);
            }),
            None,
        );

        let events = engine
            .open_position(&instrument, None, true, fill.clone(), OmsType::Netting)
            .unwrap();

        assert_eq!(
            cache.borrow().position(&position_id).unwrap().quantity,
            Quantity::from(99)
        );
        let [PositionEvent::PositionOpened(opened)] = events.as_slice() else {
            panic!("Expected one position-opened event");
        };
        assert_eq!(opened.position_id, position_id);
        assert_eq!(opened.opening_order_id, fill.client_order_id);
        assert_eq!(opened.quantity, fill.last_qty);
        assert_eq!(opened.last_px, fill.last_px);
    }

    fn position_fill(
        instrument: &InstrumentAny,
        position_id: PositionId,
        order_id: &str,
        trade_id: &str,
        order_side: OrderSide,
        quantity: u32,
        ts_event: u64,
    ) -> OrderFilled {
        OrderFilledSpec::builder()
            .instrument_id(instrument.id())
            .client_order_id(ClientOrderId::from(order_id))
            .venue_order_id(VenueOrderId::from(order_id))
            .trade_id(TradeId::from(trade_id))
            .order_side(order_side)
            .last_qty(Quantity::from(quantity))
            .last_px(Price::from("1.00000"))
            .currency(instrument.quote_currency())
            .liquidity_side(LiquiditySide::Maker)
            .position_id(position_id)
            .ts_event(UnixNanos::from(ts_event))
            .build()
    }

    fn position_for_account(
        instrument: &InstrumentAny,
        account_id: AccountId,
        strategy_id: StrategyId,
        position_id: PositionId,
        order_side: OrderSide,
        quantity: Quantity,
    ) -> Position {
        let client_order_id = ClientOrderId::from(format!("O-{position_id}"));
        let fill = OrderFilledSpec::builder()
            .strategy_id(strategy_id)
            .instrument_id(instrument.id())
            .client_order_id(client_order_id)
            .venue_order_id(VenueOrderId::from(format!("V-{position_id}")))
            .account_id(account_id)
            .trade_id(TradeId::new(format!("T-{position_id}")))
            .order_side(order_side)
            .last_qty(quantity)
            .last_px(Price::from("1.0"))
            .currency(instrument.quote_currency())
            .liquidity_side(LiquiditySide::Maker)
            .position_id(position_id)
            .commission(Money::from("2 USD"))
            .build();

        Position::new(instrument, fill)
    }

    #[rstest]
    fn live_fact_gated_client_requires_durable_backing() {
        let (mut engine, instrument, _) = nack_engine();
        assert!(!engine.cache.borrow().supports_durable_execution_facts());
        engine.validate_live_execution_fact_backing().unwrap();

        engine
            .register_client(Box::new(
                stubs::StubExecutionClient::new(
                    ClientId::from("SIM"),
                    AccountId::from("SIM-001"),
                    instrument.id().venue,
                    OmsType::Netting,
                    None,
                )
                .with_durable_execution_facts(),
            ))
            .unwrap();

        let error = engine.validate_live_execution_fact_backing().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("requires a durable execution fact backing")
        );
    }

    // Engine holding one accepted BUY 100 limit order O-NACK (venue V-NACK), with a recorder of
    // every event republished on the fill-declined topics
    #[rstest]
    #[case::opt_in(true, true, OmsType::Netting, true)]
    #[case::wrong_instrument(false, true, OmsType::Netting, false)]
    #[case::no_fact_gate(true, false, OmsType::Netting, false)]
    #[case::hedging(true, true, OmsType::Hedging, false)]
    fn deferred_cash_fill_requires_scoped_netting_and_posts_fee_once(
        #[case] scoped: bool,
        #[case] gated: bool,
        #[case] oms: OmsType,
        #[case] applied: bool,
        #[values(false, true)] pending_cancel: bool,
        #[values(40, 100)] units: u64,
    ) {
        use nautilus_model::reports::{ExecutionFillFact, FillCommission};

        let (mut engine, instrument, _) = nack_engine();
        let client_id = ClientId::from("SIM");
        let account_id = AccountId::from("SIM-001");
        let order_id = ClientOrderId::from("O-NACK");
        let scope = if scoped {
            instrument.id()
        } else {
            InstrumentId::from("OTHER.SIM")
        };
        let mut client = stubs::StubExecutionClient::new(
            client_id,
            account_id,
            instrument.id().venue,
            oms,
            None,
        )
        .with_deferred_instrument(scope);

        if gated {
            client = client.with_durable_execution_facts();
        }
        engine.register_client(Box::new(client)).unwrap();
        engine
            .cache
            .borrow_mut()
            .claim_order_clients(&[(order_id, client_id)])
            .unwrap();
        let at = engine.cache.borrow().order(&order_id).unwrap().ts_last();
        if pending_cancel {
            let order = engine.cache.borrow().order(&order_id).unwrap().cloned();
            let pending = OrderPendingCancel::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                order_id,
                Some(account_id),
                UUID4::new(),
                at,
                at,
                false,
                order.venue_order_id(),
                None,
            );
            engine
                .cache
                .borrow_mut()
                .update_order(&OrderEventAny::PendingCancel(pending))
                .unwrap();
        }
        let mut fact = ExecutionFillFact {
            account_id,
            instrument_id: instrument.id(),
            venue_order_id: VenueOrderId::from("V-NACK"),
            trade_id: TradeId::from("T-DEFERRED"),
            order_side: OrderSide::Buy,
            last_qty: Quantity::from(units),
            last_px: Price::from("1.00000"),
            commission: FillCommission::Unknown,
            liquidity_side: LiquiditySide::Taker,
            client_order_id: Some(order_id),
            venue_position_id: None,
            ts_event: at,
            ts_init: at,
        };
        let updates = Rc::new(RefCell::new(Vec::new()));
        let received = Rc::clone(&updates);
        let cache = Rc::clone(&engine.cache);
        msgbus::subscribe_any(
            EXECUTION_FACT_TOPIC.into(),
            TypedHandler::from_typed::<ExecutionFactBatch, _>(move |batch| {
                assert_eq!(batch.client_id, client_id);
                assert_eq!(batch.facts.len(), 1);
                let update = &batch.facts[0];
                assert_eq!(
                    cache
                        .borrow()
                        .execution_fact(account_id, update.instrument_id, update.trade_id)
                        .unwrap()
                        .as_ref(),
                    Some(update)
                );
                received.borrow_mut().push(update.commission);
            }),
            None,
        );
        let observe = |engine: &mut ExecutionEngine, fact: &ExecutionFillFact| {
            engine
                .observe_execution_facts(&ExecutionFactBatch {
                    client_id,
                    facts: vec![fact.clone()],
                })
                .unwrap();
            assert_eq!(
                engine
                    .cache
                    .borrow()
                    .execution_fact(fact.account_id, fact.instrument_id, fact.trade_id)
                    .unwrap()
                    .as_ref(),
                Some(fact)
            );
            engine.execution_fact_application_state(client_id, fact)
        };
        let state = observe(&mut engine, &fact);

        assert_eq!(*updates.borrow(), [FillCommission::Unknown]);
        if !applied {
            assert_eq!(state, ExecutionFactApplicationState::Pending);
            assert!(
                engine
                    .cache
                    .borrow()
                    .order(&order_id)
                    .unwrap()
                    .filled_qty()
                    .is_zero()
            );
            return;
        }
        assert_eq!(state, ExecutionFactApplicationState::FeePending);
        assert_eq!(observe(&mut engine, &fact), state);
        let expected = if units == 100 {
            OrderStatus::Filled
        } else if pending_cancel {
            OrderStatus::PendingCancel
        } else {
            OrderStatus::PartiallyFilled
        };
        {
            let cache = engine.cache.borrow();
            let order = cache.order(&order_id).unwrap();
            assert_eq!(order.status(), expected);
            assert_eq!(
                order.has_pending_cancel_command(),
                pending_cancel && units < 100
            );
            assert_eq!(order.filled_qty(), fact.last_qty);
            assert!(order.commissions().is_empty());
            let position = cache
                .position(cache.position_id(&order_id).unwrap())
                .unwrap();
            assert_eq!(position.quantity, fact.last_qty);
            assert!(position.commissions().is_empty());
        }
        fact.commission = FillCommission::Final(Money::from("0.12 USD"));
        fact.ts_init = (at.as_u64() + 1).into();

        for _ in 0..2 {
            assert_eq!(
                observe(&mut engine, &fact),
                ExecutionFactApplicationState::Settled
            );
            let cache = engine.cache.borrow();
            let order = cache.order(&order_id).unwrap();
            assert_eq!(order.filled_qty(), fact.last_qty);
            assert_eq!(order.status(), expected);
            assert_eq!(order.trade_ids().len(), 1);
            let position = cache
                .position(cache.position_id(&order_id).unwrap())
                .unwrap();
            assert_eq!(position.quantity, fact.last_qty);
            assert_eq!(position.commissions(), vec![Money::from("0.12 USD")]);
            let account = cache.account(&account_id).unwrap();
            assert_eq!(
                account.balance(None).unwrap().total,
                Money::from("1000000 USD")
            );
        }
        assert_eq!(
            *updates.borrow(),
            [FillCommission::Unknown, fact.commission]
        );
    }

    #[rstest]
    fn fact_gated_native_events_cannot_bypass_admission() {
        use nautilus_model::reports::{ExecutionFillFact, FillCommission};
        let (mut engine, instrument, _) = nack_engine();
        let client_id = ClientId::from("SIM");
        let account_id = AccountId::from("SIM-001");
        let order_id = ClientOrderId::from("O-NACK");
        let venue_order_id = VenueOrderId::from("V-NACK");
        engine
            .register_client(Box::new(
                stubs::StubExecutionClient::new(
                    client_id,
                    account_id,
                    instrument.id().venue,
                    OmsType::Netting,
                    None,
                )
                .with_durable_execution_facts(),
            ))
            .unwrap();
        engine
            .cache
            .borrow_mut()
            .claim_order_clients(&[(order_id, client_id)])
            .unwrap();
        let at = engine.cache.borrow().order(&order_id).unwrap().ts_last();
        let fee = Money::new(1.0, instrument.quote_currency());
        let fact = ExecutionFillFact {
            account_id,
            instrument_id: instrument.id(),
            venue_order_id,
            trade_id: TradeId::from("T-NATIVE-GATED"),
            order_side: OrderSide::Buy,
            last_qty: Quantity::from(40),
            last_px: Price::from("1.00000"),
            commission: FillCommission::Final(fee),
            liquidity_side: LiquiditySide::Taker,
            client_order_id: Some(order_id),
            venue_position_id: None,
            ts_event: at,
            ts_init: at,
        };
        let mut fill = nack_order_fill(&instrument, fact.trade_id.as_str(), fact.last_qty);
        {
            let cache = engine.cache.borrow();
            let order = cache.order(&order_id).unwrap();
            fill.trader_id = order.trader_id();
            fill.strategy_id = order.strategy_id();
        }
        fill.ts_event = at;
        fill.ts_init = at;
        fill.commission = Some(fee);
        fill.position_id = None;
        engine.process(&OrderEventAny::Filled(fill.clone()));
        assert!(
            engine
                .cache
                .borrow()
                .order(&order_id)
                .unwrap()
                .filled_qty()
                .is_zero()
        );
        let mut pending = fact.clone();
        pending.commission = FillCommission::Unknown;
        engine
            .admit_execution_facts(&ExecutionFactBatch {
                client_id,
                facts: vec![pending],
            })
            .unwrap();
        let mut quantity_only = fill.clone();
        quantity_only.commission = None;
        engine.process(&OrderEventAny::Filled(quantity_only));
        engine.process(&OrderEventAny::Filled(fill.clone()));
        assert!(
            engine
                .cache
                .borrow()
                .order(&order_id)
                .unwrap()
                .filled_qty()
                .is_zero()
        );

        engine
            .admit_execution_facts(&ExecutionFactBatch {
                client_id,
                facts: vec![fact],
            })
            .unwrap();
        engine.project_reconciliation_fill(&fill);
        engine.project_reconciliation_fill_with_snapshot(&fill, None);
        let mut marked = fill.clone();
        marked.info = Some([(DEFERRED_COMMISSION_KEY.into(), "true".into())].into());
        engine.process(&OrderEventAny::Filled(marked));
        let mut forged_report = fill.clone();
        forged_report.reconciliation = true;
        forged_report.causation_id = Some(UUID4::new());
        engine.process(&OrderEventAny::Filled(forged_report));
        let mut forged = fill.clone();
        forged.last_px = Price::from("1.10000");
        engine.process(&OrderEventAny::Filled(forged));
        assert!(
            engine
                .cache
                .borrow()
                .order(&order_id)
                .unwrap()
                .filled_qty()
                .is_zero()
        );

        engine.process(&OrderEventAny::Filled(fill.clone()));
        assert_eq!(
            engine.cache.borrow().order(&order_id).unwrap().filled_qty(),
            Quantity::from(40)
        );
        let voided = nack_order_fill_void(&fill, fill.last_qty);
        engine.process(&OrderEventAny::FillVoided(voided));
        assert_eq!(
            engine.cache.borrow().order(&order_id).unwrap().filled_qty(),
            Quantity::from(40)
        );
        engine.process(&OrderEventAny::Filled(fill));
        assert_eq!(
            engine.cache.borrow().order(&order_id).unwrap().filled_qty(),
            Quantity::from(40)
        );
    }

    #[rstest]
    fn fact_gated_legacy_reports_cannot_bypass_admission(#[values(false, true)] bundled: bool) {
        use nautilus_model::reports::{ExecutionFillFact, FillCommission};
        let (mut engine, instrument, _) = nack_engine();
        let client_id = ClientId::from("SIM");
        let account_id = AccountId::from("SIM-001");
        let order_id = ClientOrderId::from("O-NACK");
        let venue_order_id = VenueOrderId::from("V-NACK");
        engine
            .register_client(Box::new(
                stubs::StubExecutionClient::new(
                    client_id,
                    account_id,
                    instrument.id().venue,
                    OmsType::Netting,
                    None,
                )
                .with_durable_execution_facts(),
            ))
            .unwrap();
        engine
            .cache
            .borrow_mut()
            .claim_order_clients(&[(order_id, client_id)])
            .unwrap();
        let at = engine.cache.borrow().order(&order_id).unwrap().ts_last();
        let fact = ExecutionFillFact {
            account_id,
            instrument_id: instrument.id(),
            venue_order_id,
            trade_id: TradeId::from("T-GATED-A"),
            order_side: OrderSide::Buy,
            last_qty: Quantity::from(40),
            last_px: Price::from("1.00000"),
            commission: FillCommission::Final(Money::new(1.0, instrument.quote_currency())),
            liquidity_side: LiquiditySide::Taker,
            client_order_id: Some(order_id),
            venue_position_id: None,
            ts_event: at,
            ts_init: at,
        };
        let report = fact.clone().into_final_report().unwrap();
        let status = {
            let cache = engine.cache.borrow();
            let order = cache.order(&order_id).unwrap();
            OrderStatusReport::new(
                account_id,
                instrument.id(),
                Some(order_id),
                venue_order_id,
                Some(order.order_side()),
                order.order_type(),
                order.time_in_force(),
                OrderStatus::PartiallyFilled,
                order.quantity(),
                Quantity::from(40),
                at,
                at,
                at,
                None,
            )
            .with_price(Price::from("1.00000"))
        };
        engine.reconcile_fill_report(&report);
        engine.reconcile_order_with_fills(&status, std::slice::from_ref(&report));
        assert!(
            engine
                .cache
                .borrow()
                .order(&order_id)
                .unwrap()
                .filled_qty()
                .is_zero()
        );
        let mut pending = fact.clone();
        pending.commission = FillCommission::Unknown;
        engine
            .admit_execution_facts(&ExecutionFactBatch {
                client_id,
                facts: vec![pending],
            })
            .unwrap();
        engine.reconcile_fill_report(&report);
        assert!(
            engine
                .cache
                .borrow()
                .order(&order_id)
                .unwrap()
                .filled_qty()
                .is_zero()
        );

        engine
            .admit_execution_facts(&ExecutionFactBatch {
                client_id,
                facts: vec![fact],
            })
            .unwrap();
        let mut settlement = report.clone();
        settlement.is_settlement = true;
        assert!(
            engine
                .verify_fact_backed_reports(None, std::slice::from_ref(&settlement))
                .is_err()
        );
        assert!(!engine.reconcile_position_settlement(&settlement));
        let mut changed = report.clone();
        changed.commission = Money::new(2.0, instrument.quote_currency());
        engine.reconcile_fill_report(&changed);
        let mut missing = report.clone();
        missing.trade_id = TradeId::from("T-GATED-B");
        engine.reconcile_order_with_fills(&status, &[report.clone(), missing]);
        engine.reconcile_order_with_fills(&status, &[report.clone(), report.clone()]);
        assert!(
            engine
                .cache
                .borrow()
                .order(&order_id)
                .unwrap()
                .filled_qty()
                .is_zero()
        );

        if bundled {
            engine.reconcile_order_with_fills(&status, std::slice::from_ref(&report));
        } else {
            engine.reconcile_fill_report(&report);
        }
        assert!(matches!(
            engine.cache.borrow().order(&order_id).unwrap().last_event(),
            OrderEventAny::Filled(fill) if fill.causation_id == Some(report.report_id)
        ));
        assert_eq!(
            engine.cache.borrow().order(&order_id).unwrap().filled_qty(),
            Quantity::from(40)
        );
        engine.reconcile_fill_report(&report);
        assert_eq!(
            engine.cache.borrow().order(&order_id).unwrap().filled_qty(),
            Quantity::from(40)
        );
    }

    #[rstest]
    fn retained_replacements_require_a_complete_owned_sequence() {
        let (_, instrument, _) = nack_engine();
        let cache = Cache::default();
        let account = AccountId::from("SIM-001");
        let id = ClientOrderId::from("O-RECOVERY-AMEND");
        let old = VenueOrderId::from("V0");
        let final_id = VenueOrderId::from("V2");
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id())
            .client_order_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(100))
            .price(Price::from("1.00000"))
            .build();
        order
            .apply(TestOrderEventStubs::submitted(&order, account))
            .unwrap();
        order
            .apply(TestOrderEventStubs::accepted(&order, account, old))
            .unwrap();
        let at = order.ts_last();
        let update = |venue, quantity| {
            OrderUpdated::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id(),
                id,
                quantity,
                UUID4::new(),
                at,
                at,
                true,
                Some(venue),
                Some(account),
                order.price(),
                None,
                None,
                false,
                None,
            )
        };
        let first = update(VenueOrderId::from("V1"), Quantity::from(80));
        let last = update(final_id, Quantity::from(60));
        let report = OrderStatusReport::new(
            account,
            instrument.id(),
            Some(id),
            final_id,
            Some(order.order_side()),
            order.order_type(),
            order.time_in_force(),
            OrderStatus::Accepted,
            last.quantity,
            Quantity::from(0),
            at,
            at,
            at,
            None,
        )
        .with_price(Price::from("1.00000"));
        let project =
            |updates: &[OrderUpdated]| project_retained_updates(&cache, &order, &report, updates);
        assert!(project(&[]).is_err());
        assert!(project(std::slice::from_ref(&first)).is_err());
        for invalid in [
            OrderUpdated {
                account_id: Some(AccountId::from("SIM-002")),
                ..last
            },
            OrderUpdated {
                venue_order_id: Some(old),
                ..last
            },
            OrderUpdated {
                reconciliation: false,
                ..last
            },
            OrderUpdated {
                event_id: first.event_id,
                ..last
            },
            OrderUpdated {
                quantity: Quantity::from(61),
                ..last
            },
        ] {
            assert!(project(&[first, invalid]).is_err());
        }
        let projected = project(&[first, last]).unwrap();
        assert_eq!(projected.quantity(), Quantity::from(60));
        assert_eq!(projected.venue_order_id(), Some(final_id));
        assert_eq!(order.venue_order_id(), Some(old));
        assert_eq!(order.quantity(), Quantity::from(100));
    }

    fn reopened_position(id: PositionId, fills: u64) -> Position {
        let instrument = InstrumentAny::CurrencyPair(audusd_sim());
        let fill = |n: u64| {
            let mut fill = OrderFilledSpec::builder()
                .instrument_id(instrument.id())
                .position_id(id)
                .last_qty(Quantity::from(100))
                .last_px(Price::from("1.00000"))
                .build();
            fill.event_id = UUID4::new();
            fill.trade_id = TradeId::new(format!("T-{n}"));
            fill.client_order_id = ClientOrderId::new(format!("O-{n}"));
            fill.ts_event = n.into();
            if n.is_multiple_of(2) {
                fill.order_side = OrderSide::Sell;
                fill.last_px = Price::from("1.10000");
            } else {
                fill.order_side = OrderSide::Buy;
            }
            fill
        };
        let mut position = Position::new(&instrument, fill(1));
        for n in 2..=fills {
            position.apply(&fill(n));
        }
        position
    }

    fn reopened_bond(id: PositionId, deferred: bool) -> Position {
        use nautilus_model::{
            financial::{DatedTerms, MarginRates, MoneyTerms, QuoteConvention, TermsBook},
            identifiers::Symbol,
            instruments::Bond,
        };
        use rust_decimal::Decimal;

        let currency = "RUB".parse().unwrap();
        let instrument: InstrumentId = "OFZ.MOEX".parse().unwrap();
        let terms = TermsBook::new(vec![DatedTerms {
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
        }])
        .unwrap();
        let bond = Bond::new(
            instrument,
            Symbol::from("OFZ"),
            1_u64.into(),
            100_u64.into(),
            1_u64.into(),
            1_u64.into(),
            2,
            &terms,
        )
        .unwrap();
        let fill = |n: u64| {
            OrderFilledSpec::builder()
                .instrument_id(instrument)
                .position_id(id)
                .account_id(AccountId::from("TBANK_SANDBOX-001"))
                .strategy_id(StrategyId::from("EXTERNAL"))
                .reconciliation(true)
                .trade_id(TradeId::new(format!("T-{n}")))
                .client_order_id(ClientOrderId::new(format!("O-{n}")))
                .order_side(if n.is_multiple_of(2) {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                })
                .last_qty(Quantity::from(1))
                .last_px(Price::from("99.50"))
                .currency(currency)
                .commission(Money::from("0.25 RUB"))
                .ts_event(n.into())
                .build()
        };
        let mut first = fill(1);
        if deferred {
            first.commission = None;
        }
        let mut position =
            Position::from_reported_bond_fill(&InstrumentAny::Bond(bond), first).unwrap();
        for n in 2..=7 {
            position.try_apply(&fill(n)).unwrap();
        }
        position
    }

    #[rstest]
    #[case::empty(&[], false, false)]
    #[case::gap(&[0, 2], false, false)]
    #[case::complete(&[0, 1, 2], true, false)]
    #[case::anchored_gap(&[0, 2], true, true)]
    #[case::reordered(&[1, 0], false, true)]
    fn recovered_bond_archive_preserves_unpriced_cycles(
        #[case] retained: &[usize],
        #[case] anchored: bool,
        #[case] reject: bool,
    ) {
        let (mut engine, _, _) = nack_engine();
        engine.config.carry_replay_events_on_reopen = true;
        if anchored {
            engine.set_snapshot_anchorer(Some(Rc::new(|_| Ok(()))));
        }
        let id = PositionId::from("P-BOND");
        let position = reopened_bond(id, false);
        let cycles = position.replay_closed_cycles().unwrap();
        let mut source = Cache::default();
        let mut blobs = Vec::new();
        {
            let mut cache = engine.cache.borrow_mut();
            cache.add_position(&position, OmsType::Netting).unwrap();
            for &i in retained {
                let snapshot = source.snapshot_position_encoded(&cycles[i]).unwrap();
                cache
                    .restore_snapshot_blob(&snapshot.blob_ref, snapshot.blob.clone())
                    .unwrap();
                blobs.push(snapshot);
            }
        }

        for _ in 0..2 {
            assert_eq!(engine.repair_verified_positions([id]).is_err(), reject);
            let mut cache = engine.cache.borrow_mut();
            let actual = cache.position_trade_snapshots(&id);
            let expected = if reject { retained } else { &[0, 1, 2] };
            assert_eq!(actual.len(), expected.len());
            for (snapshot, &i) in actual.iter().zip(expected) {
                assert_eq!(snapshot.events, cycles[i].events);
                assert_eq!(snapshot.realized_pnl, None);
                assert_eq!(snapshot.commissions(), vec![Money::from("0.50 RUB")]);
            }
            assert_eq!(cache.position(&id).unwrap().events, position.events);
            for anchor in &blobs {
                assert_eq!(
                    cache.load_snapshot_blob(&anchor.blob_ref).unwrap().as_ref(),
                    Some(&anchor.blob)
                );
            }
        }
    }

    #[rstest]
    #[case::absent(0)]
    #[case::partial(1)]
    #[case::complete(3)]
    fn external_bond_archive_requires_complete_retained_history(#[case] retained: usize) {
        let account = AccountId::from("TBANK_SANDBOX-001");
        let instrument = InstrumentId::from("OFZ.MOEX");
        let id = nautilus_common::cache::external_netting_position_id(instrument, account);
        let position = reopened_bond(id, false);
        let mut cache = Cache::default();
        cache
            .add_position_without_order(&position, OmsType::Netting)
            .unwrap();
        for cycle in position
            .replay_closed_cycles()
            .unwrap()
            .iter()
            .take(retained)
        {
            cache.snapshot_position_encoded(cycle).unwrap();
        }

        for _ in 0..2 {
            let result = cache.restore_external_position_snapshots(account, instrument.venue);
            assert_eq!(result.is_err(), retained == 1);
            assert_eq!(
                cache.position_snapshot_count(&id),
                if retained == 1 { 1 } else { 3 }
            );
        }
    }

    #[rstest]
    fn archived_bond_fee_finalization_updates_the_original_cycle_only() {
        let (mut engine, _, _) = nack_engine();
        engine.config.carry_replay_events_on_reopen = true;
        let id = PositionId::from("P-FEE");
        let mut position = reopened_bond(id, true);
        let cycles = position.replay_closed_cycles().unwrap();
        let first = &cycles[0].events[0];
        let report = FillReport::new(
            first.account_id,
            first.instrument_id,
            first.venue_order_id,
            first.trade_id,
            first.order_side,
            first.last_qty,
            first.last_px,
            Money::from("0.15 RUB"),
            first.liquidity_side,
            Some(first.client_order_id),
            None,
            first.ts_event,
            first.ts_init,
            None,
        );
        {
            let mut cache = engine.cache.borrow_mut();
            cache.add_position(&position, OmsType::Netting).unwrap();
            for cycle in &cycles {
                cache.snapshot_position(cycle).unwrap();
            }
        }
        let prior = position
            .finalize_execution_commission(first.client_order_id, first.trade_id, report.commission)
            .unwrap();
        assert_eq!(prior, None);
        engine
            .cache
            .borrow_mut()
            .update_position(&position)
            .unwrap();
        engine.publish_observed_fee_position(&position, prior, &report);
        let cache = engine.cache.borrow();
        let actual = cache.position_trade_snapshots(&id);
        assert_eq!(actual.len(), 3);
        assert_eq!(actual[0].commissions(), vec![Money::from("0.40 RUB")]);
        assert_eq!(actual[0].events[0].commission, Some(report.commission));
        for (i, cycle) in actual.iter().enumerate().skip(1) {
            assert_eq!(cycle.events, cycles[i].events);
            assert_eq!(cycle.commissions(), cycles[i].commissions());
        }
        assert!(actual.iter().all(|cycle| cycle.realized_pnl.is_none()));
    }

    #[rstest]
    #[case::missing_tail(&[0])]
    #[case::missing_start(&[1, 2])]
    #[case::missing_middle(&[0, 2])]
    #[case::complete(&[0, 1, 2])]
    fn recovered_financial_archive_matches_cycles_before_rebuilding(#[case] retained: &[usize]) {
        let (mut engine, _, _) = nack_engine();
        engine.config.carry_replay_events_on_reopen = true;
        let id = PositionId::from("P-ARCHIVE");
        let position = reopened_position(id, 7);
        let cycles = position.replay_closed_cycles().unwrap();
        assert_eq!(cycles.len(), 3);
        {
            let mut cache = engine.cache.borrow_mut();
            cache.add_position(&position, OmsType::Netting).unwrap();
            for &i in retained {
                cache.snapshot_position(&cycles[i]).unwrap();
            }
        }

        for _ in 0..2 {
            engine.repair_verified_positions([id]).unwrap();
            let cache = engine.cache.borrow();
            let actual = cache.position_trade_snapshots(&id);
            assert_eq!(actual.len(), 3);
            for (close, expected) in actual.iter().zip(&cycles) {
                assert_eq!(
                    close.events.last().unwrap().event_id,
                    expected.events.last().unwrap().event_id
                );
                assert_eq!(close.realized_pnl, expected.realized_pnl);
            }
            assert_eq!(
                cache.position_snapshot_revision(&id),
                u64::from(retained.len() < 3)
            );
            assert_eq!(cache.position(&id).unwrap().quantity, position.quantity);
        }
    }

    #[rstest]
    fn replaying_same_closed_cycle_does_not_move_the_journal_anchor() {
        let (mut engine, _, _) = nack_engine();
        let calls = Rc::new(std::cell::Cell::new(0));
        let captured = Rc::clone(&calls);
        engine.set_snapshot_anchorer(Some(Rc::new(move |_| {
            captured.set(captured.get() + 1);
            Ok(())
        })));
        let position = reopened_position(PositionId::from("P-CYCLE"), 7);
        let cycles = position.replay_closed_cycles().unwrap();
        engine.snapshot_position(&cycles[0]).unwrap();
        engine.snapshot_position(&cycles[0]).unwrap();
        assert_eq!(calls.get(), 1);
        engine.snapshot_position(&cycles[1]).unwrap();
        assert_eq!(calls.get(), 2);
    }

    #[rstest]
    fn recovered_financial_archive_preserves_anchored_closes() {
        let (mut engine, _, _) = nack_engine();
        engine.config.carry_replay_events_on_reopen = true;
        engine.set_snapshot_anchorer(Some(Rc::new(|_| Ok(()))));
        let id = PositionId::from("P-ANCHORED");
        let position = reopened_position(id, 8);
        let cycles = position.replay_closed_cycles().unwrap();
        let anchor = {
            let mut cache = engine.cache.borrow_mut();
            cache.add_position(&position, OmsType::Netting).unwrap();
            cache.snapshot_position_encoded(&cycles[0]).unwrap()
        };

        assert!(engine.repair_verified_positions([id]).is_err());
        {
            let mut cache = engine.cache.borrow_mut();
            assert_eq!(cache.position_snapshot_count(&id), 1);
            for cycle in &cycles[1..] {
                cache.snapshot_position_encoded(cycle).unwrap();
            }
            cache.snapshot_position_encoded(&position).unwrap();
        }

        engine.repair_verified_positions([id]).unwrap();
        let mut cache = engine.cache.borrow_mut();
        assert_eq!(cache.position_snapshot_revision(&id), 0);
        assert_eq!(cache.position_snapshot_count(&id), 4);
        assert_eq!(
            cache.load_snapshot_blob(&anchor.blob_ref).unwrap(),
            Some(anchor.blob)
        );
    }

    #[rstest]
    #[case::duplicate(&[0, 0])]
    #[case::reordered(&[1, 0])]
    #[case::conflict(&[0, 3])]
    fn recovered_financial_archive_rejects_conflicts_atomically(#[case] retained: &[usize]) {
        let (mut engine, _, _) = nack_engine();
        engine.config.carry_replay_events_on_reopen = true;
        let first = PositionId::from("P-FIRST");
        let second = PositionId::from("P-SECOND");
        let position = reopened_position(second, 7);
        let mut cycles = position.replay_closed_cycles().unwrap();
        let mut conflict = cycles[1].clone();
        conflict.realized_pnl = Some(Money::from("99 USD"));
        cycles.push(conflict);
        {
            let mut cache = engine.cache.borrow_mut();
            cache
                .add_position(&reopened_position(first, 7), OmsType::Netting)
                .unwrap();
            cache.add_position(&position, OmsType::Netting).unwrap();
            // Simulate distinct persisted records. Normal writes now deduplicate
            // consecutive snapshots of the same closed cycle.
            for (offset, &i) in retained.iter().enumerate() {
                let frame = Cache::default()
                    .snapshot_position_encoded(&cycles[i])
                    .unwrap();
                let prefix = CacheSnapshotRef::POSITION_PREFIX;
                cache
                    .restore_snapshot_blob(&format!("{prefix}{second}/{offset}"), frame.blob)
                    .unwrap();
            }
        }

        assert!(engine.repair_verified_positions([first, second]).is_err());
        let cache = engine.cache.borrow();
        assert_eq!(cache.position_snapshot_count(&first), 0);
        assert_eq!(cache.position_snapshot_count(&second), retained.len());
        assert_eq!(cache.position_snapshot_revision(&second), 0);
    }

    #[rstest]
    fn retained_lifecycle_recovers_submitted_order_once_and_rejects_missing_trade() {
        use nautilus_model::reports::{ExecutionFillFact, FillCommission};

        let (mut engine, instrument, _) = nack_engine();
        let client_id = ClientId::from("SIM");
        let account_id = AccountId::from("SIM-001");
        let order_id = ClientOrderId::from("O-RECOVERY-ACCEPT");
        let venue_order_id = VenueOrderId::from("V-RECOVERY-ACCEPT");
        engine
            .register_client(Box::new(stubs::StubExecutionClient::new(
                client_id,
                account_id,
                instrument.id().venue,
                OmsType::Netting,
                None,
            )))
            .unwrap();
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id())
            .client_order_id(order_id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(100))
            .price(Price::from("1.00000"))
            .build();
        engine
            .cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client_id), false)
            .unwrap();
        let submitted = TestOrderEventStubs::submitted(&order, account_id);
        engine.cache.borrow_mut().update_order(&submitted).unwrap();
        let at = engine.cache.borrow().order(&order_id).unwrap().ts_last();
        let report = OrderStatusReport::new(
            account_id,
            instrument.id(),
            Some(order_id),
            venue_order_id,
            Some(order.order_side()),
            order.order_type(),
            order.time_in_force(),
            OrderStatus::PartiallyFilled,
            order.quantity(),
            Quantity::from(40),
            at,
            at,
            at,
            None,
        )
        .with_price(Price::from("1.00000"));
        let fact = ExecutionFillFact {
            account_id,
            instrument_id: instrument.id(),
            venue_order_id,
            trade_id: TradeId::from("T-RECOVERY-ACCEPT"),
            order_side: OrderSide::Buy,
            last_qty: Quantity::from(40),
            last_px: Price::from("1.00000"),
            commission: FillCommission::Unknown,
            liquidity_side: LiquiditySide::Taker,
            client_order_id: Some(order_id),
            venue_position_id: None,
            ts_event: at,
            ts_init: at,
        };

        assert!(
            engine
                .recover_retained_order_acceptance(client_id, std::slice::from_ref(&report), &[],)
                .is_err()
        );
        assert_eq!(
            engine.cache.borrow().order(&order_id).unwrap().status(),
            OrderStatus::Submitted
        );
        engine
            .recover_retained_order_acceptance(
                client_id,
                std::slice::from_ref(&report),
                std::slice::from_ref(&fact),
            )
            .unwrap();
        let count = {
            let cache = engine.cache.borrow();
            let order = cache.order(&order_id).unwrap();
            assert_eq!(order.status(), OrderStatus::Accepted);
            assert_eq!(order.venue_order_id(), Some(venue_order_id));
            assert!(order.filled_qty().is_zero());
            order.events().len()
        };
        engine
            .recover_retained_order_acceptance(client_id, &[report], &[fact])
            .unwrap();
        assert_eq!(
            engine
                .cache
                .borrow()
                .order(&order_id)
                .unwrap()
                .events()
                .len(),
            count
        );
    }

    #[rstest]
    #[case::unfilled(0)]
    #[case::partial(40)]
    fn retained_cancel_requires_exact_dispatch_proof(#[case] filled: u64) {
        let (engine, instrument, _) = nack_engine();
        let id = ClientOrderId::from("O-NACK");
        let account = AccountId::from("SIM-001");
        let venue = VenueOrderId::from("V-NACK");
        let mut order = engine.cache.borrow().order(&id).unwrap().cloned();

        if filled > 0 {
            let fill = nack_order_fill(&instrument, "T-CANCEL", Quantity::from(filled));
            order.apply(OrderEventAny::Filled(fill)).unwrap();
        }
        let status = order.status();
        let at = order.ts_last();
        let command = UUID4::new();
        let mut marker = OrderPendingCancel::new(
            order.trader_id(),
            order.strategy_id(),
            instrument.id(),
            id,
            Some(account),
            UUID4::new(),
            at,
            at,
            false,
            Some(venue),
            None,
        );
        let report = OrderStatusReport::new(
            account,
            instrument.id(),
            Some(id),
            venue,
            Some(order.order_side()),
            order.order_type(),
            order.time_in_force(),
            status,
            order.quantity(),
            order.filled_qty(),
            order.ts_accepted().unwrap_or(at),
            at,
            at,
            None,
        )
        .with_price(order.price().unwrap());
        let mut legacy = order.clone();
        legacy.apply(OrderEventAny::PendingCancel(marker)).unwrap();
        assert!(
            interrupted_cancel_denial(&legacy, &report, at, |_| Ok(true))
                .unwrap()
                .is_none()
        );
        marker.causation_id = Some(command);
        order.apply(OrderEventAny::PendingCancel(marker)).unwrap();
        let recover = |row: &OrderStatusReport, proof| {
            interrupted_cancel_denial(&order, row, at, |key| Ok(key == command && proof))
        };
        assert!(recover(&report, false).unwrap().is_none());
        let mut other = report.clone();
        other.venue_order_id = VenueOrderId::from("OTHER");
        assert!(recover(&other, true).unwrap().is_none());
        other = report.clone();
        other.order_status = OrderStatus::Canceled;
        assert!(recover(&other, true).unwrap().is_none());
        other = report.clone();
        other.filled_qty = Quantity::from(50);
        assert!(recover(&other, true).unwrap().is_none());
        let denial = recover(&report, true).unwrap().unwrap();
        assert!(matches!(&denial, OrderEventAny::CancelDenied(event)
            if event.causation_id == Some(command)));
        order.apply(denial).unwrap();
        assert_eq!(order.status(), status);
        assert_eq!(order.filled_qty(), report.filled_qty);
        assert!(!order.has_pending_cancel_command());
        assert!(
            interrupted_cancel_denial(&order, &report, at, |_| Ok(true))
                .unwrap()
                .is_none()
        );
    }

    #[rstest]
    fn retained_unchanged_report_alone_cannot_resolve_pending_modify() {
        let (mut engine, instrument, _) = nack_engine();
        let client = ClientId::from("SIM");
        let account = AccountId::from("SIM-001");
        let id = ClientOrderId::from("O-NACK");
        let venue = VenueOrderId::from("V-NACK");
        engine
            .register_client(Box::new(stubs::StubExecutionClient::new(
                client,
                account,
                instrument.id().venue,
                OmsType::Netting,
                None,
            )))
            .unwrap();
        engine
            .cache
            .borrow_mut()
            .claim_order_clients(&[(id, client)])
            .unwrap();
        let order = engine.cache.borrow().order(&id).unwrap().cloned();
        let at = order.ts_last();
        let command = UUID4::new();
        let marker = OrderPendingUpdate::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            id,
            Some(account),
            UUID4::new(),
            at,
            at,
            false,
            Some(venue),
            None,
            Some(command),
        );
        engine
            .cache
            .borrow_mut()
            .update_order(&OrderEventAny::PendingUpdate(marker))
            .unwrap();
        let report = OrderStatusReport::new(
            account,
            instrument.id(),
            Some(id),
            venue,
            Some(order.order_side()),
            order.order_type(),
            order.time_in_force(),
            OrderStatus::Accepted,
            order.quantity(),
            order.filled_qty(),
            order.ts_accepted().unwrap_or(at),
            at,
            at,
            None,
        )
        .with_price(order.price().unwrap());
        engine
            .recover_retained_order_acceptance(client, &[report], &[])
            .unwrap();
        let cache = engine.cache.borrow();
        let retained = cache.order(&id).unwrap();
        assert_eq!(retained.status(), OrderStatus::PendingUpdate);
        assert!(retained.has_pending_command(OrderStatus::PendingUpdate, command));
    }

    #[rstest]
    #[case::unfilled(0, OrderStatus::Accepted)]
    #[case::partial(40, OrderStatus::Accepted)]
    #[case::pending_cancel_with_missing_final_fill(40, OrderStatus::PendingCancel)]
    #[case::pending_update(0, OrderStatus::PendingUpdate)]
    fn retained_terminal_cancel_requires_verified_fills_and_is_idempotent(
        #[case] qty: u64,
        #[case] initial: OrderStatus,
    ) {
        use nautilus_model::reports::{ExecutionFillFact, FillCommission};

        let (mut engine, instrument, _) = nack_engine();
        let client_id = ClientId::from("SIM");
        let account_id = AccountId::from("SIM-001");
        let order_id = ClientOrderId::from("O-NACK");
        let venue_order_id = VenueOrderId::from("V-NACK");
        engine
            .register_client(Box::new(stubs::StubExecutionClient::new(
                client_id,
                account_id,
                instrument.id().venue,
                OmsType::Netting,
                None,
            )))
            .unwrap();
        engine
            .cache
            .borrow_mut()
            .claim_order_clients(&[(order_id, client_id)])
            .unwrap();
        let order = engine.cache.borrow().order(&order_id).unwrap().cloned();
        let at = order.ts_last();
        let pending = match initial {
            OrderStatus::PendingCancel => {
                Some(OrderEventAny::PendingCancel(OrderPendingCancel::new(
                    order.trader_id(),
                    order.strategy_id(),
                    order.instrument_id(),
                    order_id,
                    Some(account_id),
                    UUID4::new(),
                    at,
                    at,
                    false,
                    Some(venue_order_id),
                    None,
                )))
            }
            OrderStatus::PendingUpdate => {
                Some(OrderEventAny::PendingUpdate(OrderPendingUpdate::new(
                    order.trader_id(),
                    order.strategy_id(),
                    order.instrument_id(),
                    order_id,
                    Some(account_id),
                    UUID4::new(),
                    at,
                    at,
                    false,
                    Some(venue_order_id),
                    None,
                    None,
                )))
            }
            _ => None,
        };

        if let Some(event) = pending {
            engine.cache.borrow_mut().update_order(&event).unwrap();
        }
        let report = OrderStatusReport::new(
            account_id,
            instrument.id(),
            Some(order_id),
            venue_order_id,
            Some(order.order_side()),
            order.order_type(),
            order.time_in_force(),
            OrderStatus::Canceled,
            order.quantity(),
            Quantity::from(qty),
            order.ts_accepted().unwrap_or(at),
            at,
            at,
            None,
        )
        .with_price(Price::from("1.00000"));

        if qty > 0 {
            assert!(
                engine
                    .recover_retained_order_terminal(client_id, std::slice::from_ref(&report))
                    .is_err()
            );
            assert_eq!(
                engine.cache.borrow().order(&order_id).unwrap().status(),
                initial
            );
            let fee = Money::zero(instrument.quote_currency());
            let fact = ExecutionFillFact {
                account_id,
                instrument_id: instrument.id(),
                venue_order_id,
                trade_id: TradeId::from("T-RECOVERY-CANCEL"),
                order_side: OrderSide::Buy,
                last_qty: Quantity::from(qty),
                last_px: Price::from("1.00000"),
                commission: FillCommission::Final(fee),
                liquidity_side: LiquiditySide::Taker,
                client_order_id: Some(order_id),
                venue_position_id: None,
                ts_event: at,
                ts_init: at,
            };
            engine
                .recover_retained_order_acceptance(
                    client_id,
                    std::slice::from_ref(&report),
                    std::slice::from_ref(&fact),
                )
                .unwrap();
            engine
                .recover_retained_execution_source(client_id, vec![fact])
                .unwrap();
        }

        engine
            .recover_retained_order_terminal(client_id, std::slice::from_ref(&report))
            .unwrap();
        let count = {
            let cache = engine.cache.borrow();
            let order = cache.order(&order_id).unwrap();
            assert_eq!(order.status(), OrderStatus::Canceled);
            assert_eq!(order.filled_qty(), Quantity::from(qty));
            order.events().len()
        };
        engine
            .recover_retained_order_terminal(client_id, &[report])
            .unwrap();
        assert_eq!(
            engine
                .cache
                .borrow()
                .order(&order_id)
                .unwrap()
                .events()
                .len(),
            count
        );
    }

    #[rstest]
    fn retained_terminal_rejection_does_not_invent_acceptance() {
        let (mut engine, instrument, _) = nack_engine();
        let client_id = ClientId::from("SIM");
        let account_id = AccountId::from("SIM-001");
        let order_id = ClientOrderId::from("O-RECOVERY-REJECT");
        engine
            .register_client(Box::new(stubs::StubExecutionClient::new(
                client_id,
                account_id,
                instrument.id().venue,
                OmsType::Netting,
                None,
            )))
            .unwrap();
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id())
            .client_order_id(order_id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(100))
            .price(Price::from("1.00000"))
            .build();
        engine
            .cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client_id), false)
            .unwrap();
        engine
            .cache
            .borrow_mut()
            .update_order(&TestOrderEventStubs::submitted(&order, account_id))
            .unwrap();
        let at = engine.cache.borrow().order(&order_id).unwrap().ts_last();
        let report = OrderStatusReport::new(
            account_id,
            instrument.id(),
            Some(order_id),
            VenueOrderId::from("V-RECOVERY-REJECT"),
            Some(order.order_side()),
            order.order_type(),
            order.time_in_force(),
            OrderStatus::Rejected,
            order.quantity(),
            Quantity::zero(order.quantity().precision),
            at,
            at,
            at,
            None,
        )
        .with_price(Price::from("1.00000"));

        engine
            .recover_retained_order_acceptance(client_id, std::slice::from_ref(&report), &[])
            .unwrap();
        assert_eq!(
            engine.cache.borrow().order(&order_id).unwrap().status(),
            OrderStatus::Submitted
        );
        engine
            .recover_retained_order_terminal(client_id, std::slice::from_ref(&report))
            .unwrap();
        let count = {
            let cache = engine.cache.borrow();
            let order = cache.order(&order_id).unwrap();
            assert_eq!(order.status(), OrderStatus::Rejected);
            assert!(order.venue_order_id().is_none());
            assert!(order.filled_qty().is_zero());
            order.events().len()
        };
        engine
            .recover_retained_order_terminal(client_id, &[report])
            .unwrap();
        assert_eq!(
            engine
                .cache
                .borrow()
                .order(&order_id)
                .unwrap()
                .events()
                .len(),
            count
        );
    }

    #[rstest]
    #[case::complete(100, false)]
    #[case::partial(40, false)]
    #[case::wrong_fee(100, true)]
    fn retained_missing_order_fill_preserves_position(
        #[case] quantity: u64,
        #[case] wrong_fee: bool,
        #[values(false, true)] reconciled: bool,
    ) {
        use nautilus_model::reports::{ExecutionFillFact, FillCommission};

        let (mut engine, instrument, _) = nack_engine();
        let client_id = ClientId::from("SIM");
        let account_id = AccountId::from("SIM-001");
        let order_id = ClientOrderId::from("O-NACK");
        let position_id = PositionId::from("P-RECOVERY");
        engine
            .register_client(Box::new(stubs::StubExecutionClient::new(
                client_id,
                account_id,
                instrument.id().venue,
                OmsType::Netting,
                None,
            )))
            .unwrap();
        let mut fill = nack_order_fill(&instrument, "T-RECOVERY", Quantity::from(quantity));
        let fee = Money::from("0.12 USD");
        fill.position_id = Some(position_id);
        if reconciled {
            fill.reconciliation = true;
            fill.causation_id = Some(UUID4::new());
        }
        fill.commission = Some(fee);
        {
            let mut cache = engine.cache.borrow_mut();
            cache.claim_order_clients(&[(order_id, client_id)]).unwrap();
            let order = cache.order(&order_id).unwrap().cloned();
            fill.trader_id = order.trader_id();
            fill.strategy_id = order.strategy_id();
            fill.ts_event = order.ts_last();
            let position = Position::new(&instrument, fill.clone());
            cache.add_position(&position, OmsType::Netting).unwrap();
        }
        let fact = ExecutionFillFact {
            account_id,
            instrument_id: instrument.id(),
            venue_order_id: fill.venue_order_id,
            trade_id: fill.trade_id,
            order_side: fill.order_side,
            last_qty: fill.last_qty,
            last_px: fill.last_px,
            commission: FillCommission::Final(if wrong_fee {
                Money::from("0.13 USD")
            } else {
                fee
            }),
            liquidity_side: fill.liquidity_side,
            client_order_id: Some(order_id),
            venue_position_id: None,
            ts_event: fill.ts_event,
            ts_init: fill.ts_init,
        };

        for _ in 0..2 {
            let result = engine.recover_retained_execution_source(client_id, vec![fact.clone()]);
            let cache = engine.cache.borrow();
            let order = cache.order(&order_id).unwrap();
            let position = cache.position(&position_id).unwrap();
            assert_eq!(position.events.as_slice(), std::slice::from_ref(&fill));
            assert_eq!(position.quantity, fill.last_qty);

            if wrong_fee {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("conflicting position evidence")
                );
                assert_eq!(order.status(), OrderStatus::Accepted);
                assert!(engine.retained_execution_fact_sources().is_empty());
            } else {
                result.unwrap();
                assert_eq!(order.filled_qty(), fill.last_qty);
                assert_eq!(order.last_event(), &OrderEventAny::Filled(fill.clone()));
                assert_eq!(
                    engine.execution_fact_application_state(client_id, &fact),
                    ExecutionFactApplicationState::Settled
                );
            }
        }
    }

    #[rstest]
    #[case::netting(OmsType::Netting, false, false)]
    #[case::hedging(OmsType::Hedging, false, false)]
    #[case::shifted_fee(OmsType::Netting, true, false)]
    #[case::broken_link(OmsType::Hedging, false, true)]
    fn retained_missing_flip_recovers_only_a_proven_split(
        #[case] oms: OmsType,
        #[case] shift_fee: bool,
        #[case] break_link: bool,
        #[values(false, true)] reconciled: bool,
    ) {
        use nautilus_model::reports::{ExecutionFillFact, FillCommission};

        let (mut engine, instrument, _) = nack_engine();
        let client = ClientId::from("SIM");
        let account = AccountId::from("SIM-001");
        let id = ClientOrderId::from("O-NACK");
        let source = PositionId::from("P-SOURCE");
        let destination = if oms == OmsType::Netting {
            source
        } else {
            PositionId::from("P-DEST")
        };
        engine
            .register_client(Box::new(stubs::StubExecutionClient::new(
                client,
                account,
                instrument.id().venue,
                oms,
                None,
            )))
            .unwrap();
        let mut fill = nack_order_fill(&instrument, "T-FLIP", Quantity::from(100));
        let fee = Money::from("0.17 USD");
        fill.position_id = Some(source);
        if reconciled {
            fill.reconciliation = true;
            fill.causation_id = Some(UUID4::new());
        }
        fill.commission = Some(fee);
        {
            let mut cache = engine.cache.borrow_mut();
            cache.claim_order_clients(&[(id, client)]).unwrap();
            let order = cache.order(&id).unwrap().cloned();
            fill.trader_id = order.trader_id();
            fill.strategy_id = order.strategy_id();
            fill.ts_event = order.ts_last();
            let mut short = fill.clone();
            short.trade_id = TradeId::from("T-SHORT");
            short.event_id = UUID4::new();
            short.client_order_id = ClientOrderId::from("O-SHORT");
            short.venue_order_id = VenueOrderId::from("V-SHORT");
            short.order_side = OrderSide::Sell;
            short.last_qty = Quantity::from(37);
            let mut prior = Position::new(&instrument, short);
            let (mut closing, mut opening) = fill
                .split_for_position_flip(prior.quantity, Some(destination), UUID4::new())
                .unwrap();

            if shift_fee {
                std::mem::swap(&mut closing.commission, &mut opening.commission);
            }

            if break_link {
                opening.causation_id = Some(UUID4::new());
            }
            prior.try_apply(&closing).unwrap();
            let mut next = Position::new(&instrument, opening);
            if oms == OmsType::Netting {
                next.transfer_replay_state_from(&mut prior);
            } else {
                cache.add_position(&prior, oms).unwrap();
            }
            cache.add_position(&next, oms).unwrap();
        }
        let fact = ExecutionFillFact {
            account_id: account,
            instrument_id: instrument.id(),
            venue_order_id: fill.venue_order_id,
            trade_id: fill.trade_id,
            order_side: fill.order_side,
            last_qty: fill.last_qty,
            last_px: fill.last_px,
            commission: FillCommission::Final(fee),
            liquidity_side: fill.liquidity_side,
            client_order_id: Some(id),
            venue_position_id: None,
            ts_event: fill.ts_event,
            ts_init: fill.ts_init,
        };

        for _ in 0..2 {
            let result = engine.recover_retained_execution_source(client, vec![fact.clone()]);
            let cache = engine.cache.borrow();
            let order = cache.order(&id).unwrap();
            let next = cache.position(&destination).unwrap();
            assert_eq!(next.quantity, Quantity::from(63));
            assert_eq!(cache.position_id(&id), Some(&destination));

            if shift_fee || break_link {
                let reason = if shift_fee {
                    "conflicting flip allocation"
                } else {
                    "conflicting flip provenance"
                };
                assert!(result.unwrap_err().to_string().contains(reason));
                assert_eq!(order.status(), OrderStatus::Accepted);
                assert!(engine.retained_execution_fact_sources().is_empty());
            } else {
                result.unwrap();
                assert_eq!(order.last_event(), &OrderEventAny::Filled(fill.clone()));
                assert_eq!(order.status(), OrderStatus::Filled);
                assert_eq!(
                    engine.execution_fact_application_state(client, &fact),
                    ExecutionFactApplicationState::Settled
                );

                if oms == OmsType::Hedging {
                    assert_eq!(
                        cache.hedging_flip_position_ids(id).unwrap(),
                        Some([source, destination])
                    );
                }
            }
        }
    }

    #[rstest]
    fn retained_journal_preflight_rejects_overfill_before_admission() {
        use nautilus_model::reports::{ExecutionFillFact, FillCommission};

        let (mut engine, instrument, _) = nack_engine();
        let client_id = ClientId::from("SIM");
        let account_id = AccountId::from("SIM-001");
        let order_id = ClientOrderId::from("O-NACK");
        engine
            .register_client(Box::new(stubs::StubExecutionClient::new(
                client_id,
                account_id,
                instrument.id().venue,
                OmsType::Netting,
                None,
            )))
            .unwrap();
        engine
            .cache
            .borrow_mut()
            .claim_order_clients(&[(order_id, client_id)])
            .unwrap();

        let fact = |trade_id: &str| ExecutionFillFact {
            account_id,
            instrument_id: instrument.id(),
            venue_order_id: VenueOrderId::from("V-NACK"),
            trade_id: TradeId::from(trade_id),
            order_side: OrderSide::Buy,
            last_qty: Quantity::from(60),
            last_px: Price::from("1.00000"),
            commission: FillCommission::Unknown,
            liquidity_side: LiquiditySide::Taker,
            client_order_id: Some(order_id),
            venue_position_id: None,
            ts_event: UnixNanos::default(),
            ts_init: UnixNanos::default(),
        };
        let error = engine
            .recover_retained_execution_source(
                client_id,
                vec![fact("T-RECOVERY-A"), fact("T-RECOVERY-B")],
            )
            .unwrap_err();
        assert!(error.to_string().contains("exceed native leaves quantity"));
        assert!(engine.retained_execution_fact_sources().is_empty());
        assert_eq!(
            engine.cache.borrow().order(&order_id).unwrap().filled_qty(),
            Quantity::zero(0)
        );
    }

    fn nack_engine() -> (
        ExecutionEngine,
        InstrumentAny,
        Rc<RefCell<Vec<OrderEventAny>>>,
    ) {
        let instrument = InstrumentAny::CurrencyPair(audusd_sim());
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(instrument.clone())
            .unwrap();
        cache
            .borrow_mut()
            .add_account(CashAccount::default().into())
            .unwrap();

        let engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            None,
        );
        set_message_bus(Rc::new(RefCell::new(MessageBus::default())));

        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id())
            .client_order_id(ClientOrderId::from("O-NACK"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(100))
            .price(Price::from("1.00000"))
            .build();
        cache
            .borrow_mut()
            .add_order(order.clone(), None, None, false)
            .unwrap();
        let account_id = AccountId::from("SIM-001");
        let submitted = TestOrderEventStubs::submitted(&order, account_id);
        cache.borrow_mut().update_order(&submitted).unwrap();
        let accepted =
            TestOrderEventStubs::accepted(&order, account_id, VenueOrderId::from("V-NACK"));
        cache.borrow_mut().update_order(&accepted).unwrap();

        let nacks: Rc<RefCell<Vec<OrderEventAny>>> = Rc::new(RefCell::new(Vec::new()));
        let capture = Rc::clone(&nacks);
        msgbus::subscribe_order_events(
            "events.order_fill_declined.*".into(),
            TypedHandler::from(move |event: &OrderEventAny| {
                capture.borrow_mut().push(event.clone());
            }),
            None,
        );

        (engine, instrument, nacks)
    }

    fn nack_order_fill(
        instrument: &InstrumentAny,
        trade_id: &str,
        last_qty: Quantity,
    ) -> OrderFilled {
        OrderFilledSpec::builder()
            .instrument_id(instrument.id())
            .client_order_id(ClientOrderId::from("O-NACK"))
            .venue_order_id(VenueOrderId::from("V-NACK"))
            .account_id(AccountId::from("SIM-001"))
            .trade_id(TradeId::from(trade_id))
            .order_side(OrderSide::Buy)
            .order_type(OrderType::Limit)
            .last_qty(last_qty)
            .last_px(Price::from("1.00000"))
            .currency(instrument.quote_currency())
            .liquidity_side(LiquiditySide::Taker)
            .build()
    }

    fn nack_order_fill_void(fill: &OrderFilled, voided_qty: Quantity) -> OrderFillVoided {
        OrderFillVoidedSpec::builder()
            .trader_id(fill.trader_id)
            .strategy_id(fill.strategy_id)
            .instrument_id(fill.instrument_id)
            .client_order_id(fill.client_order_id)
            .venue_order_id(fill.venue_order_id)
            .account_id(fill.account_id)
            .trade_id(fill.trade_id)
            .voided_qty(voided_qty)
            .order_side(fill.order_side)
            .order_type(fill.order_type)
            .last_px(fill.last_px)
            .currency(fill.currency)
            .liquidity_side(fill.liquidity_side)
            .build()
    }
}

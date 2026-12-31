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

//! Risk management engine implementation.

pub mod config;

use std::{cell::RefCell, collections::BTreeMap, fmt::Debug, rc::Rc};

use ahash::{AHashMap, AHashSet};
use anyhow::Context;
use config::RiskEngineConfig;
use indexmap::IndexMap;
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    clock::Clock,
    logging::{CMD, EVT, RECV},
    messages::{
        execution::{
            BatchModifyOrders, ModifyOrder, PARAMS_CLOSE_POSITION, SubmitOrder, SubmitOrderList,
            TradingCommand,
            bond::{
                BondCommandClock, BondCommandLane, BondDaySchedule, BondStrategyEvidence,
                SandboxBondRoute, publish_bond_observations,
            },
        },
        system::trading::TradingStateChanged,
    },
    msgbus,
    msgbus::{MessagingSwitchboard, TypedHandler, TypedIntoHandler, get_message_bus},
    runner::{
        TradingCommandMessage, capture_trading_cmd, trading_cmd_is_dispatching,
        try_get_trading_cmd_sender, with_deferred_trading_commands,
    },
    throttler::{RateLimit, Throttler},
};
use nautilus_core::{UUID4, UnixNanos, WeakCell};
use nautilus_execution::{
    engine::ExecutionEngine,
    models::fee::MakerTakerFeeModel,
    trailing::{trailing_stop_calculate_with_bid_ask, trailing_stop_calculate_with_last},
};
use nautilus_model::{
    accounts::{Account, AccountAny, margin_model::FUTURES_MARGIN_VALID_THROUGH_NS},
    enums::{
        ContingencyType, InstrumentClass, OmsType, OrderSide, OrderStatus, OrderType, PositionSide,
        PriceType, TimeInForce, TradingState, TrailingOffsetType, TriggerType,
    },
    events::{
        OrderDenied, OrderDeniedReason, OrderEventAny, OrderInitialized, OrderModifyDenied,
        OrderPriceField, OrderUpdated, PositionEvent,
    },
    financial::{
        CashAuthority, ExactMoney, FinancialProjection, FinancialReceipt, FuturesCollateral,
        FuturesOrderIntent, FuturesOrderReservations, PublishedBondQuote, TermsBook,
    },
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, Venue},
    instruments::{Bond, Instrument, InstrumentAny, bond::BondOrderEconomics},
    orders::{LIMIT_ORDER_TYPES, Order, OrderAny, STOP_ORDER_TYPES},
    types::{Currency, Money, Price, Quantity, quantity::QuantityRaw},
};
use nautilus_portfolio::{Portfolio, manager::AccountsManager};
use rust_decimal::Decimal;
use ustr::Ustr;

type SubmitCommandFn = Box<dyn Fn(TradingCommand)>;
type ModifyOrderFn = Box<dyn Fn(ModifyOrder)>;
/// Explicit simulation-owned dated bond admission route.
pub type BondSubmitRoute = Rc<dyn Fn(&mut RiskEngine, &SubmitOrder) -> anyhow::Result<()>>;

/// One atomic admission of independent GTD orders on a simulated bond wallet.
pub type BondListSubmitRoute = Rc<dyn Fn(&mut RiskEngine, &SubmitOrderList) -> anyhow::Result<()>>;

/// Price independent list members in submission order from one dated observation.
pub type BondListEconomics =
    Rc<dyn Fn(&SubmitOrderList) -> anyhow::Result<Vec<BondOrderEconomics>>>;

/// Reprice the complete replacement from current broker terms.
pub type BondModifyEconomics =
    Rc<dyn Fn(&ModifyOrder, &OrderAny) -> anyhow::Result<BondOrderEconomics>>;

#[derive(Clone)]
struct ReportedBondRoute {
    account: AccountId,
    submit: Option<BondSubmitRoute>,
    list: Option<BondListEconomics>,
    modify: Option<BondModifyEconomics>,
}

/// Synchronous admission of independent orders against one mixed account.
pub type MixedSubmissionsRoute = Rc<dyn Fn(&mut RiskEngine, &[SubmitOrder]) -> anyhow::Result<()>>;

/// Synchronous modification route for a registered mixed backtest.
pub type MixedModifyRoute = Rc<dyn Fn(&mut RiskEngine, &ModifyOrder) -> anyhow::Result<()>>;

/// One synchronous admission for all changes to a mixed instrument.
pub type MixedModificationsRoute =
    Rc<dyn Fn(&mut RiskEngine, &[ModifyOrder]) -> anyhow::Result<()>>;

const PERSISTENCE_UNAVAILABLE: &str = "Cache persistence failed or unavailable";

/// Effective controls for a dedicated backtest using synchronous dated reservations.
/// Admission times are reconstructed from the acknowledged order journal.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatedRiskCheckpoint {
    trading_state: TradingState,
    max_order_submit: RateLimit,
    max_notional_per_order: BTreeMap<InstrumentId, Decimal>,
    admitted: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    modifications: Option<(RateLimit, usize)>,
}

type TradingStateObserverFn = Box<dyn Fn(TradingState)>;

/// Central risk management engine that validates and controls trading operations.
///
/// The `RiskEngine` provides pre-trade risk checks including order validation,
/// balance verification, position sizing limits, and trading state management. It acts as
/// a gateway between strategy orders and execution, ensuring all trades comply with
/// defined risk parameters and regulatory constraints.
#[allow(dead_code)]
pub struct RiskEngine {
    clock: Rc<RefCell<dyn Clock>>,
    cache: Rc<RefCell<Cache>>,
    portfolio: Portfolio,
    trading_state: TradingState,
    trading_state_observer: Option<(u64, TradingStateObserverFn)>,
    next_trading_state_observer_id: u64,
    config: RiskEngineConfig,
    max_notional_per_order: AHashMap<InstrumentId, Decimal>,
    throttler_submit: Throttler<TradingCommand, SubmitCommandFn>,
    throttler_modify: Throttler<ModifyOrder, ModifyOrderFn>,
    reservations: Vec<Reservation>,
    cash_fees: AHashMap<Venue, MakerTakerFeeModel>,
    bond_submit_routes: AHashMap<InstrumentId, BondSubmitRoute>,
    sandbox_bond_max_age_ns: AHashMap<InstrumentId, u64>,
    bond_list_routes: AHashMap<InstrumentId, BondListSubmitRoute>,
    reported_bond_routes: AHashMap<InstrumentId, AHashMap<ClientId, ReportedBondRoute>>,
    futures_submit_routes: AHashMap<InstrumentId, BondSubmitRoute>,
    mixed_submit_routes: AHashMap<InstrumentId, MixedSubmissionsRoute>,
    dated_modify_routes: AHashMap<InstrumentId, MixedModificationsRoute>,
    command_count: u64,
    event_count: u64,
}

impl Debug for RiskEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(RiskEngine))
            .field("trading_state", &self.trading_state)
            .field("config", &self.config)
            .field("max_notional_per_order", &self.max_notional_per_order)
            .field("throttler_submit", &self.throttler_submit)
            .field("throttler_modify", &self.throttler_modify)
            .field("command_count", &self.command_count)
            .field("event_count", &self.event_count)
            .finish_non_exhaustive()
    }
}

impl RiskEngine {
    /// Sets the venue fee policy used to fund cash equity orders in simulation.
    pub fn set_cash_fee_model(&mut self, venue: Venue, model: MakerTakerFeeModel) {
        let schedule = model.schedule();
        if std::iter::once(&schedule.default)
            .chain(schedule.overrides.values())
            .any(|rates| rates.maker > Decimal::ZERO || rates.taker > Decimal::ZERO)
        {
            self.cash_fees.insert(venue, model);
        } else {
            self.cash_fees.remove(&venue);
        }
    }

    /// Creates a new [`RiskEngine`] instance.
    pub fn new(
        config: RiskEngineConfig,
        portfolio: Portfolio,
        clock: Rc<RefCell<dyn Clock>>,
        cache: Rc<RefCell<Cache>>,
    ) -> Self {
        let throttler_submit =
            Self::create_submit_throttler(&config, Rc::clone(&clock), Rc::clone(&cache));
        let throttler_modify =
            Self::create_modify_throttler(&config, Rc::clone(&clock), Rc::clone(&cache));
        let max_notional_per_order = config.max_notional_per_order.clone();
        let trading_state = config.initial_trading_state;

        Self {
            clock,
            cache,
            portfolio,
            trading_state,
            trading_state_observer: None,
            next_trading_state_observer_id: 1,
            config,
            max_notional_per_order,
            throttler_submit,
            throttler_modify,
            reservations: Vec::new(),
            cash_fees: AHashMap::new(),
            bond_submit_routes: AHashMap::new(),
            sandbox_bond_max_age_ns: AHashMap::new(),
            bond_list_routes: AHashMap::new(),
            reported_bond_routes: AHashMap::new(),
            futures_submit_routes: AHashMap::new(),
            mixed_submit_routes: AHashMap::new(),
            dated_modify_routes: AHashMap::new(),
            command_count: 0,
            event_count: 0,
        }
    }

    /// Registers all message bus handlers for the risk engine.
    pub fn register_msgbus_handlers(engine: &Rc<RefCell<Self>>) {
        let weak = WeakCell::from(Rc::downgrade(engine));

        let weak_execute = weak.clone();
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::risk_engine_execute(),
            TypedIntoHandler::from(move |cmd: TradingCommand| {
                if let Some(rc) = weak_execute.upgrade() {
                    rc.borrow_mut().execute(cmd);
                }
            }),
        );

        // Queued endpoint for deferred command execution (re-entrancy safe).
        // When a strategy calls `submit_order()` from within an event handler
        // (e.g., `on_order_filled`), the command is routed through this endpoint.
        // In live mode the `TradingCommandSender` queues the command for the next
        // event-loop iteration, preventing a synchronous `deny_order()` from
        // dispatching an `OrderDenied` back into a strategy that still holds a
        // mutable borrow - which would otherwise panic on `RefCell` re-entrancy.
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::risk_engine_queue_execute(),
            TypedIntoHandler::from(move |cmd: TradingCommand| {
                let endpoint = MessagingSwitchboard::risk_engine_execute();
                if let Some(sender) = try_get_trading_cmd_sender() {
                    sender.execute(TradingCommandMessage::new(endpoint, cmd));
                } else if trading_cmd_is_dispatching() {
                    capture_trading_cmd(TradingCommandMessage::new(endpoint, cmd));
                } else {
                    with_deferred_trading_commands(|| msgbus::send_trading_command(endpoint, cmd));
                }
            }),
        );

        let weak_process = weak.clone();
        msgbus::register_order_event_endpoint(
            MessagingSwitchboard::risk_engine_process(),
            TypedIntoHandler::from(move |event: OrderEventAny| {
                if let Some(rc) = weak_process.upgrade() {
                    rc.borrow_mut().process(event);
                }
            }),
        );

        let weak_order_events = weak.clone();
        msgbus::subscribe_order_events(
            "events.order.*".into(),
            TypedHandler::from(move |event: &OrderEventAny| {
                // Risk can publish while `execute` holds the mutable borrow.
                // Skipping these events affects only the event count and debug log.
                if let Some(rc) = weak_order_events.upgrade()
                    && let Ok(mut engine) = rc.try_borrow_mut()
                {
                    engine.process(event.clone());
                }
            }),
            Some(10),
        );

        let weak_position_events = weak;
        msgbus::subscribe_position_events(
            "events.position.*".into(),
            TypedHandler::from(move |event: &PositionEvent| {
                if let Some(rc) = weak_position_events.upgrade() {
                    rc.borrow_mut().process_position_event(event);
                }
            }),
            Some(10),
        );
    }

    fn create_submit_throttler(
        config: &RiskEngineConfig,
        clock: Rc<RefCell<dyn Clock>>,
        cache: Rc<RefCell<Cache>>,
    ) -> Throttler<TradingCommand, SubmitCommandFn> {
        let success_handler = {
            Box::new(move |command: TradingCommand| {
                let endpoint = MessagingSwitchboard::exec_engine_queue_execute();
                msgbus::send_trading_command(endpoint, command);
            }) as Box<dyn Fn(TradingCommand)>
        };

        let failure_handler = {
            let cache = cache;
            let clock = Rc::clone(&clock);
            Box::new(move |command: TradingCommand| {
                let reason = OrderDeniedReason::RateLimitExceeded.to_string();

                match command {
                    TradingCommand::SubmitOrder(submit_order) => {
                        log::warn!(
                            "SubmitOrder for {} DENIED: {reason}",
                            submit_order.client_order_id,
                        );

                        Self::handle_submit_order_cache(&cache, &submit_order);

                        let denied = Self::create_order_denied(&submit_order, &reason, &clock);

                        let endpoint = MessagingSwitchboard::exec_engine_process();
                        msgbus::send_order_event(endpoint, denied);
                    }
                    TradingCommand::SubmitOrderList(submit_order_list) => {
                        log::warn!(
                            "SubmitOrderList for {} DENIED: {reason}",
                            submit_order_list.order_list.id,
                        );

                        let orders: Vec<OrderAny> = cache.borrow().orders_for_ids(
                            &submit_order_list.order_list.client_order_ids,
                            &submit_order_list,
                        );

                        let timestamp = clock.borrow().timestamp_ns();

                        for order in &orders {
                            if order.status() == OrderStatus::Initialized {
                                let event = OrderDenied::new(
                                    order.trader_id(),
                                    order.strategy_id(),
                                    order.instrument_id(),
                                    order.client_order_id(),
                                    reason.as_str().into(),
                                    UUID4::new(),
                                    timestamp,
                                    timestamp,
                                    Some(submit_order_list.command_id),
                                );

                                let denied = OrderEventAny::Denied(event);
                                let endpoint = MessagingSwitchboard::exec_engine_process();
                                msgbus::send_order_event(endpoint, denied);
                            }
                        }
                    }
                    _ => {
                        log::error!("Unexpected command type in submit throttler: {command}");
                    }
                }
            }) as Box<dyn Fn(TradingCommand)>
        };

        Throttler::new(
            config.max_order_submit,
            clock,
            "ORDER_SUBMIT_THROTTLER",
            success_handler,
            Some(failure_handler),
            Ustr::from(UUID4::new().as_str()),
        )
    }

    fn create_modify_throttler(
        config: &RiskEngineConfig,
        clock: Rc<RefCell<dyn Clock>>,
        cache: Rc<RefCell<Cache>>,
    ) -> Throttler<ModifyOrder, ModifyOrderFn> {
        let success_handler = {
            Box::new(move |order: ModifyOrder| {
                let endpoint = MessagingSwitchboard::exec_engine_queue_execute();
                msgbus::send_trading_command(endpoint, TradingCommand::ModifyOrder(order));
            }) as Box<dyn Fn(ModifyOrder)>
        };

        let failure_handler = {
            let cache = cache;
            let clock = Rc::clone(&clock);
            Box::new(move |command: ModifyOrder| {
                let reason = "Exceeded MAX_ORDER_MODIFY_RATE";
                log::warn!(
                    "ModifyOrder for {} DENIED: {reason}",
                    command.client_order_id
                );
                let order = Self::get_existing_order(&cache, &command);
                let denied = Self::create_modify_denied(order.as_ref(), &command, reason, &clock);
                let endpoint = MessagingSwitchboard::exec_engine_process();
                msgbus::send_order_event(endpoint, denied);
            }) as Box<dyn Fn(ModifyOrder)>
        };

        Throttler::new(
            config.max_order_modify,
            clock,
            "ORDER_MODIFY_THROTTLER",
            success_handler,
            Some(failure_handler),
            Ustr::from(UUID4::new().as_str()),
        )
    }

    fn handle_submit_order_cache(cache: &Rc<RefCell<Cache>>, submit_order: &SubmitOrder) {
        let cache = cache.borrow();
        if !cache.order_exists(&submit_order.client_order_id) {
            log::error!(
                "Order not found in cache for client_order_id: {}",
                submit_order.client_order_id
            );
        }
    }

    fn get_existing_order(cache: &Rc<RefCell<Cache>>, order: &ModifyOrder) -> Option<OrderAny> {
        let cache = cache.borrow();
        if let Some(order) = cache.order(&order.client_order_id) {
            Some(order.clone())
        } else {
            log::error!(
                "Order with command.client_order_id: {} not found",
                order.client_order_id
            );
            None
        }
    }

    fn create_order_denied(
        submit_order: &SubmitOrder,
        reason: &str,
        clock: &Rc<RefCell<dyn Clock>>,
    ) -> OrderEventAny {
        let timestamp = clock.borrow().timestamp_ns();

        let event = OrderDenied::new(
            submit_order.trader_id,
            submit_order.strategy_id,
            submit_order.instrument_id,
            submit_order.client_order_id,
            reason.into(),
            UUID4::new(),
            timestamp,
            timestamp,
            Some(submit_order.command_id),
        );

        OrderEventAny::Denied(event)
    }

    fn create_modify_denied(
        order: Option<&OrderAny>,
        command: &ModifyOrder,
        reason: &str,
        clock: &Rc<RefCell<dyn Clock>>,
    ) -> OrderEventAny {
        let timestamp = clock.borrow().timestamp_ns();

        let event = OrderModifyDenied::new(
            order.map_or(command.trader_id, Order::trader_id),
            order.map_or(command.strategy_id, Order::strategy_id),
            order.map_or(command.instrument_id, Order::instrument_id),
            order.map_or(command.client_order_id, Order::client_order_id),
            reason.into(),
            UUID4::new(),
            timestamp,
            timestamp,
            order.and_then(Order::venue_order_id),
            order.and_then(Order::account_id),
            Some(command.command_id),
        );

        OrderEventAny::ModifyDenied(event)
    }

    /// Executes a trading command through the risk management pipeline.
    // Required by message bus dispatch
    pub fn execute(&mut self, command: TradingCommand) {
        self.command_count += 1;

        // This will extend to other commands such as `RiskCommand`
        self.handle_command(command);
    }

    /// Counts an order event and logs it when debug logging is enabled.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "message bus dispatch passes owned order events"
    )]
    pub fn process(&mut self, event: OrderEventAny) {
        self.event_count += 1;

        // This will extend to other events such as `RiskEvent`
        self.handle_event(&event);
    }

    fn process_position_event(&mut self, event: &PositionEvent) {
        self.event_count += 1;

        self.handle_position_event(event);
    }

    /// Registers a direct observer notified whenever the trading state changes.
    ///
    /// Returns an opaque token required to clear the registration via
    /// [`Self::clear_trading_state_observer`].
    ///
    /// # Errors
    ///
    /// Returns an error if a trading state observer is already registered.
    pub fn set_trading_state_observer(
        &mut self,
        observer: TradingStateObserverFn,
    ) -> Result<u64, &'static str> {
        if self.trading_state_observer.is_some() {
            return Err("A trading state observer is already registered");
        }

        let token = self.next_trading_state_observer_id;
        self.next_trading_state_observer_id = self.next_trading_state_observer_id.wrapping_add(1);
        self.trading_state_observer = Some((token, observer));
        Ok(token)
    }

    /// Clears the registered trading state observer when `token` matches the active registration.
    pub fn clear_trading_state_observer(&mut self, token: u64) -> bool {
        if self
            .trading_state_observer
            .as_ref()
            .is_some_and(|(active, _)| *active == token)
        {
            self.trading_state_observer = None;
            return true;
        }

        false
    }

    /// Sets the trading state for risk control enforcement.
    ///
    /// [`TradingState::Halted`] denies all new submit and modify commands. Subscribers on the
    /// `events.risk` topic run synchronously while the risk engine is mutably borrowed, so
    /// Rust handlers must not borrow `RiskEngine` directly from that callback.
    pub fn set_trading_state(&mut self, state: TradingState) {
        if state == self.trading_state {
            log::warn!("No change to trading state: already set to {state:?}");
            return;
        }

        self.trading_state = state;

        if let Some((_, observer)) = &self.trading_state_observer {
            observer(state);
        }

        let ts_now = self.clock.borrow().timestamp_ns();
        let trader_id = get_message_bus().borrow().trader_id;

        let config = self.config_as_map();
        let event =
            TradingStateChanged::new(trader_id, state, config, UUID4::new(), ts_now, ts_now);

        msgbus::publish_any(MessagingSwitchboard::risk_events_topic(), &event);

        if self.config.bypass && state != TradingState::Active {
            log::warn!(
                "Trading state set to {state:?} while risk engine bypass is enabled; \
                 submissions and modifications remain bypassed"
            );
        } else {
            log::info!("Trading state set to {state:?}");
        }
    }

    /// Sets the maximum notional value per order for the specified instrument.
    pub fn set_max_notional_per_order(&mut self, instrument_id: InstrumentId, new_value: Decimal) {
        self.max_notional_per_order.insert(instrument_id, new_value);

        let new_value_str = new_value.to_string();
        log::info!("Set MAX_NOTIONAL_PER_ORDER: {instrument_id} {new_value_str}");
    }

    /// Starts the risk engine.
    pub fn start(&mut self) {
        log::info!("Started");
    }

    /// Stops the risk engine.
    pub fn stop(&mut self) {
        log::info!("Stopped");
    }

    /// Resets the risk engine to its initial state.
    pub fn reset(&mut self) {
        self.throttler_submit.reset();
        self.throttler_modify.reset();
        self.max_notional_per_order = self.config.max_notional_per_order.clone();
        self.reservations.clear();
        self.command_count = 0;
        self.event_count = 0;

        if self.trading_state != self.config.initial_trading_state {
            self.set_trading_state(self.config.initial_trading_state);
        }

        log::info!("Reset");
    }

    /// Disposes of the risk engine, releasing resources.
    pub fn dispose(&mut self) {
        self.trading_state_observer = None;
        log::info!("Disposed");
    }

    /// Returns a reference to the clock.
    #[must_use]
    pub fn clock(&self) -> &Rc<RefCell<dyn Clock>> {
        &self.clock
    }

    /// Returns a reference to the cache.
    #[must_use]
    pub fn cache(&self) -> &Rc<RefCell<Cache>> {
        &self.cache
    }

    /// Returns a mutable reference to the portfolio.
    pub fn portfolio_mut(&mut self) -> &mut Portfolio {
        &mut self.portfolio
    }

    /// Returns a reference to the configuration.
    #[must_use]
    pub const fn config(&self) -> &RiskEngineConfig {
        &self.config
    }

    /// Returns the total count of trading commands received by the engine.
    #[must_use]
    pub const fn command_count(&self) -> u64 {
        self.command_count
    }

    /// Returns the number of order and position events processed since the last reset.
    #[must_use]
    pub const fn event_count(&self) -> u64 {
        self.event_count
    }

    /// Returns the current trading state.
    #[must_use]
    pub const fn trading_state(&self) -> TradingState {
        self.trading_state
    }

    /// Returns a reference to the max notional per order settings.
    #[must_use]
    pub const fn max_notional_per_order(&self) -> &AHashMap<InstrumentId, Decimal> {
        &self.max_notional_per_order
    }

    fn config_as_map(&self) -> IndexMap<String, String> {
        let mut map = IndexMap::new();
        if self.config.require_healthy_persistence {
            map.insert(
                "require_healthy_persistence".to_string(),
                "true".to_string(),
            );
        }
        map.insert("bypass".to_string(), self.config.bypass.to_string());
        map.insert(
            "max_order_submit_rate".to_string(),
            self.config.max_order_submit.to_string(),
        );
        map.insert(
            "max_order_modify_rate".to_string(),
            self.config.max_order_modify.to_string(),
        );

        for (instrument_id, value) in &self.max_notional_per_order {
            map.insert(
                format!("max_notional_per_order.{instrument_id}"),
                value.to_string(),
            );
        }

        let mut full_position_exit_venues = self
            .config
            .full_position_exit_venues
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        full_position_exit_venues.sort_unstable();
        map.insert(
            "full_position_exit_venues".to_string(),
            full_position_exit_venues.join(","),
        );

        map.insert("debug".to_string(), self.config.debug.to_string());
        map.insert(
            "initial_trading_state".to_string(),
            self.config.initial_trading_state.to_string(),
        );
        map
    }

    fn handle_command(&mut self, mut command: TradingCommand) {
        if self.config.debug {
            log::debug!("{CMD}{RECV} {command}");
        }

        self.release_reservations();

        if !self.reported_bond_routes.is_empty()
            && let Err(e) = self.bind_reported_bond_command(&mut command)
        {
            self.deny_command(command, &format!("Reported bond route rejected: {e}"));
            return;
        }

        let unavailable = ExecutionEngine::unavailable_trading_status_at(
            &self.cache.borrow(),
            &command,
            Some(self.clock.borrow().timestamp_ns()),
        );

        if let Some(id) = unavailable {
            self.deny_command(command, &format!("Trading status unavailable for {id}"));
            return;
        }

        let conflict = ExecutionEngine::conflicting_contract_position_at(
            &self.cache.borrow(),
            &command,
            Some(self.clock.borrow().timestamp_ns()),
        );

        if let Some(id) = conflict {
            self.deny_command(
                command,
                &format!("Open position outside contract lifetime or unavailable at decision time for {id}"),
            );
            return;
        }

        let conflict = ExecutionEngine::conflicting_contract_order_at(
            &self.cache.borrow(),
            &command,
            Some(self.clock.borrow().timestamp_ns()),
        );

        if let Some(id) = conflict {
            self.deny_command(
                command,
                &format!(
                    "Order outside contract lifetime or unavailable at decision time for {id}"
                ),
            );
            return;
        }

        let restricted = ExecutionEngine::restricted_order_entry(&self.cache.borrow(), &command);

        if let Some(id) = restricted {
            self.deny_command(command, &format!("Order type unavailable for {id}"));
            return;
        }

        // A verified exit can tolerate an unavailable writer, but it still
        // needs current broker streams. Check before bypass and reservations.
        let unavailable =
            ExecutionEngine::unready_client_for_command(&self.cache.borrow(), &command);

        if let Some(client) = unavailable {
            self.deny_command(
                command,
                &format!("Execution streams not ready for {client}"),
            );
            return;
        }

        if self.config.require_healthy_persistence {
            let denial = match &command {
                TradingCommand::SubmitOrder(submit) => {
                    Self::persistence_denial(&self.cache.borrow(), Some(submit))
                }
                TradingCommand::SubmitOrderList(_)
                | TradingCommand::ModifyOrder(_)
                | TradingCommand::ModifyOrders(_) => {
                    Self::persistence_denial(&self.cache.borrow(), None)
                }
                _ => None,
            };

            if let Some(reason) = denial {
                self.deny_command(command, reason);
                return;
            }
        }

        match command {
            TradingCommand::SubmitOrder(submit_order) => self.handle_submit_order(submit_order),
            TradingCommand::SubmitOrderList(submit_order_list) => {
                self.handle_submit_order_list(submit_order_list);
            }
            TradingCommand::ModifyOrder(modify_order) => self.handle_modify_order(modify_order),
            TradingCommand::ModifyOrders(modify_orders) => {
                self.handle_batch_modify_orders(modify_orders);
            }
            TradingCommand::QueryAccount(query_account) => {
                Self::send_to_execution(TradingCommand::QueryAccount(query_account));
            }
            _ => {
                log::error!("Cannot handle command: {command}");
            }
        }
    }

    /// Register one explicit dated financial route for a cached bond.
    /// The route owns financial admission and native order observation delivery.
    ///
    /// # Errors
    /// Returns an error if it encounters missing/non-bond instruments and duplicate registration.
    pub fn register_bond_submit_route(
        &mut self,
        instrument: InstrumentId,
        route: BondSubmitRoute,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.is_bond_instrument(instrument)
                && !self.has_bond_submit_route(instrument)
                && !self.has_mixed_submit_route(instrument),
            "invalid or duplicate bond submit route"
        );
        self.bond_submit_routes.insert(instrument, route);
        Ok(())
    }

    /// Bind independent lists to the simulated submission owner.
    ///
    /// # Errors
    /// Returns an error if there is no compatible route or an owner already exists.
    pub fn register_bond_list_route(
        &mut self,
        instrument: InstrumentId,
        route: BondListSubmitRoute,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.bond_submit_routes.contains_key(&instrument)
                && !self.reported_bond_routes.contains_key(&instrument)
                && !self.bond_list_routes.contains_key(&instrument),
            "missing or conflicting bond list route"
        );
        self.bond_list_routes.insert(instrument, route);
        Ok(())
    }

    /// Bind changes to the same simulated instrument as its submission owner.
    ///
    /// # Errors
    /// Returns an error if the simulated submission route is missing or already bound.
    pub fn register_bond_modifications_route(
        &mut self,
        instrument: InstrumentId,
        route: MixedModificationsRoute,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.bond_submit_routes.contains_key(&instrument)
                && !self.dated_modify_routes.contains_key(&instrument),
            "missing or conflicting bond modification route"
        );
        self.dated_modify_routes.insert(instrument, route);
        Ok(())
    }

    #[must_use]
    pub fn has_bond_submit_route(&self, instrument: InstrumentId) -> bool {
        self.bond_submit_routes.contains_key(&instrument)
            || self.reported_bond_routes.contains_key(&instrument)
    }

    /// Bind a broker's submissions, lists and modifications for all its reported bonds.
    ///
    /// # Errors
    /// Returns an error if the account is unregistered, an issue is incompatible,
    /// the owner is duplicated or a simulated route conflicts.
    pub fn register_reported_bond_client(
        &mut self,
        client: Rc<dyn ExecutionClient>,
    ) -> anyhow::Result<()> {
        let id = client.client_id();
        let account = client.account_id();
        let instruments = client.reported_bond_instruments();
        if instruments.is_empty() {
            return Ok(());
        }
        let mut seen = AHashSet::new();

        for &instrument in &instruments {
            anyhow::ensure!(
                seen.insert(instrument)
                    && self.is_bond_instrument(instrument)
                    && client.handles_order_venue(instrument.venue)
                    && !self.bond_submit_routes.contains_key(&instrument)
                    && !self.has_mixed_submit_route(instrument)
                    && self
                        .reported_bond_routes
                        .get(&instrument)
                        .is_none_or(|routes| {
                            !routes.contains_key(&id)
                                && routes.values().all(|route| route.account != account)
                        }),
                "invalid or conflicting reported bond route for {id} on {instrument}"
            );
        }

        self.cache
            .try_borrow_mut()?
            .bind_reported_bond_stop_routes(
                id,
                account,
                &instruments,
                client.reported_bond_stop_tifs(),
            )?;
        let submit = Rc::clone(&client);
        let list = Rc::clone(&client);
        let route = ReportedBondRoute {
            account,
            submit: Some(Rc::new(move |risk, cmd| {
                let economics = submit.reported_bond_order_economics(cmd)?;
                risk.submit_reported_bond(cmd, id, account, economics)
            })),
            list: Some(Rc::new(move |cmd| list.reported_bond_list_economics(cmd))),
            modify: Some(Rc::new(move |cmd, order| {
                client.reported_bond_modify_economics(cmd, order)
            })),
        };

        for instrument in instruments {
            self.reported_bond_routes
                .entry(instrument)
                .or_default()
                .insert(id, route.clone());
        }
        Ok(())
    }

    // Resolve ownership before stream checks, pricing or rate reservation. The
    // execution engine must see the same client, even when the caller omitted it.
    fn bind_reported_bond_command(&self, command: &mut TradingCommand) -> anyhow::Result<()> {
        if matches!(command, TradingCommand::QueryAccount(_)) {
            return Ok(());
        }
        let instrument = command.instrument_id();
        let Some(routes) = self.reported_bond_routes.get(&instrument) else {
            return Ok(());
        };
        let cache = self.cache.try_borrow()?;
        let mut selected = command.client_id();
        let mut bind = |id: &ClientOrderId| -> anyhow::Result<ClientId> {
            let client = *cache.client_id(id).context("missing cached bond client")?;
            let route = routes.get(&client).context("unknown bond client")?;
            let order = cache.order(id).context("missing cached bond order")?;
            anyhow::ensure!(
                selected.is_none_or(|requested| requested == client)
                    && order.instrument_id() == instrument
                    && order
                        .account_id()
                        .is_none_or(|account| account == route.account)
                    && (route.submit.is_none()
                        || cache.account_id_for_client(&client) == Some(&route.account)),
                "bond client or account ownership mismatch"
            );
            selected = Some(client);
            Ok(client)
        };

        match command {
            TradingCommand::SubmitOrder(cmd) => cmd.client_id = Some(bind(&cmd.client_order_id)?),
            TradingCommand::SubmitOrderList(cmd) => {
                for id in &cmd.order_list.client_order_ids {
                    bind(id)?;
                }
                cmd.client_id = selected;
            }
            TradingCommand::ModifyOrder(cmd) => cmd.client_id = Some(bind(&cmd.client_order_id)?),
            TradingCommand::ModifyOrders(cmd) => {
                for change in &cmd.modifies {
                    anyhow::ensure!(
                        change.client_id == cmd.client_id,
                        "inconsistent bond modification client"
                    );
                    bind(&change.client_order_id)?;
                }
                cmd.client_id = selected;
                for change in &mut cmd.modifies {
                    change.client_id = selected;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn reported_bond_route(
        &self,
        instrument: InstrumentId,
        client: Option<ClientId>,
    ) -> anyhow::Result<&ReportedBondRoute> {
        client
            .and_then(|id| self.reported_bond_routes.get(&instrument)?.get(&id))
            .context("missing reported bond client route")
    }

    // The standalone registration API attaches callbacks to a single
    // caller-supplied submit route. Never merge it with a live client.
    fn standalone_bond_route(
        &mut self,
        instrument: InstrumentId,
        client: ClientId,
        account: AccountId,
    ) -> anyhow::Result<&mut ReportedBondRoute> {
        anyhow::ensure!(
            self.bond_submit_routes.contains_key(&instrument)
                && !self.bond_list_routes.contains_key(&instrument),
            "missing standalone bond submit route"
        );
        let routes = self.reported_bond_routes.entry(instrument).or_default();
        anyhow::ensure!(
            routes.is_empty()
                || routes
                    .get(&client)
                    .is_some_and(|route| route.account == account),
            "conflicting standalone bond client"
        );
        Ok(routes.entry(client).or_insert(ReportedBondRoute {
            account,
            submit: None,
            list: None,
            modify: None,
        }))
    }

    /// Register an explicit dated futures submission route; generic futures
    /// elsewhere retain their existing risk and execution path.
    ///
    /// # Errors
    /// Returns an error if the operation encounters missing or non-futures instruments and
    /// conflicting routes.
    pub fn register_futures_submit_route(
        &mut self,
        instrument: InstrumentId,
        route: BondSubmitRoute,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.cache
                .borrow()
                .instrument(&instrument)
                .is_some_and(|i| i.instrument_class() == InstrumentClass::Future)
                && !self.futures_submit_routes.contains_key(&instrument)
                && !self.has_mixed_submit_route(instrument),
            "invalid or duplicate futures route"
        );
        self.futures_submit_routes.insert(instrument, route);
        Ok(())
    }

    #[must_use]
    pub fn has_futures_submit_route(&self, instrument: InstrumentId) -> bool {
        self.futures_submit_routes.contains_key(&instrument)
    }

    /// Register the dedicated mixed financial admission owner.
    ///
    /// # Errors
    /// Returns an error if it encounters missing or unsupported instruments and conflicting
    /// routes.
    pub fn register_mixed_submit_route(
        &mut self,
        instrument: InstrumentId,
        route: BondSubmitRoute,
    ) -> anyhow::Result<()> {
        self.register_mixed_submissions_route(
            instrument,
            Rc::new(move |risk, commands| {
                let [command] = commands else {
                    anyhow::bail!("mixed route supports individual submissions only");
                };
                route(risk, command)
            }),
        )
    }

    /// Register the same owner for every instrument that can share a list.
    ///
    /// # Errors
    /// Returns an error if the instrument is unsupported or the route conflicts.
    pub fn register_mixed_submissions_route(
        &mut self,
        instrument: InstrumentId,
        route: MixedSubmissionsRoute,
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
                && !self.has_mixed_submit_route(instrument)
                && !self.has_bond_submit_route(instrument)
                && !self.has_futures_submit_route(instrument),
            "invalid or conflicting mixed submit route"
        );
        self.mixed_submit_routes.insert(instrument, route);
        Ok(())
    }

    /// Register the modification owner alongside the mixed submit owner.
    ///
    /// # Errors
    /// Returns an error if the submit owner is missing or the route already exists.
    pub fn register_mixed_modify_route(
        &mut self,
        instrument: InstrumentId,
        route: MixedModifyRoute,
    ) -> anyhow::Result<()> {
        self.register_mixed_modifications_route(
            instrument,
            Rc::new(move |risk, changes| {
                let [change] = changes else {
                    anyhow::bail!("mixed route supports individual modifications only");
                };
                route(risk, change)
            }),
        )
    }

    /// Register a single owner for individual and batch modifications.
    ///
    /// # Errors
    /// Returns an error if the submit owner is missing or a modify route already exists.
    pub fn register_mixed_modifications_route(
        &mut self,
        instrument: InstrumentId,
        route: MixedModificationsRoute,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.has_mixed_submit_route(instrument)
                && !self.dated_modify_routes.contains_key(&instrument),
            "missing or conflicting mixed modification route"
        );
        self.dated_modify_routes.insert(instrument, route);
        Ok(())
    }

    #[must_use]
    pub fn has_mixed_submit_route(&self, instrument: InstrumentId) -> bool {
        self.mixed_submit_routes.contains_key(&instrument)
    }

    fn is_dated_instrument(&self, instrument: InstrumentId) -> bool {
        self.has_mixed_submit_route(instrument)
            || self.has_futures_submit_route(instrument)
            || self.is_bond_instrument(instrument)
    }

    fn is_bond_instrument(&self, id: InstrumentId) -> bool {
        self.cache
            .borrow()
            .instrument(&id)
            .is_some_and(|instrument| instrument.instrument_class() == InstrumentClass::Bond)
    }

    /// Route native strategy submissions to a bound simulated bond wallet.
    /// The evidence source supplies the settlement quote and commission ceiling
    /// at admission time. The ledger owns sequence numbers and revisions.
    ///
    /// # Errors
    /// Returns an error if the ledger is unbound or the route is incompatible or duplicated.
    pub fn register_sandbox_bond_route(&mut self, route: SandboxBondRoute) -> anyhow::Result<()> {
        self.validate_sandbox_bond_route(&route)?;
        let SandboxBondRoute {
            instrument,
            account,
            projection,
            lane,
            book,
            evidence,
            max_age_ns,
        } = route;
        let list: BondListSubmitRoute = {
            let lane = lane.clone();
            let projection = Rc::clone(&projection);
            let book = Rc::clone(&book);
            let evidence = Rc::clone(&evidence);
            Rc::new(move |risk, cmd| {
                let mut ledger = projection.try_borrow_mut()?;
                let events = risk.reserve_bond_list(
                    account,
                    &mut ledger,
                    &lane,
                    &book,
                    evidence.as_ref(),
                    cmd,
                )?;
                drop(ledger);
                publish_bond_observations(&events);
                Ok(())
            })
        };
        let modify = {
            let lane = lane.clone();
            let projection = Rc::clone(&projection);
            let book = Rc::clone(&book);
            let evidence = Rc::clone(&evidence);
            Rc::new(move |risk: &mut Self, commands: &[ModifyOrder]| {
                let mut ledger = projection.try_borrow_mut()?;
                let events = risk.modify_bond_reservations(
                    account,
                    &mut ledger,
                    &lane,
                    &book,
                    evidence.as_ref(),
                    commands,
                )?;
                drop(ledger);
                publish_bond_observations(&events);
                Ok(())
            })
        };
        let source = Rc::clone(&evidence);
        let strategy = lane.strategy_id;
        let client = lane.client_id;
        self.register_bond_submit_route(
            instrument,
            Rc::new(move |risk, cmd| {
                let now = risk.clock.borrow().timestamp_ns();
                anyhow::ensure!(
                    cmd.trader_id == lane.trader_id
                        && cmd.strategy_id == lane.strategy_id
                        && cmd.client_id.is_none_or(|id| Some(id) == lane.client_id),
                    "sandbox bond strategy owner mismatch"
                );
                let input = evidence.submission(cmd, now)?;
                let mut ledger = projection.try_borrow_mut()?;
                let clock = BondCommandClock::next(&ledger, now, input.source_sha256)?;
                let (_, events) = risk.commit_reserve_sandbox_bond_order(
                    account,
                    &mut ledger,
                    &lane,
                    cmd,
                    &book,
                    &input.quote,
                    input.fee_bound,
                    &clock,
                    max_age_ns,
                    evidence.day_schedule(),
                )?;
                drop(ledger);
                publish_bond_observations(&events);
                Ok(())
            }),
        )?;
        self.register_bond_list_route(instrument, list)?;
        self.register_bond_modifications_route(instrument, modify)?;
        self.sandbox_bond_max_age_ns.insert(instrument, max_age_ns);
        {
            let mut cache = self.cache.borrow_mut();
            if source.day_schedule().is_some() {
                cache.bind_scheduled_bond_route(instrument, strategy, client);
            } else {
                cache.bind_calculated_bond_route(instrument, strategy, client);
            }
        }
        self.portfolio
            .bind_bond_order_evidence(account, instrument, strategy, &source);
        Ok(())
    }

    fn validate_sandbox_bond_route(&self, route: &SandboxBondRoute) -> anyhow::Result<()> {
        let ledger = route.projection.try_borrow()?;
        let (client, venue) = self
            .cache
            .borrow()
            .sandbox_bond_owner(route.account, &ledger)?;
        anyhow::ensure!(
            route.lane.scope == *ledger.scope()
                && route.lane.client_id == Some(client)
                && route.instrument.venue == venue
                && route
                    .evidence
                    .day_schedule()
                    .is_none_or(|s| s.instrument() == route.instrument)
                && (1..=120_000_000_000).contains(&route.max_age_ns),
            "invalid sandbox bond strategy route"
        );
        Ok(())
    }

    /// Reserve a sandbox GTD order against the bound simulated cash ledger.
    /// The caller supplies the observation clock used to price this command.
    /// Only a new, funded reservation can consume the native submission budget.
    ///
    /// # Errors
    /// Returns an error if ownership, publication, chronology, funding or native risk checks fail.
    #[expect(clippy::too_many_arguments)]
    pub fn reserve_sandbox_bond_order(
        &mut self,
        account: AccountId,
        projection: &mut FinancialProjection,
        lane: &BondCommandLane,
        command: &SubmitOrder,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        fee_bound: ExactMoney,
        clock: &BondCommandClock,
        max_age_ns: u64,
    ) -> anyhow::Result<FinancialReceipt> {
        let (receipt, events) = self.commit_reserve_sandbox_bond_order(
            account, projection, lane, command, book, quote, fee_bound, clock, max_age_ns, None,
        )?;
        publish_bond_observations(&events);
        Ok(receipt)
    }

    #[expect(clippy::too_many_arguments)]
    fn commit_reserve_sandbox_bond_order(
        &mut self,
        account: AccountId,
        projection: &mut FinancialProjection,
        lane: &BondCommandLane,
        command: &SubmitOrder,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        fee_bound: ExactMoney,
        clock: &BondCommandClock,
        max_age_ns: u64,
        schedule: Option<&BondDaySchedule>,
    ) -> anyhow::Result<(FinancialReceipt, Vec<OrderEventAny>)> {
        let now = self.clock.borrow().timestamp_ns();
        let (bond, resolved) = {
            let cache = self.cache.borrow();
            let (client, venue) = cache.sandbox_bond_owner(account, projection)?;
            anyhow::ensure!(
                lane.scope == *projection.scope()
                    && lane.client_id == Some(client)
                    && command.instrument_id.venue == venue
                    && clock.at <= now
                    && (1..=120_000_000_000).contains(&max_age_ns)
                    && now.as_u64() - clock.at.as_u64() <= max_age_ns
                    && projection.next_bond_deadline().is_none_or(|at| now < at)
                    && fee_bound.amount_nanos >= 0,
                "sandbox bond command outside owner, clock or fee bounds"
            );
            let mut resolved = lane.resolve_cached_submit(&cache, command, now)?;
            anyhow::ensure!(
                cache.can_release_order(
                    Some(client),
                    &cache.try_order_owned(&command.client_order_id)?
                ),
                "sandbox bond release check failed"
            );
            let InstrumentAny::Bond(bond) = cache.try_instrument(&command.instrument_id)? else {
                anyhow::bail!("expected a registered sandbox bond");
            };

            if resolved.client_id.is_none() {
                anyhow::ensure!(
                    cache.client_id_for_venue(&venue) == Some(&client),
                    "sandbox bond order requires a matching execution route"
                );
                resolved.client_id = Some(client);
            }

            if resolved.position_id.is_none() {
                anyhow::ensure!(
                    cache.resolve_oms_type(command.strategy_id, Some(client)) == OmsType::Netting,
                    "sandbox bond hedging requires an explicit position"
                );
                resolved.position_id = Some(cache.dated_netting_position(&resolved)?);
            }
            (bond.clone(), resolved)
        };
        let event = lane.submit_event_with_schedule(
            &resolved,
            &bond,
            book,
            quote.clone(),
            fee_bound,
            clock,
            schedule,
        )?;
        let mut staged = projection.clone();
        let receipt = staged.apply(book, event)?;
        anyhow::ensure!(
            receipt.revision > projection.revision(),
            "duplicate sandbox bond command"
        );
        let events = self
            .cache
            .borrow()
            .sandbox_bond_observations(account, projection, &staged, book)?;
        anyhow::ensure!(
            matches!(
                events.as_slice(),
                [OrderEventAny::Accepted(_)]
                    | [OrderEventAny::Submitted(_), OrderEventAny::Accepted(_)]
            ),
            "expected native bond acceptance"
        );
        let client = resolved.client_id.context("missing sandbox client")?;
        let position = resolved.position_id.context("missing sandbox position")?;
        self.validate_bond_submit(
            account, projection, &resolved, &bond, book, quote, fee_bound, clock.at,
        )?;
        let max_age_ns = max_age_ns.min(self.bond_evidence_age_limit(command.instrument_id));
        self.check_bond_commit_deadline(&staged, now, clock.at, max_age_ns)?;
        self.reserve_bond_submit_slot()?;
        {
            let mut cache = self.cache.borrow_mut();
            cache.apply_bond_order_observations(account, &events)?;

            if command.client_id.is_none() {
                cache.claim_order_clients(&[(command.client_order_id, client)])?;
            }

            if command.position_id.is_none() {
                cache.add_position_id(
                    &position,
                    &command.instrument_id.venue,
                    &command.client_order_id,
                    &command.strategy_id,
                )?;
            }
        }
        *projection = staged;
        self.cache
            .borrow()
            .sync_sandbox_bond_positions(account, projection)?;
        Ok((receipt, events))
    }

    /// Admit a staged, explicit bond command to the isolated financial lane.
    /// Uses the same configured monetary order limit and submission-rate
    /// budget as native orders. The caller must commit its already validated
    /// financial reservation immediately after success; this does not dispatch.
    ///
    /// # Errors
    /// Returns an error if it encounters a prohibited trading state, wallet drift, non-cash
    /// accounts, invalid quotation economics, exceeded notional or submission rate.
    #[expect(clippy::too_many_arguments)]
    pub fn admit_bond_submit(
        &mut self,
        account_id: AccountId,
        projection: &FinancialProjection,
        command: &SubmitOrder,
        bond: &Bond,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        fee_bound: ExactMoney,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            projection.scope().environment == "backtest",
            "expected calculated backtest bond ledger"
        );
        let now = self.clock.borrow().timestamp_ns();
        self.validate_bond_submit(
            account_id, projection, command, bond, book, quote, fee_bound, now,
        )?;
        self.reserve_bond_submit_slot()
    }

    fn bond_evidence_age_limit(&self, instrument: InstrumentId) -> u64 {
        self.sandbox_bond_max_age_ns
            .get(&instrument)
            .copied()
            .unwrap_or(120_000_000_000)
    }

    // Evidence providers, release guards and notification reconstruction may
    // span a session boundary. Check the entire wallet just before consuming
    // rate capacity, including earlier legs of a batch and pending settlements.
    fn check_bond_commit_deadline(
        &self,
        staged: &FinancialProjection,
        started_at: UnixNanos,
        observed_at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<()> {
        let now = self.clock.try_borrow()?.timestamp_ns();
        anyhow::ensure!(
            started_at <= now && staged.next_bond_deadline().is_some_and(|at| now < at),
            "bond deadline elapsed during admission"
        );
        anyhow::ensure!(
            observed_at <= now && now.as_u64() - observed_at.as_u64() <= max_age_ns,
            "sandbox bond evidence expired during admission"
        );
        Ok(())
    }

    fn reserve_bond_submit_slot(&mut self) -> anyhow::Result<()> {
        // Never bypass the dated-lane risk budget, even in a bypass-enabled engine.
        anyhow::ensure!(
            self.throttler_submit.try_reserve(1),
            "exceeded bond order submission rate"
        );
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    fn validate_bond_submit(
        &self,
        account_id: AccountId,
        projection: &FinancialProjection,
        command: &SubmitOrder,
        bond: &Bond,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        fee_bound: ExactMoney,
        now: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.persistence_restricted()
                || Self::is_persistence_exit(&self.cache.borrow(), command),
            PERSISTENCE_UNAVAILABLE
        );

        match self.trading_state {
            TradingState::Active => {}
            TradingState::Halted => anyhow::bail!("bond submissions halted"),
            TradingState::Reducing => {
                let init = &command.order_init;
                anyhow::ensure!(
                    init.reduce_only
                        && init.order_side == OrderSide::Sell
                        && init.quantity.is_positive()
                        && init.instrument_id == bond.id()
                        && init.trader_id == command.trader_id
                        && init.strategy_id == command.strategy_id
                        && init.client_order_id == command.client_order_id,
                    "reducing requires a reduce-only bond sale"
                );
                let position = command
                    .position_id
                    .context("missing bond reduction target")?;
                let lane = BondCommandLane {
                    scope: projection.scope().clone(),
                    trader_id: command.trader_id,
                    strategy_id: command.strategy_id,
                    client_id: command.client_id,
                };
                let key = lane.financial_position_id(bond.id(), position)?;
                let cache = self.cache.try_borrow()?;
                anyhow::ensure!(
                    BondCommandLane::settled_position_owner(&cache, account_id, bond.id(), &key)
                        == Some((command.strategy_id, position))
                        && projection.available_bond_title(&key)? >= init.quantity.as_decimal(),
                    "bond reduction requires owned, available settled title"
                );
            }
        }
        anyhow::ensure!(
            command.instrument_id == bond.id()
                && command.ts_init <= now
                && quote.trade_at == now
                && projection.scope().account == account_id.to_string()
                && projection.cash_authority() == CashAuthority::Calculated
                && projection.is_single_currency_bond_book(bond.currency()),
            "bond risk scope, instrument or clock mismatch"
        );
        self.check_bond_wallet(
            account_id,
            projection,
            bond,
            book,
            quote,
            command.order_init.order_side,
            command.order_init.quantity.as_decimal(),
            fee_bound,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn check_bond_wallet(
        &self,
        account_id: AccountId,
        projection: &FinancialProjection,
        bond: &Bond,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        side: OrderSide,
        quantity: Decimal,
        fee_bound: ExactMoney,
    ) -> anyhow::Result<()> {
        let economics = bond.order_economics(book, quote, side, quantity, fee_bound)?;
        let value = economics.consideration.dirty()?;
        anyhow::ensure!(
            value.currency == bond.currency() && value.amount_nanos > 0,
            "invalid bond monetary notional"
        );

        if let Some(maximum) = self.max_notional_per_order.get(&bond.id()) {
            let notional = Decimal::try_from_i128_with_scale(value.amount_nanos, 9)?;
            anyhow::ensure!(
                *maximum > Decimal::ZERO && notional <= *maximum,
                "bond order exceeds maximum monetary notional"
            );
        }
        {
            let cache = self.cache.borrow();
            let account = cache.try_account(&account_id)?;
            anyhow::ensure!(
                matches!(&*account, AccountAny::Cash(cash) if !cash.allow_borrowing),
                "bond lane requires a non-borrowing cash account"
            );
            anyhow::ensure!(
                cache.is_isolated_bond_account(&account_id),
                "bond lane cannot share generic order or position accounting"
            );
            let currency = bond.currency();
            let native = account
                .balance(Some(currency))
                .ok_or_else(|| anyhow::anyhow!("missing bond cash wallet"))?;
            let projected = Decimal::try_from_i128_with_scale(
                projection
                    .balance(currency)
                    .ok_or_else(|| anyhow::anyhow!("missing projected bond cash"))?,
                9,
            )?;
            anyhow::ensure!(
                native.total.as_decimal() == projected && native.total == native.free,
                "bond risk wallet diverges from projection"
            );
        }
        Ok(())
    }

    fn bond_observations(
        &self,
        account: AccountId,
        projection: &FinancialProjection,
        staged: &FinancialProjection,
        book: &TermsBook,
    ) -> anyhow::Result<Vec<OrderEventAny>> {
        if projection.scope().environment == "sandbox" {
            return self
                .cache
                .borrow()
                .sandbox_bond_observations(account, projection, staged, book);
        }
        Ok(
            nautilus_model::financial::bond_order_notifications::reconstruct(
                staged,
                book,
                account,
                projection.revision(),
            )?
            .into_iter()
            .map(|n| n.event)
            .collect(),
        )
    }

    fn resolve_bond_list(
        &self,
        account: AccountId,
        projection: &FinancialProjection,
        lane: &BondCommandLane,
        command: &SubmitOrderList,
    ) -> anyhow::Result<(Bond, Vec<SubmitOrder>)> {
        let mut orders = self.dated_list_commands(command, None)?;
        let cache = self.cache.try_borrow()?;
        let InstrumentAny::Bond(bond) = cache.try_instrument(&command.instrument_id)? else {
            anyhow::bail!("expected a registered bond");
        };
        anyhow::ensure!(
            &lane.scope == projection.scope()
                && command.trader_id == lane.trader_id
                && command.strategy_id == lane.strategy_id
                && command
                    .client_id
                    .is_none_or(|id| Some(id) == lane.client_id)
                && (command.position_id.is_none() || orders.len() == 1),
            "bond list requires independent cycles and a single owner"
        );
        let sandbox = lane.scope.environment == "sandbox";
        if sandbox {
            let (client, venue) = cache.sandbox_bond_owner(account, projection)?;
            anyhow::ensure!(
                lane.client_id == Some(client)
                    && command.instrument_id.venue == venue
                    && (command.client_id.is_some()
                        || cache.client_id_for_venue(&venue) == Some(&client))
                    && (command.position_id.is_some()
                        || cache.resolve_oms_type(command.strategy_id, Some(client))
                            == OmsType::Netting),
                "invalid sandbox bond list routing"
            );
        }

        for order in &mut orders {
            if sandbox {
                order.client_id = lane.client_id;
                let cached = cache.try_order_owned(&order.client_order_id)?;
                anyhow::ensure!(
                    cache.can_release_order(order.client_id, &cached),
                    "bond list release denied"
                );
            }

            if order.position_id.is_none() {
                let position = cache.dated_list_position(order.client_order_id)?;
                let key = lane.financial_position_id(order.instrument_id, position)?;
                anyhow::ensure!(
                    projection.position(&key).is_none(),
                    "bond list position already settled"
                );
                order.position_id = Some(position);
            }
        }
        Ok((bond.clone(), orders))
    }

    /// Stage independent list members against one ledger before committing the
    /// entire group. Publish the returned events after dropping the ledger borrow.
    ///
    /// # Errors
    /// Returns an error if ownership, chronology, risk limits, settlement
    /// evidence, available cash or title fail for any member.
    pub fn reserve_bond_list(
        &mut self,
        account: AccountId,
        projection: &mut FinancialProjection,
        lane: &BondCommandLane,
        book: &TermsBook,
        evidence: &dyn BondStrategyEvidence,
        command: &SubmitOrderList,
    ) -> anyhow::Result<Vec<OrderEventAny>> {
        let now = self.clock.borrow().timestamp_ns();
        let (bond, mut orders) = self.resolve_bond_list(account, projection, lane, command)?;
        let mut staged = projection.clone();
        let mut claims = Vec::new();
        let mut links = Vec::new();

        for order in &mut orders {
            let input = evidence.submission(order, now)?;
            self.validate_bond_submit(
                account,
                projection,
                order,
                &bond,
                book,
                &input.quote,
                input.fee_bound,
                now,
            )?;
            let clock = BondCommandClock::next(&staged, now, input.source_sha256)?;
            // The cache and evidence retain the list. The financial journal
            // reserves each independent child with its own position and expiry.
            order.order_init.order_list_id = None;
            let event = lane.submit_event_with_schedule(
                order,
                &bond,
                book,
                input.quote,
                input.fee_bound,
                &clock,
                evidence.day_schedule(),
            )?;
            staged.apply(book, event)?;

            if command.client_id.is_none()
                && let Some(client) = order.client_id
            {
                claims.push((order.client_order_id, client));
            }

            if command.position_id.is_none() {
                links.push((
                    order.client_order_id,
                    order.position_id.context("missing bond cycle")?,
                ));
            }
        }
        let events = self.bond_observations(account, projection, &staged, book)?;
        anyhow::ensure!(
            events.len() == orders.len() && events.iter().zip(&orders).all(|(event, order)|
                matches!(event, OrderEventAny::Accepted(a) if a.client_order_id == order.client_order_id)),
            "incomplete bond list acceptance"
        );
        self.check_bond_commit_deadline(
            &staged,
            now,
            now,
            self.bond_evidence_age_limit(command.instrument_id),
        )?;
        anyhow::ensure!(
            self.throttler_submit.try_reserve(orders.len()),
            "exceeded bond list submission rate"
        );
        let mut cache = self.cache.try_borrow_mut()?;
        cache.apply_bond_order_observations(account, &events)?;
        cache.claim_order_clients(&claims)?;

        for (id, position) in links {
            cache.add_position_id(
                &position,
                &command.instrument_id.venue,
                &id,
                &command.strategy_id,
            )?;
        }
        *projection = staged;

        if lane.scope.environment == "sandbox" {
            cache.sync_sandbox_bond_positions(account, projection)?;
        }
        Ok(events)
    }

    fn bond_modification_target(
        &self,
        account: AccountId,
        projection: &FinancialProjection,
        command: &mut ModifyOrder,
    ) -> anyhow::Result<OrderAny> {
        let id = command.client_order_id;
        let cache = self.cache.borrow();

        if projection.scope().environment == "sandbox" {
            let (client, venue) = cache.sandbox_bond_owner(account, projection)?;
            anyhow::ensure!(
                command.instrument_id.venue == venue && cache.client_id(&id) == Some(&client),
                "unowned sandbox modification"
            );
            command.client_id.get_or_insert(client);
        }
        cache.order_owned(&id).context("missing native bond order")
    }

    fn is_bond_exit_change(command: &ModifyOrder, order: &OrderAny) -> bool {
        order.is_sell()
            && order.is_reduce_only()
            && command.quantity.is_none_or(|qty| qty <= order.quantity())
    }

    fn check_bond_exit_change(
        &self,
        account: AccountId,
        lane: &BondCommandLane,
        command: &ModifyOrder,
        order: &OrderAny,
        reserved_position: &str,
    ) -> anyhow::Result<()> {
        let cache = self.cache.try_borrow()?;
        let position = cache
            .position_id(&command.client_order_id)
            .copied()
            .context("missing bond reduction target")?;
        // This order already holds the title. Repricing cannot borrow
        // another order's reservation or increase the unfilled quantity.
        anyhow::ensure!(
            Self::is_bond_exit_change(command, order)
                && lane.financial_position_id(command.instrument_id, position)?
                    == reserved_position
                && BondCommandLane::settled_position_owner(
                    &cache,
                    account,
                    command.instrument_id,
                    reserved_position
                ) == Some((command.strategy_id, position)),
            "reducing permits only an owned, non-increasing reduce-only bond sale"
        );
        Ok(())
    }

    /// Atomically re-reserve a native batch and mirror its updates. The caller
    /// publishes the returned observations after releasing its ledger borrow.
    ///
    /// # Errors
    /// Returns an error if commands are stale or unowned, evidence is missing,
    /// transitions are invalid, funding is insufficient or risk limits are exceeded.
    pub fn modify_bond_reservations(
        &mut self,
        account: AccountId,
        projection: &mut FinancialProjection,
        lane: &BondCommandLane,
        book: &TermsBook,
        evidence: &dyn BondStrategyEvidence,
        commands: &[ModifyOrder],
    ) -> anyhow::Result<Vec<OrderEventAny>> {
        let now = self.clock.borrow().timestamp_ns();
        anyhow::ensure!(
            !commands.is_empty()
                && !self.persistence_restricted()
                && self.trading_state != TradingState::Halted
                && projection.scope() == &lane.scope
                && lane.scope.account == account.to_string()
                && projection.cash_authority() == CashAuthority::Calculated,
            "invalid bond modification scope or trading state"
        );
        let mut staged = projection.clone();
        let mut ids = AHashSet::new();

        for change in commands {
            let mut command = change.clone();
            let id = command.client_order_id;
            let order = self.bond_modification_target(account, projection, &mut command)?;
            let key = lane.financial_order_id(command.instrument_id, id)?;
            let prior = staged
                .reserved_bond_order(&key)
                .context("missing bond reservation")?;

            if self.trading_state == TradingState::Reducing {
                self.check_bond_exit_change(account, lane, &command, &order, &prior.position_id)?;
            }
            let price = command
                .price
                .or_else(|| order.price())
                .context("missing bond limit")?;
            let total = command.quantity.unwrap_or(order.quantity());
            anyhow::ensure!(
                ids.insert(id)
                    && order.instrument_id() == command.instrument_id
                    && order.trader_id() == command.trader_id
                    && order.strategy_id() == command.strategy_id
                    && order.account_id() == Some(account)
                    && command
                        .venue_order_id
                        .is_none_or(|v| Some(v) == order.venue_order_id())
                    && matches!(order.last_event(), OrderEventAny::PendingUpdate(p) if p.causation_id == Some(command.command_id))
                    && order.leaves_qty().as_decimal() == prior.delta.abs()
                    && order.is_buy() == prior.delta.is_sign_positive()
                    && order
                        .price()
                        .is_some_and(|p| p.as_decimal() == prior.limit.clean_percent)
                    && (total != order.quantity() || Some(price) != order.price())
                    && total > order.filled_qty()
                    && (!order.is_reduce_only() || total <= order.quantity())
                    && projection.is_single_currency_bond_book(prior.bond.currency()),
                "invalid native bond modification target"
            );
            let remaining = total
                .as_decimal()
                .checked_sub(order.filled_qty().as_decimal())
                .context("bond quantity overflow")?;
            let limit = evidence.replacement(prior, price, remaining, now)?;
            self.check_bond_wallet(
                account,
                projection,
                &prior.bond,
                book,
                &limit,
                order.order_side(),
                total.as_decimal(),
                prior.fee_bound,
            )?;
            let event = lane.replacement_event(&staged, &command, limit, remaining, now)?;
            staged.apply(book, event)?;
        }
        let events = self.bond_observations(account, projection, &staged, book)?;
        anyhow::ensure!(events.len() == commands.len() && events.iter().zip(commands).all(|(event, cmd)|
            matches!(event, OrderEventAny::Updated(update) if update.causation_id == Some(cmd.command_id))),
            "missing native bond update");
        let max_age_ns = commands
            .iter()
            .map(|cmd| self.bond_evidence_age_limit(cmd.instrument_id))
            .min()
            .context("missing bond modification")?;
        self.check_bond_commit_deadline(&staged, now, now, max_age_ns)?;
        anyhow::ensure!(
            self.throttler_modify.try_reserve(commands.len()),
            "exceeded bond modification rate"
        );
        self.cache
            .borrow_mut()
            .apply_bond_order_observations(account, &events)?;
        *projection = staged;

        if lane.scope.environment == "sandbox" {
            self.cache
                .borrow()
                .sync_sandbox_bond_positions(account, projection)?;
        }
        Ok(events)
    }

    /// Validate and route an order with independently supplied broker bond consideration.
    ///
    /// # Errors
    /// Returns an error if it encounters stale clocks, unowned orders, unsupported account state,
    /// insufficient dated cash or title, and exceeded configured order or rate limits.
    pub fn submit_reported_bond(
        &mut self,
        command: &SubmitOrder,
        client_id: ClientId,
        account_id: AccountId,
        economics: BondOrderEconomics,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.persistence_restricted()
                || Self::is_persistence_exit(&self.cache.borrow(), command),
            PERSISTENCE_UNAVAILABLE
        );
        anyhow::ensure!(
            self.trading_state != TradingState::Halted
                && command.ts_init <= self.clock.borrow().timestamp_ns()
                && command.client_id.is_none_or(|id| id == client_id)
                && self.is_bond_instrument(command.instrument_id),
            "reported bond order out of risk scope"
        );
        self.check_reported_bonds(
            command.instrument_id,
            client_id,
            account_id,
            &[(
                command.client_order_id,
                command.order_init.quantity,
                command.order_init.price,
                economics,
            )],
            false,
        )?;
        let order = self
            .cache
            .borrow()
            .try_order_owned(&command.client_order_id)?;
        anyhow::ensure!(
            matches!(
                order.status(),
                OrderStatus::Initialized | OrderStatus::Released
            ) && order.trader_id() == command.trader_id
                && order.strategy_id() == command.strategy_id
                && order.exec_algorithm_id() == command.exec_algorithm_id
                && Self::matches_submission(command, &order),
            "reported bond submission differs from cached order"
        );
        let mut routed = command.clone();
        routed.client_id = Some(client_id);

        if self.trading_state == TradingState::Reducing {
            let cache = self.cache.try_borrow()?;
            let target = command
                .position_id
                .context("missing reported bond reduction target")?;
            let position = cache
                .position(&target)
                .context("missing reported bond position")?;
            let route = self.reported_bond_route(command.instrument_id, Some(client_id))?;
            anyhow::ensure!(
                route.account == account_id
                    && cache.reported_bond_account(&client_id) == Some(&account_id)
                    && cache.account_id_for_client(&client_id) == Some(&account_id)
                    && cache.client_id(&position.opening_order_id) == Some(&client_id)
                    && order.is_sell()
                    && Self::is_reducing_submission(&cache, &routed, &order),
                "reported bond reduction requires an owned reduce-only sale"
            );
            let available = self.portfolio.closable_bond_positions(
                &command.instrument_id,
                &account_id,
                &command.strategy_id,
            );
            anyhow::ensure!(
                available.is_some_and(|rows| rows.iter().any(|(id, units)| {
                    *id == target && *units >= order.quantity().as_decimal()
                })) && cache.orders_for_position(&target).iter().all(|other| {
                    other.is_closed() || other.client_order_id() == command.client_order_id
                }),
                "reported bond reduction requires verified available title"
            );
        }
        anyhow::ensure!(
            self.throttler_submit.try_reserve(1),
            "exceeded bond order submission rate"
        );
        Self::send_to_execution(TradingCommand::SubmitOrder(routed));
        Ok(())
    }

    /// Bind direct lists to the broker that owns the bond account.
    ///
    /// # Errors
    /// Returns an error if the route already exists or the single-order route is missing.
    pub fn register_reported_bond_list_route(
        &mut self,
        instrument: InstrumentId,
        client: ClientId,
        account: AccountId,
        economics: BondListEconomics,
    ) -> anyhow::Result<()> {
        let route = self.standalone_bond_route(instrument, client, account)?;
        anyhow::ensure!(route.list.is_none(), "duplicate reported bond list route");
        route.list = Some(economics);
        Ok(())
    }

    fn admit_reported_bond_list(&mut self, command: &SubmitOrderList) -> anyhow::Result<()> {
        let client = command.client_id.context("missing bond client")?;
        let route = self.reported_bond_route(command.instrument_id, Some(client))?;
        let economics = route
            .list
            .as_ref()
            .context("missing reported bond list route")?;
        let list = &command.order_list;
        list.validate()?;
        anyhow::ensure!(
            self.trading_state == TradingState::Active
                && command.ts_init <= self.clock.borrow().timestamp_ns()
                && self.is_bond_instrument(command.instrument_id)
                && list.instrument_id == command.instrument_id
                && list.strategy_id == command.strategy_id
                && list.len() == command.order_inits.len()
                && command.position_id.is_none()
                && command.exec_algorithm_id.is_none()
                && command.params.is_none(),
            "reported bond list out of risk scope"
        );
        {
            let cache = self.cache.try_borrow()?;
            let stored = cache.try_order_list(&list.id)?;
            anyhow::ensure!(
                stored.client_order_ids == list.client_order_ids
                    && stored.instrument_id == list.instrument_id
                    && stored.strategy_id == list.strategy_id
                    && stored.ts_init == list.ts_init
                    && list.ts_init == command.ts_init,
                "reported bond list differs from cache"
            );

            for (id, init) in list.client_order_ids.iter().zip(&command.order_inits) {
                let order = cache.try_order_owned(id)?;
                anyhow::ensure!(
                    init.client_order_id == *id
                        && init.order_list_id == Some(list.id)
                        && init.instrument_id == command.instrument_id
                        && init.strategy_id == command.strategy_id
                        && init.trader_id == command.trader_id
                        && init.contingency_type.is_none()
                        && init.parent_order_id.is_none()
                        && init.linked_order_ids.as_ref().is_none_or(Vec::is_empty)
                        && init.emulation_trigger.is_none()
                        && order.status() == OrderStatus::Initialized
                        && order.init_event() == init,
                    "invalid reported bond list member"
                );
            }
        }
        let amounts = economics(command)?;
        anyhow::ensure!(
            amounts.len() == list.len(),
            "incomplete bond list valuation"
        );
        let orders: Vec<_> = command
            .order_inits
            .iter()
            .zip(amounts)
            .map(|(init, amount)| (init.client_order_id, init.quantity, init.price, amount))
            .collect();
        self.check_reported_bonds(command.instrument_id, client, route.account, &orders, false)?;
        anyhow::ensure!(
            self.throttler_submit.try_reserve(orders.len()),
            "exceeded bond order submission rate"
        );
        Ok(())
    }

    fn check_bond_reservation(
        order: &OrderAny,
        quantity: Decimal,
        economics: BondOrderEconomics,
        dirty: ExactMoney,
        replacing: bool,
    ) -> anyhow::Result<()> {
        let covered = match order.order_side() {
            OrderSide::Buy => {
                economics.title_required.is_zero()
                    && economics.cash_required.amount_nanos >= dirty.amount_nanos
            }
            OrderSide::Sell => economics.title_required == quantity,
        };
        anyhow::ensure!(
            covered
                && quantity > Decimal::ZERO
                && (replacing || quantity == order.quantity().as_decimal()),
            "reported bond reservation disagrees with order side or quantity"
        );
        Ok(())
    }

    fn check_reported_bond_value(
        &self,
        bond: &Bond,
        quantity: Quantity,
        price: Option<Price>,
        economics: BondOrderEconomics,
    ) -> anyhow::Result<ExactMoney> {
        bond.validate_observation_size(quantity)?;
        if let Some(price) = price {
            bond.validate_observation_price(price)?;
        }
        let value = economics.consideration.dirty()?;
        anyhow::ensure!(
            value.currency == bond.currency()
                && economics.cash_required.currency == bond.currency()
                && economics.consideration.clean.amount_nanos > 0
                && economics.consideration.accrued.amount_nanos >= 0
                && economics.cash_required.amount_nanos >= 0
                && economics.title_required >= Decimal::ZERO,
            "invalid reported bond consideration"
        );

        if let Some(maximum) = self.max_notional_per_order.get(&bond.id()) {
            let notional = Decimal::try_from_i128_with_scale(value.amount_nanos, 9)?;
            anyhow::ensure!(
                *maximum > Decimal::ZERO && notional <= *maximum,
                "bond order exceeds maximum monetary notional"
            );
        }
        Ok(value)
    }

    fn bond_cash_available(free: Money) -> anyhow::Result<ExactMoney> {
        let mut nanos = free.as_decimal();
        nanos.rescale(9);
        anyhow::ensure!(
            nanos.scale() == 9 && nanos == free.as_decimal(),
            "inexact reported bond wallet"
        );
        Ok(ExactMoney {
            currency: free.currency,
            amount_nanos: nanos.mantissa(),
        })
    }

    fn check_reported_bonds(
        &self,
        instrument_id: InstrumentId,
        client_id: ClientId,
        account_id: AccountId,
        orders: &[(ClientOrderId, Quantity, Option<Price>, BondOrderEconomics)],
        replacing: bool,
    ) -> anyhow::Result<()> {
        let cache = self.cache.borrow();
        let now = self.clock.borrow().timestamp_ns();
        let Some(InstrumentAny::Bond(bond)) = cache.instrument(&instrument_id) else {
            anyhow::bail!("missing reported bond definition");
        };
        anyhow::ensure!(
            bond.ts_init() <= now && bond.maturity_at().is_none_or(|end| now < end),
            "reported bond definition unavailable or matured"
        );
        // A reported bond can be admitted directly against its bound broker
        // without passing through command routing.
        anyhow::ensure!(
            cache.execution_streams_ready(client_id) != Some(false),
            "Execution streams not ready for {client_id}"
        );
        let account = cache.try_account(&account_id)?;
        anyhow::ensure!(
            matches!(&*account, AccountAny::Cash(cash) if !cash.allow_borrowing && !cash.calculate_account_state),
            "reported bond requires a broker-owned cash wallet"
        );
        let (first_id, _, _, _) = orders
            .first()
            .ok_or_else(|| anyhow::anyhow!("empty bond order group"))?;
        let currency = bond.currency();
        let balance = account
            .balance(Some(currency))
            .ok_or_else(|| anyhow::anyhow!("missing reported bond wallet"))?;
        // Submitted peers can consume either cash or securities before their
        // reservations appear in the broker wallet.
        let mut inflight =
            cache.iter_client_order_ids_inflight(None, None, None, Some(&account_id));
        anyhow::ensure!(
            inflight.all(|id| replacing && orders.iter().any(|entry| entry.0 == id)),
            "unresolved peer on reported bond account"
        );
        // Only a sole working order can reuse its own block.
        let working = cache.orders_open_refs(None, None, None, Some(&account_id), None);
        let free = if replacing
            && orders.len() == 1
            && working
                .iter()
                .all(|other| other.client_order_id() == *first_id)
        {
            balance.total
        } else {
            balance.free
        };
        let mut cash = Self::bond_cash_available(free)?;
        let mut title: Decimal = cache
            .positions_open(None, Some(&instrument_id), None, Some(&account_id), None)
            .iter()
            .try_fold(Decimal::ZERO, |total, position| {
                total.checked_add(position.signed_qty)
            })
            .context("bond position quantity overflow")?;

        for peer in working {
            if peer.instrument_id() == instrument_id
                && peer.is_sell()
                && !(replacing
                    && orders
                        .iter()
                        .any(|(id, _, _, _)| peer.client_order_id() == *id))
            {
                title = title
                    .checked_sub(peer.leaves_qty().as_decimal())
                    .ok_or_else(|| anyhow::anyhow!("bond sale reservation overflow"))?;
            }
        }

        for (id, quantity, price, economics) in orders {
            let value = self.check_reported_bond_value(bond, *quantity, *price, *economics)?;
            let order = cache.try_order_owned(id)?;
            anyhow::ensure!(
                order.instrument_id() == instrument_id
                    && cache.client_id(id) == Some(&client_id)
                    && order
                        .account_id()
                        .is_none_or(|account| account == account_id),
                "reported bond order ownership mismatch"
            );
            Self::check_bond_reservation(
                &order,
                quantity.as_decimal(),
                *economics,
                value,
                replacing,
            )?;
            // The broker replaces one limit at a time. A later sale keeps
            // its original block until its own replacement is confirmed.
            let mut reserved = *economics;
            if replacing && id != first_id && order.is_sell() {
                reserved.title_required =
                    reserved.title_required.max(order.leaves_qty().as_decimal());
            }
            reserved.check_available(cash, title)?;
            cash = cash.checked_sub(reserved.cash_required)?;
            title = title
                .checked_sub(reserved.title_required)
                .ok_or_else(|| anyhow::anyhow!("bond list title overflow"))?;
        }
        Ok(())
    }

    /// Bind broker repricing to the client and account owning this bond route.
    ///
    /// # Errors
    /// Returns an error if the route already exists or the submission route is missing.
    pub fn register_reported_bond_modify_route(
        &mut self,
        instrument: InstrumentId,
        client: ClientId,
        account: AccountId,
        economics: BondModifyEconomics,
    ) -> anyhow::Result<()> {
        let route = self.standalone_bond_route(instrument, client, account)?;
        anyhow::ensure!(
            route.modify.is_none(),
            "duplicate reported bond modify route"
        );
        route.modify = Some(economics);
        Ok(())
    }

    fn admit_reported_bond_modifications(
        &mut self,
        commands: &[ModifyOrder],
    ) -> anyhow::Result<()> {
        let first = commands
            .first()
            .ok_or_else(|| anyhow::anyhow!("empty reported bond modification batch"))?;
        let client = first.client_id.context("missing bond client")?;
        let route = self.reported_bond_route(first.instrument_id, Some(client))?;
        let economics = route
            .modify
            .as_ref()
            .context("missing reported bond modify route")?;
        let mut orders = Vec::with_capacity(commands.len());

        for command in commands {
            let order = self
                .cache
                .borrow()
                .try_order_owned(&command.client_order_id)?;
            anyhow::ensure!(
                command.ts_init <= self.clock.borrow().timestamp_ns()
                    && command.client_id.is_none_or(|id| id == client)
                    && command.instrument_id == order.instrument_id()
                    && command.trader_id == order.trader_id()
                    && command.strategy_id == order.strategy_id()
                    && command.venue_order_id.is_some()
                    && command.venue_order_id == order.venue_order_id()
                    && order.account_id() == Some(route.account)
                    && order.order_type() == OrderType::Limit
                    && order.time_in_force() == TimeInForce::Day
                    && order.filled_qty().is_zero()
                    && (order.status() == OrderStatus::Accepted
                        || order.has_only_pending_command(
                            OrderStatus::PendingUpdate,
                            command.command_id
                        ))
                    && command.trigger_price.is_none()
                    && command.params.is_none(),
                "invalid reported bond replacement target"
            );
            let quantity = command.quantity.unwrap_or(order.quantity());
            let old = order
                .price()
                .ok_or_else(|| anyhow::anyhow!("missing bond limit"))?;
            let price = command.price.unwrap_or(old);
            anyhow::ensure!(
                (!order.is_reduce_only() || quantity <= order.quantity())
                    && ((quantity != order.quantity() && price == old)
                        || (order.is_buy() && price < old)
                        || (order.is_sell() && price > old)),
                "invalid reported bond replacement terms"
            );

            if commands.len() > 1 {
                anyhow::ensure!(
                    quantity.non_zero()
                        && quantity <= order.quantity()
                        && !order.is_reduce_only()
                        && order.contingency_type().is_none()
                        && order.parent_order_id().is_none()
                        && order.linked_order_ids().is_none()
                        && order.emulation_trigger().is_none()
                        && order.exec_algorithm_id().is_none(),
                    "reported bond batch requires independent price changes or quantity reductions"
                );
            }
            orders.push((
                command.client_order_id,
                quantity,
                Some(price),
                economics(command, &order)?,
            ));
        }
        self.check_reported_bonds(first.instrument_id, client, route.account, &orders, true)?;
        anyhow::ensure!(
            self.throttler_modify.try_reserve(orders.len()),
            "exceeded bond modification rate"
        );
        Ok(())
    }

    fn validate_reported_bond_modify(&mut self, command: &ModifyOrder) -> bool {
        if !self.validate_modify_order(command) {
            return false;
        }

        if let Err(e) = self.admit_reported_bond_modifications(std::slice::from_ref(command)) {
            let order = Self::get_existing_order(&self.cache, command);
            self.deny_modify_order(
                order.as_ref(),
                command,
                &format!("Reported bond modification failed: {e:#}"),
            );
            return false;
        }
        true
    }

    /// Explicit admission for an isolated futures reservation owner.
    /// No generic `SubmitOrder` is dispatched, and the caller must mirror
    /// the returned collateral into its dedicated account before trading.
    ///
    /// # Errors
    /// Returns an error if it encounters halted/reducing state, clock or wallet mismatch, stale
    /// terms, monetary limit, insufficient collateral or exceeded submit budget.
    pub fn admit_futures_reservation(
        &mut self,
        account_id: AccountId,
        projection: &FinancialProjection,
        book: &TermsBook,
        reservations: &mut FuturesOrderReservations,
        order: FuturesOrderIntent,
    ) -> anyhow::Result<FuturesCollateral> {
        use nautilus_model::financial::QuantityUnit;
        anyhow::ensure!(!self.persistence_restricted(), PERSISTENCE_UNAVAILABLE);
        anyhow::ensure!(
            self.trading_state == TradingState::Active,
            "futures reservations require active trading state"
        );
        let now = self.clock.borrow().timestamp_ns();
        anyhow::ensure!(
            order.at == now && projection.scope().account == account_id.to_string(),
            "futures risk account or clock mismatch"
        );
        let prior = reservations.collateral(projection, book, now)?;
        let terms = book.resolve(order.instrument, now, now)?;
        let notional =
            terms
                .money
                .consideration(order.limit, order.quantity, QuantityUnit::Native)?;
        if let Some(maximum) = self.max_notional_per_order.get(&order.instrument) {
            let magnitude = notional
                .amount_nanos
                .checked_abs()
                .ok_or_else(|| anyhow::anyhow!("futures notional overflow"))?;
            let value = Decimal::try_from_i128_with_scale(magnitude, 9)?;
            anyhow::ensure!(
                *maximum > Decimal::ZERO && value <= *maximum,
                "futures order exceeds maximum monetary notional"
            );
        }
        {
            let cache = self.cache.borrow();
            let account = cache.try_account(&account_id)?;
            anyhow::ensure!(
                account.is_margin_account()
                    && cache.is_isolated_futures_account(&account_id, order.instrument),
                "futures risk requires dedicated margin account"
            );
            let native = account
                .balance(Some(prior.cash.currency))
                .ok_or_else(|| anyhow::anyhow!("missing futures wallet"))?;
            let total = Decimal::try_from_i128_with_scale(prior.cash.amount_nanos, 9)?;
            let locked = Decimal::try_from_i128_with_scale(
                prior
                    .required
                    .amount_nanos
                    .min(prior.cash.amount_nanos)
                    .max(0),
                9,
            )?;
            anyhow::ensure!(
                native.total.as_decimal() == total && native.locked.as_decimal() == locked,
                "native futures wallet diverges from reservation owner"
            );
        }
        let mut staged = reservations.clone();
        let result = staged.reserve(projection, book, order, now)?;
        anyhow::ensure!(
            self.throttler_submit.try_reserve(1),
            "exceeded futures submission rate"
        );
        *reservations = staged;
        Ok(result)
    }

    /// Capture the effective submission limits of a dedicated dated runtime.
    ///
    /// # Errors
    /// Returns an error if other orders share the submission budget.
    pub fn dated_checkpoint(&self, admitted: usize) -> anyhow::Result<DatedRiskCheckpoint> {
        self.dated_checkpoint_with_modifications(admitted, 0)
    }

    /// Capture the independent submit and modify windows for a mixed replay.
    ///
    /// # Errors
    /// Returns an error if the acknowledged counts differ from the native budgets.
    pub fn dated_checkpoint_with_modifications(
        &self,
        admitted: usize,
        modified: usize,
    ) -> anyhow::Result<DatedRiskCheckpoint> {
        anyhow::ensure!(
            self.throttler_submit.sent_count() == admitted
                && self.throttler_modify.sent_count() == modified
                && self.throttler_modify.qsize() == 0
                && self.throttler_submit.qsize() == 0
                && self.reservations.is_empty(),
            "dated risk budget differs from acknowledged orders"
        );
        Ok(DatedRiskCheckpoint {
            trading_state: self.trading_state,
            max_order_submit: self.throttler_submit.rate_limit(),
            max_notional_per_order: self
                .max_notional_per_order
                .iter()
                .map(|(k, v)| (*k, *v))
                .collect(),
            admitted,
            modifications: Some((self.throttler_modify.rate_limit(), modified)),
        })
    }

    /// Restore the submission window before strategy startup. Keep the more
    /// restrictive trading state and per-instrument ceilings. Legacy packages
    /// supply only the admission history and use the configured limits.
    ///
    /// # Errors
    /// Returns an error if it encounters conflicting rate limits, incomplete history or a
    /// nonfresh submission budget.
    pub fn restore_dated_checkpoint(
        &mut self,
        checkpoint: Option<&DatedRiskCheckpoint>,
        admitted: &[UnixNanos],
    ) -> anyhow::Result<()> {
        self.restore_dated_checkpoint_with_modifications(checkpoint, admitted, &[])
    }

    /// Restore both rolling windows from acknowledged native order events.
    ///
    /// # Errors
    /// Returns an error if the controls differ, clocks are invalid or history is incomplete.
    pub fn restore_dated_checkpoint_with_modifications(
        &mut self,
        checkpoint: Option<&DatedRiskCheckpoint>,
        admitted: &[UnixNanos],
        modified: &[UnixNanos],
    ) -> anyhow::Result<()> {
        let expected = checkpoint.and_then(|saved| saved.modifications);
        anyhow::ensure!(
            expected.map_or(modified.is_empty(), |(limit, count)| limit
                == self.throttler_modify.rate_limit()
                && count == modified.len()),
            "dated risk modification limit or admission count mismatch"
        );

        if let Some(saved) = checkpoint {
            anyhow::ensure!(
                saved.max_order_submit == self.throttler_submit.rate_limit()
                    && saved.admitted == admitted.len(),
                "dated risk submission limit or admission count mismatch"
            );
        }
        self.throttler_modify.validate_reservations(modified)?;
        self.throttler_submit.restore_reservations(admitted)?;
        self.throttler_modify.restore_reservations(modified)?;

        if let Some(saved) = checkpoint {
            for (&id, &limit) in &saved.max_notional_per_order {
                self.max_notional_per_order
                    .entry(id)
                    .and_modify(|current| *current = (*current).min(limit))
                    .or_insert(limit);
            }
            // Restore silently, without replaying historical state-change callbacks.
            self.trading_state = self.trading_state.max(saved.trading_state);
        }
        Ok(())
    }

    /// Check the native risk budget before committing a staged mixed-wallet order.
    /// The caller must independently validate the command and stage its reservation.
    ///
    /// # Errors
    /// Returns an error if it encounters inactive trading, mismatched clocks or wallet, generic
    /// account ownership, excessive monetary notional or submission rate.
    pub fn admit_mixed_runtime_order(
        &mut self,
        account_id: AccountId,
        instrument: InstrumentId,
        at: UnixNanos,
        prior: FuturesCollateral,
        notional: ExactMoney,
        allowed: Option<&[InstrumentId]>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!self.persistence_restricted(), PERSISTENCE_UNAVAILABLE);
        anyhow::ensure!(
            self.trading_state == TradingState::Active,
            "invalid mixed runtime risk state or economics"
        );
        self.reserve_mixed_budget(account_id, instrument, at, &prior, notional, allowed)
    }

    /// Reserve submission capacity once all list members have passed their
    /// own monetary limits and the owner has staged their combined collateral.
    ///
    /// # Errors
    /// Returns an error if trading is inactive, the budget is invalid or capacity is exhausted.
    pub fn admit_mixed_runtime_list(
        &mut self,
        account: AccountId,
        at: UnixNanos,
        prior: &FuturesCollateral,
        amounts: &[(InstrumentId, ExactMoney)],
        allowed: &[InstrumentId],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!self.persistence_restricted(), PERSISTENCE_UNAVAILABLE);
        anyhow::ensure!(
            self.trading_state == TradingState::Active && !amounts.is_empty(),
            "mixed lists require active trading and at least one order"
        );
        self.validate_mixed_budget(account, at, prior, amounts, Some(allowed))?;
        anyhow::ensure!(
            self.throttler_submit.try_reserve(amounts.len()),
            "exceeded mixed submission rate"
        );
        Ok(())
    }

    /// Admit a staged reduce-only order against the original committed cycle.
    /// The caller must enforce title and collateral reservations before this call.
    ///
    /// # Errors
    /// Returns an error if it encounters halted trading, risk increases, foreign ownership,
    /// mismatched wallet state or exhausted monetary or rate limits.
    pub fn admit_mixed_runtime_reduction(
        &mut self,
        command: &SubmitOrder,
        projection: &FinancialProjection,
        at: UnixNanos,
        prior: &FuturesCollateral,
        notional: ExactMoney,
        allowed: Option<&[InstrumentId]>,
    ) -> anyhow::Result<()> {
        use nautilus_common::messages::execution::futures::FuturesCommandLane;
        anyhow::ensure!(
            !self.persistence_restricted()
                || Self::is_persistence_exit(&self.cache.borrow(), command),
            PERSISTENCE_UNAVAILABLE
        );
        anyhow::ensure!(
            self.trading_state != TradingState::Halted
                && projection.scope().environment == "backtest",
            "mixed reduction requires enabled simulated trading"
        );
        let account_id = AccountId::new_checked(&projection.scope().account)?;
        let lane = FuturesCommandLane {
            trader_id: command.trader_id,
            strategy_id: command.strategy_id,
            client_id: command.client_id,
        };
        lane.validate_reduction(command, projection)?;
        self.reserve_mixed_budget(
            account_id,
            command.instrument_id,
            at,
            prior,
            notional,
            allowed,
        )
    }

    fn reserve_mixed_budget(
        &mut self,
        account_id: AccountId,
        instrument: InstrumentId,
        at: UnixNanos,
        prior: &FuturesCollateral,
        notional: ExactMoney,
        allowed: Option<&[InstrumentId]>,
    ) -> anyhow::Result<()> {
        self.validate_mixed_budget(account_id, at, prior, &[(instrument, notional)], allowed)?;
        anyhow::ensure!(
            self.throttler_submit.try_reserve(1),
            "exceeded mixed submission rate"
        );
        Ok(())
    }

    /// Reserve modification capacity after staging a replacement against the
    /// original wallet and checking its complete new monetary notional.
    ///
    /// # Errors
    /// Returns an error if trading is inactive, economics are invalid or capacity is exhausted.
    pub fn admit_mixed_runtime_modification(
        &mut self,
        account_id: AccountId,
        instrument: InstrumentId,
        at: UnixNanos,
        prior: &FuturesCollateral,
        notional: ExactMoney,
        allowed: &[InstrumentId],
    ) -> anyhow::Result<()> {
        self.admit_mixed_runtime_modifications(
            account_id,
            instrument,
            at,
            prior,
            &[notional],
            allowed,
        )
    }

    /// Validate each replacement against the original wallet, then reserve
    /// the entire batch in the same rate window as individual modifications.
    ///
    /// # Errors
    /// Returns an error if the batch is empty, trading is inactive, economics are invalid or
    /// the rate limit is exceeded.
    pub fn admit_mixed_runtime_modifications(
        &mut self,
        account_id: AccountId,
        instrument: InstrumentId,
        at: UnixNanos,
        prior: &FuturesCollateral,
        notionals: &[ExactMoney],
        allowed: &[InstrumentId],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!self.persistence_restricted(), PERSISTENCE_UNAVAILABLE);
        anyhow::ensure!(
            self.trading_state == TradingState::Active,
            "mixed modifications require active trading"
        );
        // One instrument and one ceiling. Checking the largest replacement
        // avoids scanning the isolated account once per child.
        let largest = notionals
            .iter()
            .max_by_key(|value| value.amount_nanos)
            .ok_or_else(|| anyhow::anyhow!("empty mixed modification batch"))?;
        anyhow::ensure!(
            notionals
                .iter()
                .all(|value| value.amount_nanos > 0 && value.currency == largest.currency),
            "invalid mixed modification notionals"
        );
        self.validate_mixed_budget(
            account_id,
            at,
            prior,
            &[(instrument, *largest)],
            Some(allowed),
        )?;
        anyhow::ensure!(
            self.throttler_modify.try_reserve(notionals.len()),
            "exceeded mixed modification rate"
        );
        Ok(())
    }

    fn validate_mixed_budget(
        &self,
        account_id: AccountId,
        at: UnixNanos,
        prior: &FuturesCollateral,
        amounts: &[(InstrumentId, ExactMoney)],
        allowed: Option<&[InstrumentId]>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.clock.borrow().timestamp_ns() == at && !amounts.is_empty(),
            "invalid mixed runtime risk state or economics"
        );
        // All legs share one pre-admission wallet, including its existing reservations.
        let cache = self.cache.borrow();
        let account = cache.try_account(&account_id)?;
        let isolated = if let Some(ids) = allowed {
            cache.is_isolated_mixed_account(&account_id, ids)
        } else {
            cache
                .orders(None, None, None, Some(&account_id), None)
                .is_empty()
                && cache
                    .positions(None, None, None, Some(&account_id), None)
                    .is_empty()
        };
        anyhow::ensure!(
            account.is_margin_account() && isolated,
            "mixed explicit runtime requires exclusive margin account"
        );

        for &(instrument, notional) in amounts {
            anyhow::ensure!(
                notional.amount_nanos > 0 && allowed.is_none_or(|ids| ids.contains(&instrument)),
                "invalid mixed runtime instrument or notional"
            );

            if let Some(maximum) = self.max_notional_per_order.get(&instrument) {
                let value = Decimal::try_from_i128_with_scale(notional.amount_nanos, 9)?;
                anyhow::ensure!(
                    *maximum > Decimal::ZERO && value <= *maximum,
                    "mixed order exceeds maximum monetary notional"
                );
            }
            // Foreign notional is admitted only for an explicitly registered
            // spot instrument whose quote, settlement and wallet currencies agree.
            // Per-instrument notional ceilings are denominated in quote currency.
            if notional.currency != prior.cash.currency {
                anyhow::ensure!(
                    allowed.is_some()
                        && cache
                            .instrument(&instrument)
                            .is_some_and(|definition| definition.instrument_class()
                                == InstrumentClass::Spot
                                && definition.quote_currency() == notional.currency
                                && definition.settlement_currency() == notional.currency)
                        && account.balance(Some(notional.currency)).is_some(),
                    "foreign mixed notional requires registered spot and native wallet"
                );
            }
        }
        let native = account
            .balance(Some(prior.cash.currency))
            .ok_or_else(|| anyhow::anyhow!("missing mixed wallet"))?;
        let total = Decimal::try_from_i128_with_scale(prior.cash.amount_nanos, 9)?;
        let locked = Decimal::try_from_i128_with_scale(
            prior
                .required
                .amount_nanos
                .min(prior.cash.amount_nanos)
                .max(0),
            9,
        )?;
        anyhow::ensure!(
            native.total.as_decimal() == total && native.locked.as_decimal() == locked,
            "native mixed wallet diverges from reservation owner"
        );
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep ordered, fail-closed checks together on the native submission path"
    )]
    fn handle_submit_order(&mut self, command: SubmitOrder) {
        if self
            .cache
            .borrow()
            .is_order_closed(&command.client_order_id)
        {
            return;
        }

        if let Some(route) = self
            .mixed_submit_routes
            .get(&command.instrument_id)
            .cloned()
        {
            if let Err(e) = route(self, std::slice::from_ref(&command)) {
                self.deny_command(
                    TradingCommand::SubmitOrder(command),
                    &format!("Mixed admission failed: {e:#}"),
                );
            }
            return;
        }

        if let Some(route) = self
            .futures_submit_routes
            .get(&command.instrument_id)
            .cloned()
        {
            if let Err(e) = route(self, &command) {
                self.deny_command(
                    TradingCommand::SubmitOrder(command),
                    &format!("Futures admission failed: {e:#}"),
                );
            }
            return;
        }

        if self.is_bond_instrument(command.instrument_id) {
            if let Some(route) = self
                .bond_submit_routes
                .get(&command.instrument_id)
                .cloned()
                .or_else(|| {
                    self.reported_bond_route(command.instrument_id, command.client_id)
                        .ok()?
                        .submit
                        .clone()
                })
            {
                if let Err(e) = route(self, &command) {
                    self.deny_command(
                        TradingCommand::SubmitOrder(command),
                        &format!("Bond admission failed: {e:#}"),
                    );
                }
                return;
            }
            self.deny_command(
                TradingCommand::SubmitOrder(command),
                "Bond order requires explicit dated financial routing",
            );
            return;
        }

        if self.config.bypass {
            Self::send_to_execution(TradingCommand::SubmitOrder(command));
            return;
        }

        let order = {
            let cache = self.cache.borrow();
            let Some(order) = cache.order(&command.client_order_id) else {
                log::error!(
                    "Cannot handle submit order: order not found in cache for {}",
                    command.client_order_id
                );
                return;
            };
            order.clone()
        };

        if let Some(position_id) = command.position_id
            && order.is_reduce_only()
        {
            let position_exists = {
                let cache = self.cache.borrow();
                cache
                    .position(&position_id)
                    .map(|pos| (pos.side, pos.quantity))
            };

            if let Some((pos_side, pos_quantity)) = position_exists {
                if !order.would_reduce_only(pos_side, pos_quantity) {
                    self.deny_command(
                        TradingCommand::SubmitOrder(command),
                        &OrderDeniedReason::ReduceOnlyWouldIncreasePosition { position_id }
                            .to_string(),
                    );
                    return; // Denied
                }
            } else {
                self.deny_command(
                    TradingCommand::SubmitOrder(command),
                    &OrderDeniedReason::PositionNotFound { position_id }.to_string(),
                );
                return;
            }
        }

        let instrument_exists = {
            let cache = self.cache.borrow();
            cache.instrument(&command.instrument_id).cloned()
        };

        let Some(instrument) = instrument_exists else {
            self.deny_command(
                TradingCommand::SubmitOrder(command.clone()),
                &OrderDeniedReason::InstrumentNotFound {
                    instrument_id: command.instrument_id,
                }
                .to_string(),
            );
            return; // Denied
        };

        let full_position_exit = self.is_full_position_exit(&command, &instrument, &order);

        if !self.check_order(
            &instrument,
            &order,
            full_position_exit,
            Some(command.command_id),
        ) {
            return; // Denied
        }

        let Some(reservations) = self.check_orders_risk(
            &instrument,
            &[order],
            full_position_exit,
            RiskCheck::Submit(command.command_id),
            command.client_id,
        ) else {
            return; // Denied
        };

        self.execution_gateway(TradingCommand::SubmitOrder(command), reservations);
    }

    fn is_full_position_exit(
        &self,
        command: &SubmitOrder,
        instrument: &InstrumentAny,
        order: &OrderAny,
    ) -> bool {
        if !self
            .config
            .full_position_exit_venues
            .contains(&instrument.id().venue)
        {
            return false;
        }

        if !Self::has_full_position_exit_intent(command) {
            return false;
        }

        if command.instrument_id != order.instrument_id() {
            return false;
        }

        if !Self::is_full_position_exit_instrument(instrument)
            || !Self::is_full_position_exit_order(order)
        {
            return false;
        }

        self.reduces_identified_open_position(command, order)
    }

    fn has_full_position_exit_intent(command: &SubmitOrder) -> bool {
        command
            .params
            .as_ref()
            .and_then(|params| params.get_bool(PARAMS_CLOSE_POSITION))
            .unwrap_or(false)
    }

    fn is_full_position_exit_instrument(instrument: &InstrumentAny) -> bool {
        match instrument {
            InstrumentAny::CryptoFuture(_) | InstrumentAny::CryptoPerpetual(_) => true,
            InstrumentAny::PerpetualContract(_) => !instrument.is_inverse(),
            _ => false,
        }
    }

    fn is_full_position_exit_order(order: &OrderAny) -> bool {
        matches!(
            order.order_type(),
            OrderType::StopMarket | OrderType::MarketIfTouched
        ) && order.trigger_price().is_some()
            && order.is_reduce_only()
            && order.quantity().is_positive()
    }

    fn persistence_restricted(&self) -> bool {
        self.config.require_healthy_persistence
            && self.cache.borrow().persistence_healthy() != Some(true)
    }

    /// Checks the current writer and position before admitting or dispatching exposure.
    ///
    /// Pass the single submission for exit validation, or `None` for lists and amendments.
    /// The kernel installs this check only when persistence protection is enabled.
    /// Reading the cache directly also works during synchronous risk dispatch.
    #[must_use]
    pub fn persistence_denial(
        cache: &Cache,
        submission: Option<&SubmitOrder>,
    ) -> Option<&'static str> {
        (cache.persistence_healthy() != Some(true)
            && !submission.is_some_and(|submit| Self::is_persistence_exit(cache, submit)))
        .then_some(PERSISTENCE_UNAVAILABLE)
    }

    fn is_persistence_exit(cache: &Cache, command: &SubmitOrder) -> bool {
        cache
            .order(&command.client_order_id)
            .is_some_and(|order| Self::is_reducing_submission(cache, command, &order))
    }

    fn matches_submission(command: &SubmitOrder, order: &OrderAny) -> bool {
        // The emulator preserves the original stop as the first event but
        // sends the market or limit order created on release.
        if order.status() == OrderStatus::Released {
            OrderInitialized::from(order) == command.order_init
        } else {
            order.init_event() == &command.order_init
        }
    }

    fn is_reducing_submission(cache: &Cache, command: &SubmitOrder, order: &OrderAny) -> bool {
        // Both restricted modes must authorize the actual outgoing command.
        // A cached reduce-only flag alone cannot establish what will be sent.
        Self::matches_submission(command, order)
            && order.trader_id() == command.trader_id
            && order.strategy_id() == command.strategy_id
            && order.exec_algorithm_id() == command.exec_algorithm_id
            && !order.is_quote_quantity()
            && order.is_reduce_only()
            && order.quantity().is_positive()
            && command.instrument_id == order.instrument_id()
            && Self::identified_open_position(cache, command, order).is_some_and(
                |(side, quantity)| {
                    order.would_reduce_only(side, quantity) && order.quantity() <= quantity
                },
            )
    }

    fn reduces_identified_open_position(&self, command: &SubmitOrder, order: &OrderAny) -> bool {
        Self::identified_open_position(&self.cache.borrow(), command, order)
            .is_some_and(|(side, quantity)| order.would_reduce_only(side, quantity))
    }

    fn identified_open_position(
        cache: &Cache,
        command: &SubmitOrder,
        order: &OrderAny,
    ) -> Option<(PositionSide, Quantity)> {
        let position_id = command.position_id?;
        let account_id =
            Self::order_account_id(cache, order, command.client_id, command.instrument_id.venue);

        let position = {
            if cache.position_id(&order.client_order_id()).copied() != Some(position_id) {
                return None;
            }

            if let Some(retained) = cache.client_id(&order.client_order_id()) {
                let routed = command
                    .client_id
                    .as_ref()
                    .or_else(|| cache.client_id_for_venue(&command.instrument_id.venue));

                if routed != Some(retained) {
                    return None;
                }
            }

            cache
                .position(&position_id)
                .filter(|position| {
                    account_id == Some(position.account_id)
                        && position.trader_id == order.trader_id()
                        && position.strategy_id == order.strategy_id()
                })
                .map(|position| {
                    (
                        position.is_open(),
                        position.instrument_id,
                        position.side,
                        position.quantity,
                    )
                })
        };
        let (is_open, position_instrument_id, position_side, position_quantity) = position?;

        (is_open
            && position_instrument_id == order.instrument_id()
            && matches!(
                (order.order_side(), position_side),
                (OrderSide::Buy, PositionSide::Short) | (OrderSide::Sell, PositionSide::Long)
            ))
        .then_some((position_side, position_quantity))
    }

    fn dated_list_commands(
        &self,
        command: &SubmitOrderList,
        mixed: Option<&MixedSubmissionsRoute>,
    ) -> anyhow::Result<Vec<SubmitOrder>> {
        let list = &command.order_list;
        list.validate()?;
        let cache = self.cache.try_borrow()?;
        let stored = cache.try_order_list(&list.id)?;
        anyhow::ensure!(
            list.len() == command.order_inits.len()
                && list.instrument_id == command.instrument_id
                && list.strategy_id == command.strategy_id
                && stored.instrument_id == list.instrument_id
                && stored.strategy_id == list.strategy_id
                && stored.ts_init == list.ts_init
                && stored.client_order_ids == list.client_order_ids
                && list.ts_init == command.ts_init
                && command.order_inits[0].instrument_id == list.instrument_id
                && command.params.is_none()
                && command.exec_algorithm_id.is_none(),
            "dated order list differs from cache or has unsupported routing"
        );
        let mut orders = Vec::with_capacity(list.len());

        for (id, init) in list.client_order_ids.iter().zip(&command.order_inits) {
            let cached = cache.try_order_owned(id)?;
            anyhow::ensure!(
                init.client_order_id == *id
                    && init.instrument_id.venue == list.instrument_id.venue
                    && init.trader_id == command.trader_id
                    && init.strategy_id == command.strategy_id
                    && init.order_list_id == Some(list.id)
                    && init.contingency_type.is_none()
                    && init.linked_order_ids.as_ref().is_none_or(Vec::is_empty)
                    && init.parent_order_id.is_none()
                    && init.emulation_trigger.is_none()
                    && init.exec_algorithm_id.is_none()
                    && !init.reduce_only
                    && cached.init_event() == init
                    && cached.status() == OrderStatus::Initialized
                    && cache.client_id(id).copied() == command.client_id
                    && cache.position_id(id).copied() == command.position_id
                    && (command.position_id.is_none() || init.instrument_id == list.instrument_id)
                    && match mixed {
                        Some(route) => self
                            .mixed_submit_routes
                            .get(&init.instrument_id)
                            .is_some_and(|owner| Rc::ptr_eq(owner, route)),
                        None => init.instrument_id == list.instrument_id,
                    },
                "dated list requires independent orders with the same account owner"
            );
            let child = SubmitOrder::new(
                command.trader_id,
                command.client_id,
                command.strategy_id,
                init.instrument_id,
                *id,
                init.clone(),
                None,
                command.position_id,
                None,
                UUID4::new(),
                command.ts_init,
                command.correlation_id,
                Some(command.command_id),
            );
            orders.push(child);
        }
        Ok(orders)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep the native list admission checks and atomic decision together"
    )]
    fn handle_submit_order_list(&mut self, command: SubmitOrderList) {
        if let Some(route) = self.bond_list_routes.get(&command.instrument_id).cloned() {
            if let Err(e) = route(self, &command) {
                self.deny_command(
                    TradingCommand::SubmitOrderList(command),
                    &format!("Bond list admission failed: {e:#}"),
                );
            }
            return;
        }

        if let Some(route) = self
            .mixed_submit_routes
            .get(&command.instrument_id)
            .cloned()
        {
            if let Err(e) = self
                .dated_list_commands(&command, Some(&route))
                .and_then(|orders| route(self, &orders))
            {
                self.deny_command(
                    TradingCommand::SubmitOrderList(command),
                    &format!("Mixed list admission failed: {e:#}"),
                );
            }
            return;
        }

        if self
            .reported_bond_routes
            .contains_key(&command.instrument_id)
        {
            if let Err(e) = self.admit_reported_bond_list(&command) {
                self.deny_command(
                    TradingCommand::SubmitOrderList(command),
                    &format!("Bond list admission failed: {e:#}"),
                );
            } else {
                Self::send_to_execution(TradingCommand::SubmitOrderList(command));
            }
            return;
        }

        let contains_bond = self.is_dated_instrument(command.instrument_id)
            || command
                .order_inits
                .iter()
                .any(|init| self.is_dated_instrument(init.instrument_id))
            || {
                let cache = self.cache.borrow();
                command.order_list.client_order_ids.iter().any(|id| {
                    cache.order(id).is_some_and(|order| {
                        cache
                            .instrument(&order.instrument_id())
                            .is_some_and(|instrument| {
                                instrument.instrument_class() == InstrumentClass::Bond
                                    || self.has_mixed_submit_route(order.instrument_id())
                                    || self.has_futures_submit_route(order.instrument_id())
                            })
                    })
                })
            };

        if contains_bond {
            self.deny_command(
                TradingCommand::SubmitOrderList(command),
                "Bond order lists require explicit dated financial routing",
            );
            return;
        }

        if self.config.bypass {
            Self::send_to_execution(TradingCommand::SubmitOrderList(command));
            return;
        }

        let orders: Vec<OrderAny> = self
            .cache
            .borrow()
            .orders_for_ids(&command.order_list.client_order_ids, &command);

        if orders.len() != command.order_list.client_order_ids.len() {
            self.deny_order_list(
                &orders,
                &OrderDeniedReason::OrderListIncomplete {
                    order_list_id: command.order_list.id,
                }
                .to_string(),
                Some(command.command_id),
            );
            return; // Denied
        }

        // Resolve every leg before the account-level cumulative check.
        // See docs/concepts/orders/advanced.md (Mixed-instrument caveats).
        let mut instruments: AHashMap<InstrumentId, InstrumentAny> = AHashMap::new();

        for order in &orders {
            let instrument_id = order.instrument_id();
            if instruments.contains_key(&instrument_id) {
                continue;
            }
            let resolved = self.cache.borrow().instrument(&instrument_id).cloned();
            let Some(instrument) = resolved else {
                self.deny_command(
                    TradingCommand::SubmitOrderList(command),
                    &OrderDeniedReason::InstrumentNotFound { instrument_id }.to_string(),
                );
                return; // Denied
            };
            instruments.insert(instrument_id, instrument);
        }

        for (index, order) in orders.iter().enumerate() {
            let Some(instrument) = instruments.get(&order.instrument_id()) else {
                self.deny_order(
                    order,
                    &OrderDeniedReason::InstrumentNotFound {
                        instrument_id: order.instrument_id(),
                    }
                    .to_string(),
                    Some(command.command_id),
                );
                return; // Denied
            };

            if !self.check_order(instrument, order, false, Some(command.command_id)) {
                let reason = OrderDeniedReason::OrderListDenied {
                    order_list_id: command.order_list.id,
                }
                .to_string();

                self.deny_order_list(&orders[..index], &reason, Some(command.command_id));
                self.deny_order_list(&orders[index + 1..], &reason, Some(command.command_id));
                return; // Denied
            }
        }

        let representative = if let Some(instrument) = instruments.get(&command.instrument_id) {
            instrument.clone()
        } else {
            self.deny_order_list(
                &orders,
                &OrderDeniedReason::InstrumentNotFound {
                    instrument_id: command.instrument_id,
                }
                .to_string(),
                Some(command.command_id),
            );
            return; // Denied
        };

        let Some(reservations) = self.check_orders_risk(
            &representative,
            &orders,
            false,
            RiskCheck::Submit(command.command_id),
            command.client_id,
        ) else {
            self.deny_order_list(
                &orders,
                &OrderDeniedReason::OrderListDenied {
                    order_list_id: command.order_list.id,
                }
                .to_string(),
                Some(command.command_id),
            );
            return; // Denied
        };

        self.execution_gateway(TradingCommand::SubmitOrderList(command), reservations);
    }

    fn handle_modify_order(&mut self, command: ModifyOrder) {
        if self
            .reported_bond_routes
            .contains_key(&command.instrument_id)
        {
            if self.validate_reported_bond_modify(&command) {
                Self::send_to_execution(TradingCommand::ModifyOrder(command));
            }
            return;
        }

        if let Some(route) = self
            .dated_modify_routes
            .get(&command.instrument_id)
            .cloned()
        {
            if self.validate_modify_order(&command)
                && let Err(e) = route(self, std::slice::from_ref(&command))
            {
                let order = Self::get_existing_order(&self.cache, &command);
                self.deny_modify_order(
                    order.as_ref(),
                    &command,
                    &format!(
                        "{} modification failed: {e:#}",
                        if self.bond_submit_routes.contains_key(&command.instrument_id) {
                            "Bond"
                        } else {
                            "Mixed"
                        }
                    ),
                );
            }
            return;
        }

        if self.is_dated_instrument(command.instrument_id) {
            let order = Self::get_existing_order(&self.cache, &command);
            self.deny_modify_order(
                order.as_ref(),
                &command,
                "Bond modify requires cancel and new order",
            );
            return;
        }

        if self.config.bypass {
            Self::send_to_execution(TradingCommand::ModifyOrder(command));
            return;
        }

        if !self.validate_modify_order(&command)
            || !self.check_modify_orders_risk(std::slice::from_ref(&command), command.client_id)
        {
            return;
        }

        self.throttler_modify.send(command);
    }

    fn handle_dated_modifications(
        &mut self,
        command: &BatchModifyOrders,
        route: &MixedModificationsRoute,
    ) {
        let mut ids = AHashSet::new();
        let mut commands = AHashSet::new();
        let valid = !command.modifies.is_empty()
            && command.params.is_none()
            && command.modifies.iter().all(|change| {
                change.instrument_id == command.instrument_id
                    && change.trader_id == command.trader_id
                    && change.strategy_id == command.strategy_id
                    && change.client_id == command.client_id
                    && change.ts_init == command.ts_init
                    && change.params.is_none()
                    && ids.insert(change.client_order_id)
                    && commands.insert(change.command_id)
            });
        let reason = if valid {
            if !self.validate_batch_modify_orders(command) {
                return;
            }
            let Err(e) = route(self, &command.modifies) else {
                return;
            };
            let kind = if self.bond_submit_routes.contains_key(&command.instrument_id) {
                "Bond"
            } else {
                "Mixed"
            };
            format!("{kind} batch modification failed: {e:#}")
        } else {
            "Invalid dated modification batch".to_string()
        };

        for change in &command.modifies {
            let order = Self::get_existing_order(&self.cache, change);
            self.deny_modify_order(order.as_ref(), change, &reason);
        }
    }

    fn handle_batch_modify_orders(&mut self, command: BatchModifyOrders) {
        if self
            .reported_bond_routes
            .contains_key(&command.instrument_id)
        {
            let mut ids = AHashSet::new();
            let mut requests = AHashSet::new();
            requests.insert(command.command_id);
            let valid = !command.modifies.is_empty()
                && command.params.is_none()
                && command.modifies.iter().all(|change| {
                    command.instrument_id == change.instrument_id
                        && command.client_id == change.client_id
                        && command.strategy_id == change.strategy_id
                        && command.trader_id == change.trader_id
                        && command.ts_init == change.ts_init
                        && ids.insert(change.client_order_id)
                        && requests.insert(change.command_id)
                });
            let reason = if valid {
                if !self.validate_batch_modify_orders(&command) {
                    return;
                }
                let Err(e) = self.admit_reported_bond_modifications(&command.modifies) else {
                    Self::send_to_execution(TradingCommand::ModifyOrders(command));
                    return;
                };
                format!("Reported bond modification failed: {e:#}")
            } else {
                "Invalid reported bond replacement batch".to_string()
            };

            for change in &command.modifies {
                let order = Self::get_existing_order(&self.cache, change);
                self.deny_modify_order(order.as_ref(), change, &reason);
            }
            return;
        }

        if let Some(route) = self
            .dated_modify_routes
            .get(&command.instrument_id)
            .cloned()
        {
            self.handle_dated_modifications(&command, &route);
            return;
        }

        if command
            .modifies
            .iter()
            .any(|modify| self.is_dated_instrument(modify.instrument_id))
        {
            for modify in &command.modifies {
                let order = Self::get_existing_order(&self.cache, modify);
                self.deny_modify_order(order.as_ref(), modify, "Bond batch modify unsupported");
            }
            return;
        }

        if self.config.bypass {
            Self::send_to_execution(TradingCommand::ModifyOrders(command));
            return;
        }

        if command.modifies.is_empty() {
            log::warn!("Cannot handle BatchModifyOrders: no modify commands");
            return;
        }

        if !self.validate_batch_modify_orders(&command) {
            return;
        }

        if !self.check_modify_orders_risk(&command.modifies, command.client_id) {
            return;
        }

        if !self.throttler_modify.try_reserve(command.modifies.len()) {
            let reason = "Exceeded MAX_ORDER_MODIFY_RATE";

            for modify in &command.modifies {
                let Some(order) = Self::get_existing_order(&self.cache, modify) else {
                    continue;
                };

                self.deny_modify_order(Some(&order), modify, reason);
            }

            return;
        }

        Self::send_to_execution(TradingCommand::ModifyOrders(command));
    }

    fn validate_batch_modify_orders(&self, command: &BatchModifyOrders) -> bool {
        let mut denied_command_ids = Vec::new();
        let mut valid = true;

        for modify in &command.modifies {
            if !self.validate_batch_modify_order(command, modify) {
                denied_command_ids.push(modify.command_id);
                valid = false;
            }
        }

        if !valid {
            let reason = "BatchModifyOrders rejected because one or more child modifications failed validation";

            for modify in &command.modifies {
                if denied_command_ids.contains(&modify.command_id) {
                    continue;
                }

                let Some(order) = Self::get_existing_order(&self.cache, modify) else {
                    continue;
                };

                self.deny_modify_order(Some(&order), modify, reason);
            }

            return false;
        }

        true
    }

    fn validate_batch_modify_order(
        &self,
        command: &BatchModifyOrders,
        modify: &ModifyOrder,
    ) -> bool {
        if modify.instrument_id != command.instrument_id {
            let order = self
                .cache
                .borrow()
                .order(&modify.client_order_id)
                .map(|order| order.clone());

            if let Some(order) = order {
                self.deny_modify_order(
                    Some(&order),
                    modify,
                    &format!(
                        "BatchModifyOrders instrument {} does not match child instrument {}",
                        command.instrument_id, modify.instrument_id
                    ),
                );
            }

            return false;
        }

        self.validate_modify_order(modify)
    }

    fn modify_quantity_rejection(
        &self,
        instrument: &InstrumentAny,
        order: &OrderAny,
        command: &ModifyOrder,
    ) -> Option<String> {
        let reason = Self::check_quantity(
            instrument,
            command.quantity,
            order.is_quote_quantity(),
            false,
        )
        .or_else(|| {
            instrument.amendment_lot_rejection(
                command.quantity.unwrap_or(order.quantity()),
                order.is_quote_quantity(),
                order.filled_qty(),
                order.non_reopened_voided_qty(),
            )
        });

        reason.map(|reason| {
            // Preserve the mixed route's replacement diagnostic when the lot
            // check rejects a fully consumed quantity before dispatch.
            if self.has_mixed_submit_route(command.instrument_id)
                && self
                    .dated_modify_routes
                    .contains_key(&command.instrument_id)
                && order.filled_qty().is_positive()
                && command
                    .quantity
                    .is_some_and(|total| total <= order.filled_qty())
            {
                "Mixed modification failed: mixed replacement must exceed already filled quantity"
                    .to_string()
            } else {
                reason.to_string()
            }
        })
    }

    fn validate_modify_order(&self, command: &ModifyOrder) -> bool {
        let order_exists = {
            let cache = self.cache.borrow();
            cache.order(&command.client_order_id).map(|o| o.clone())
        };

        let Some(order) = order_exists else {
            log::error!(
                "ModifyOrder DENIED: Order with command.client_order_id: {} not found",
                command.client_order_id
            );
            self.deny_modify_order(None, command, "Order not found in cache");
            return false;
        };

        if order.is_closed() {
            self.deny_modify_order(
                Some(&order),
                command,
                &format!(
                    "Order with command.client_order_id: {} already closed",
                    command.client_order_id
                ),
            );
            return false;
        } else if order.status() == OrderStatus::PendingCancel {
            self.deny_modify_order(
                Some(&order),
                command,
                &format!(
                    "Order with command.client_order_id: {} is already pending cancel",
                    command.client_order_id
                ),
            );
            return false;
        }

        let maybe_instrument = {
            let cache = self.cache.borrow();
            cache.instrument(&command.instrument_id).cloned()
        };

        let Some(instrument) = maybe_instrument else {
            self.deny_modify_order(
                Some(&order),
                command,
                &format!("no instrument found for {:?}", command.instrument_id),
            );
            return false;
        };

        // Recheck retained fields against the current listing when a venue
        // enforces a price grid, even for quantity-only amendments.
        let recheck = instrument.id().venue.as_str() == "MOEX";
        let price = command.price.or_else(|| order.price().filter(|_| recheck));
        let trigger = command
            .trigger_price
            .or_else(|| order.trigger_price().filter(|_| recheck));

        for (value, field) in [
            (price, OrderPriceField::Price),
            (trigger, OrderPriceField::TriggerPrice),
        ] {
            if let Some(reason) = Self::check_price(&instrument, value, field) {
                self.deny_modify_order(Some(&order), command, &reason.to_string());
                return false;
            }
        }

        if let Some(reason) = self.modify_quantity_rejection(&instrument, &order, command) {
            self.deny_modify_order(Some(&order), command, &reason);
            return false;
        }

        let state_reason = match self.trading_state {
            TradingState::Halted => Some(OrderDeniedReason::TradingHalted.to_string()),
            // The calculated bond route rechecks the reservation and its
            // original position before it commits a change.
            TradingState::Reducing
                if self.bond_submit_routes.contains_key(&command.instrument_id)
                    && self
                        .dated_modify_routes
                        .contains_key(&command.instrument_id)
                    && !self
                        .reported_bond_routes
                        .contains_key(&command.instrument_id)
                    && Self::is_bond_exit_change(command, &order) =>
            {
                None
            }
            TradingState::Reducing => Some(
                OrderDeniedReason::TradingStateReducing {
                    order_side: order.order_side(),
                    instrument_id: instrument.id(),
                }
                .to_string(),
            ),
            TradingState::Active => None,
        };

        if let Some(reason) = state_reason {
            self.deny_modify_order(Some(&order), command, &reason);
            return false;
        }

        true
    }

    fn check_modify_orders_risk(
        &self,
        commands: &[ModifyOrder],
        client_id: Option<ClientId>,
    ) -> bool {
        let mut originals = Vec::with_capacity(commands.len());
        let mut orders = Vec::with_capacity(commands.len());
        let cache = self.cache.borrow();
        for command in commands {
            let Some(order) = cache.order(&command.client_order_id) else {
                return false;
            };

            originals.push(order.clone());
            let mut projected = order.clone();

            // Project values without applying a venue event or changing the cached order
            projected.update(&OrderUpdated::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                command.quantity.unwrap_or(order.quantity()),
                command.command_id,
                command.ts_init,
                command.ts_init,
                false,
                order.venue_order_id(),
                order.account_id(),
                command.price.filter(|_| {
                    LIMIT_ORDER_TYPES.contains(&order.order_type())
                        || order.order_type() == OrderType::MarketToLimit
                }),
                command.trigger_price.filter(|_| {
                    STOP_ORDER_TYPES.contains(&order.order_type())
                        || matches!(
                            order.order_type(),
                            OrderType::TrailingStopMarket | OrderType::TrailingStopLimit
                        )
                }),
                None,
                order.is_quote_quantity(),
                None,
            ));

            orders.push(projected);
        }

        let instrument = cache.instrument(&commands[0].instrument_id).cloned();
        drop(cache);
        let check = RiskCheck::Modify(&originals, commands);

        let Some(instrument) = instrument else {
            return false;
        };

        self.check_orders_risk(&instrument, &orders, false, check, client_id)
            .is_some()
    }

    fn check_order(
        &self,
        instrument: &InstrumentAny,
        order: &OrderAny,
        full_position_exit: bool,
        causation_id: Option<UUID4>,
    ) -> bool {
        if instrument.instrument_class() == InstrumentClass::Bond {
            self.deny_order(
                order,
                "Bond order requires dated settlement economics",
                causation_id,
            );
            return false;
        }

        if !self.check_order_price(instrument, order, causation_id)
            || !self.check_order_quantity(instrument, order, full_position_exit, causation_id)
        {
            return false; // Denied
        }

        if order.time_in_force() == TimeInForce::Gtd {
            let Some(expire_time) = order.expire_time() else {
                self.deny_order(
                    order,
                    &OrderDeniedReason::MissingExpireTime.to_string(),
                    causation_id,
                );
                return false; // Denied
            };

            if expire_time <= self.clock.borrow().timestamp_ns() {
                self.deny_order(
                    order,
                    &OrderDeniedReason::ExpireTimeInPast {
                        expire_time: expire_time.to_rfc3339(),
                    }
                    .to_string(),
                    causation_id,
                );
                return false; // Denied
            }
        }

        true
    }

    fn check_order_price(
        &self,
        instrument: &InstrumentAny,
        order: &OrderAny,
        causation_id: Option<UUID4>,
    ) -> bool {
        if order.price().is_some() {
            let reason = Self::check_price(instrument, order.price(), OrderPriceField::Price);
            if let Some(reason) = reason {
                self.deny_order(order, &reason.to_string(), causation_id);
                return false; // Denied
            }
        }

        if order.trigger_price().is_some() {
            let reason = Self::check_price(
                instrument,
                order.trigger_price(),
                OrderPriceField::TriggerPrice,
            );

            if let Some(reason) = reason {
                self.deny_order(order, &reason.to_string(), causation_id);
                return false; // Denied
            }
        }

        true
    }

    fn check_order_quantity(
        &self,
        instrument: &InstrumentAny,
        order: &OrderAny,
        full_position_exit: bool,
        causation_id: Option<UUID4>,
    ) -> bool {
        let reason = Self::check_quantity(
            instrument,
            Some(order.quantity()),
            order.is_quote_quantity(),
            full_position_exit,
        );

        if let Some(reason) = reason {
            self.deny_order(order, &reason.to_string(), causation_id);
            return false; // Denied
        }

        true
    }

    fn check_orders_risk(
        &self,
        instrument: &InstrumentAny,
        orders: &[OrderAny],
        full_position_exit: bool,
        check: RiskCheck<'_>,
        client_id: Option<ClientId>,
    ) -> Option<Vec<Reservation>> {
        let venue = instrument.id().venue;
        let mut orders_by_account: AHashMap<Option<AccountId>, Vec<&OrderAny>> = AHashMap::new();
        for order in orders {
            orders_by_account
                .entry(Self::order_account_id(
                    &self.cache.borrow(),
                    order,
                    client_id,
                    venue,
                ))
                .or_default()
                .push(order);
        }

        let mut reservations = Vec::new();

        for (account_id, account_orders) in &orders_by_account {
            reservations.extend(self.check_orders_risk_for_account(
                instrument,
                account_orders,
                *account_id,
                client_id,
                full_position_exit,
                check,
            )?);
        }

        Some(reservations)
    }

    // Holds the free balance of orders sent for execution until their account reflects them,
    // replacing any earlier reservation of a re-checked order
    fn record_reservations(&mut self, reservations: Vec<Reservation>) {
        self.reservations.retain(|held| {
            reservations
                .iter()
                .all(|reservation| reservation.client_order_id != held.client_order_id)
        });
        self.reservations.extend(reservations);
    }

    fn release_reservations(&mut self) {
        if self.reservations.is_empty() {
            return;
        }

        let cache = self.cache.borrow();
        let mut previous_id = None;
        let mut previous_order = None;
        self.reservations.retain(|reservation| {
            if previous_id != Some(reservation.client_order_id) {
                previous_id = Some(reservation.client_order_id);
                previous_order = cache.order_ref(&reservation.client_order_id);
            }

            previous_order
                .as_ref()
                .is_some_and(|order| !reservation.is_released(order))
        });
    }

    // Orders under check are valued again, so their own reservations are excluded
    fn unreflected_reservations<'a>(
        &'a self,
        account_id: AccountId,
        orders: &'a [&OrderAny],
    ) -> impl Iterator<Item = Money> + 'a {
        self.reservations
            .iter()
            .filter(move |reservation| {
                reservation.account_id == account_id
                    && orders
                        .iter()
                        .all(|order| order.client_order_id() != reservation.client_order_id)
            })
            .filter_map(|reservation| match reservation.exposure {
                ReservedExposure::Balance(amount) => Some(amount),
                ReservedExposure::Position { .. } => None,
            })
    }

    // An order without an assigned account uses the account of the client that command routing
    // selects: a registered command client, else the venue route or default client. An external
    // client, or a command no registered client handles, uses the single account issued under the
    // venue.
    fn order_account_id(
        cache: &Cache,
        order: &OrderAny,
        client_id: Option<ClientId>,
        venue: Venue,
    ) -> Option<AccountId> {
        if let Some(account_id) = order.account_id() {
            return Some(account_id);
        }

        let routed_account_id = || {
            cache
                .client_id_for_venue(&venue)
                .and_then(|client_id| cache.account_id_for_client(client_id))
        };

        let account_id = match client_id {
            Some(client_id) if cache.is_external_exec_client(&client_id) => None,
            Some(client_id) => cache
                .account_id_for_client(&client_id)
                .or_else(routed_account_id),
            None => routed_account_id(),
        };

        account_id.or_else(|| cache.account_id(&venue)).copied()
    }

    // MOEX derivatives execute as ordinary broker orders. Independent exits
    // must share the same position even before the first acceptance arrives.
    fn check_moex_derivative_exits(
        &self,
        account: AccountId,
        orders: &[&OrderAny],
        check: RiskCheck<'_>,
    ) -> anyhow::Result<()> {
        let cache = self.cache.borrow();
        let mut remaining = AHashMap::new();

        for order in orders {
            let instrument = order.instrument_id();
            if instrument.venue.as_str() != "MOEX"
                || !order.is_reduce_only()
                || order.is_contingency()
                || order.is_child_order()
                || !matches!(
                    cache.instrument(&instrument),
                    Some(InstrumentAny::FuturesContract(_) | InstrumentAny::OptionContract(_))
                )
            {
                continue;
            }

            let id = order.client_order_id();
            let required_client = cache
                .client_id(&id)
                .or_else(|| cache.client_id_for_venue(&instrument.venue))
                .copied()
                .filter(|client| cache.requires_netting_reduction_target(*client));
            let Some(target) = cache.position_id(&id) else {
                // Untargeted reductions on venues with native reduce-only
                // support retain the matching engine's execution-time cap.
                anyhow::ensure!(required_client.is_none(), "missing derivative exit target");
                continue;
            };
            let position = cache
                .position(target)
                .context("missing derivative position")?;
            anyhow::ensure!(
                position.account_id == account
                    && position.instrument_id == instrument
                    && position.strategy_id == order.strategy_id()
                    && position.trader_id == order.trader_id()
                    && position.is_opposite_side(order.order_side())
                    && order.position_id().is_none_or(|value| value == *target)
                    && !order.is_quote_quantity(),
                "derivative exit does not reduce its owned position"
            );

            // Explicit targets bypass Strategy's target inference. Recheck the
            // opening route here, including after a client is re-registered.
            if let Some(client) = required_client {
                let strategy = order.strategy_id();
                anyhow::ensure!(
                    !strategy.is_external()
                        && cache.resolve_oms_type(strategy, Some(client)) == OmsType::Netting
                        && *target
                            == nautilus_common::cache::netting_position_id(instrument, strategy)
                        && cache.account_id_for_client(&client) == Some(&account)
                        && cache.client_id(&position.opening_order_id) == Some(&client),
                    "derivative exit requires the original NETTING route"
                );
            }

            let available = remaining.entry(*target).or_insert_with(|| {
                let mut free = position.quantity.raw();

                for peer in cache.orders_for_position(target) {
                    let peer_id = peer.client_order_id();
                    if !peer.is_reduce_only()
                        || peer.is_closed()
                        || peer.order_side() != order.order_side()
                        || orders
                            .iter()
                            .any(|candidate| candidate.client_order_id() == peer_id)
                    {
                        continue;
                    }
                    // PendingUpdate has no revised quantity. Wait for the
                    // broker before sharing this position with another exit.
                    if peer.has_pending_update_command() {
                        return 0;
                    }
                    // A peer may have all three forms of evidence. Count it once.
                    if peer.is_open()
                        || peer.is_inflight()
                        || cache.is_order_dispatched(&peer_id)
                        || self.reservations.iter().any(|reservation| {
                            reservation.account_id == account
                                && reservation.client_order_id == peer_id
                                && matches!(reservation.exposure, ReservedExposure::Position { .. })
                        })
                    {
                        free = free.saturating_sub(peer.leaves_qty().raw());
                    }
                }
                free
            });
            let mut required = order.leaves_qty().raw();

            if orders.len() > 1
                && let Some(original) = check.original(order)
            {
                // A sibling cannot spend a pending size reduction.
                required = required.max(original.leaves_qty().raw());
            }
            *available = available
                .checked_sub(required)
                .context("combined derivative exits exceed the remaining position")?;
        }
        Ok(())
    }

    fn check_orders_risk_for_account(
        &self,
        instrument: &InstrumentAny,
        orders: &[&OrderAny],
        account_id: Option<AccountId>,
        client_id: Option<ClientId>,
        full_position_exit: bool,
        check: RiskCheck<'_>,
    ) -> Option<Vec<Reservation>> {
        let resolved_account = account_id.and_then(|account_id| {
            self.cache
                .borrow()
                .account(&account_id)
                .map(|account| account.clone_without_events())
        });

        let Some(account) = resolved_account else {
            // Preserve configuration error precedence even without an account.
            let reason = match self.order_notional_limit(instrument) {
                Err(reason) => reason,
                Ok(_) => OrderDeniedReason::ValidationFailed {
                    detail: format!(
                        "No account available for risk checks: instrument_id={}, client_id={client_id:?}, account_id={account_id:?}",
                        instrument.id()
                    ),
                },
            };
            check.reject_orders(self, orders, &reason.to_string());
            return None;
        };

        if let Err(e) = self.check_moex_derivative_exits(account.id(), orders, check) {
            check.reject_orders(self, orders, &e.to_string());
            return None;
        }

        let mut funding = AccountFunding::default();

        if matches!(account, AccountAny::Cash(_) | AccountAny::Margin(_))
            && orders
                .iter()
                .any(|order| order.instrument_id() != instrument.id())
        {
            // Each instrument owns its price, fee schedule and closing capacity.
            // Every group draws on the same account balances.
            let mut groups = IndexMap::<InstrumentId, Vec<&OrderAny>>::new();
            for &order in orders {
                groups.entry(order.instrument_id()).or_default().push(order);
            }
            let cache = self.cache.borrow();
            let contracts = groups
                .keys()
                .map(|id| cache.instrument(id).cloned())
                .collect::<Option<Vec<_>>>()?;
            drop(cache);

            let separate = match &account {
                AccountAny::Margin(margin) => contracts
                    .iter()
                    .any(|item| AccountsManager::reserves_futures_position(margin, item)),
                AccountAny::Cash(_) => contracts
                    .iter()
                    .all(|item| matches!(item, InstrumentAny::Equity(_))),
                _ => false,
            };

            if separate {
                for (contract, legs) in contracts.iter().zip(groups.values()) {
                    self.check_instrument_risk(
                        contract,
                        legs,
                        account.clone_without_events(),
                        full_position_exit,
                        check,
                        &mut funding,
                    )?;
                }
                return Some(funding.reservations);
            }
        }

        self.check_instrument_risk(
            instrument,
            orders,
            account,
            full_position_exit,
            check,
            &mut funding,
        )?;
        Some(funding.reservations)
    }

    fn check_instrument_risk(
        &self,
        instrument: &InstrumentAny,
        orders: &[&OrderAny],
        account: AccountAny,
        full_position_exit: bool,
        check: RiskCheck<'_>,
        funding: &mut AccountFunding,
    ) -> Option<()> {
        let max_notional = match self.order_notional_limit(instrument) {
            Ok(limit) => limit,
            Err(reason) => {
                check.reject_orders(self, orders, &reason.to_string());
                return None;
            }
        };

        let mut market_prices = Vec::with_capacity(orders.len());

        for order in orders {
            let price = match order {
                OrderAny::Market(_) | OrderAny::MarketToLimit(_) => {
                    self.market_order_price(instrument, order.order_side())
                }
                _ => None,
            };

            market_prices.push(price);
        }

        let allow_borrowing = match &account {
            AccountAny::Cash(cash) => cash.allow_borrowing,
            AccountAny::Margin(_) | AccountAny::Betting(_) | AccountAny::Wallet(_) => false,
        };

        let net_futures = matches!(&account, AccountAny::Margin(margin)
            if AccountsManager::reserves_futures_position(margin, instrument));
        let long_capacity = self.available_position_quantity(
            instrument.id(),
            account.id(),
            net_futures,
            OrderSide::Sell,
            check,
            orders,
        );

        let short_capacity = if matches!(account, AccountAny::Margin(_) | AccountAny::Betting(_)) {
            self.available_position_quantity(
                instrument.id(),
                account.id(),
                net_futures,
                OrderSide::Buy,
                check,
                orders,
            )
        } else {
            ClosingCapacity::default()
        };

        let cash_asset = if let AccountAny::Cash(cash) = &account {
            match cash.cash_asset(instrument) {
                Ok(asset) => asset,
                Err(e) => {
                    check.reject_orders(self, orders, &e.to_string());
                    return None;
                }
            }
        } else {
            instrument.base_currency()
        };
        let mut risk = AccountRisk {
            cash_asset,
            engine: self,
            instrument,
            account,
            check,
            orders,
            full_position_exit,
            max_notional,
            allow_borrowing,
            long_capacity,
            short_capacity,
            net_futures,
            cum_sell_qty_raw: 0,
            cum_buy_qty_raw: 0,
            cum_original_sell_qty_raw: 0,
            cum_original_buy_qty_raw: 0,
            cum_notional_buy: None,
            cum_notional_sell: None,
            cum_margin_required: &mut funding.margins,
            prior_reservations: &funding.reservations,
            balances_free: RefCell::new(Vec::new()),
            xrates: RefCell::new(None),
            reservations: Vec::new(),
        };

        for (&order, market_price) in orders.iter().zip(market_prices) {
            if !risk.check_order(order, market_price) {
                return None;
            }
        }

        funding.reservations.extend(risk.reservations);
        Some(())
    }

    fn order_notional_limit(
        &self,
        instrument: &InstrumentAny,
    ) -> Result<Option<Money>, OrderDeniedReason> {
        let Some(value) = self.max_notional_per_order.get(&instrument.id()).copied() else {
            return Ok(None);
        };

        Money::from_decimal(value, instrument.quote_currency())
            .map(Some)
            .map_err(|_| OrderDeniedReason::InvalidMaxNotionalPerOrder {
                instrument_id: instrument.id(),
                value,
            })
    }

    fn available_position_quantity(
        &self,
        instrument_id: InstrumentId,
        account_id: AccountId,
        net_futures: bool,
        order_side: OrderSide,
        check: RiskCheck<'_>,
        orders: &[&OrderAny],
    ) -> ClosingCapacity {
        let cache = self.cache.borrow();
        let (position_side, opposite) = match order_side {
            OrderSide::Buy => (PositionSide::Short, PositionSide::Long),
            OrderSide::Sell => (PositionSide::Long, PositionSide::Short),
        };
        let held = |side| {
            cache
                .positions_open(
                    None,
                    Some(&instrument_id),
                    None,
                    Some(&account_id),
                    Some(side),
                )
                .iter()
                .map(|position| position.quantity.raw())
                .sum::<QuantityRaw>()
        };
        let mut position_quantity = held(position_side);

        if net_futures {
            position_quantity = position_quantity.saturating_sub(held(opposite));
        }

        if position_quantity == 0 {
            return ClosingCapacity::default();
        }

        let mut reduce_only_capacity = position_quantity;
        let pending_quantity: QuantityRaw = cache
            .orders_open(
                None,
                Some(&instrument_id),
                None,
                Some(&account_id),
                Some(order_side),
            )
            .iter()
            .filter(|order| check.original(order).is_none())
            .map(|order| {
                let quantity = order.leaves_qty().raw();
                if net_futures && order.is_reduce_only() {
                    reduce_only_capacity = reduce_only_capacity.saturating_sub(quantity);
                }
                quantity
            })
            .fold(0, QuantityRaw::saturating_add);

        let reserved_quantity = self
            .reservations
            .iter()
            .filter(|reservation| {
                reservation.account_id == account_id
                    && orders
                        .iter()
                        .all(|order| order.client_order_id() != reservation.client_order_id)
            })
            .filter_map(|reservation| match reservation.exposure {
                ReservedExposure::Position {
                    instrument_id: held_instrument,
                    side,
                    quantity,
                    reduce_only,
                } if held_instrument == instrument_id && side == order_side => {
                    if net_futures && reduce_only {
                        reduce_only_capacity = reduce_only_capacity.saturating_sub(quantity.raw());
                    }
                    Some(quantity.raw())
                }
                _ => None,
            })
            .fold(0, QuantityRaw::saturating_add);

        let available = position_quantity
            .saturating_sub(pending_quantity)
            .saturating_sub(reserved_quantity);

        if self.config.debug && position_quantity > 0 {
            log::debug!(
                "Net {position_side} qty (raw): {position_quantity}, pending {order_side}: {pending_quantity}, available: {available}"
            );
        }

        ClosingCapacity {
            available,
            reduce_only: reduce_only_capacity,
            original_reduce_only: reduce_only_capacity,
        }
    }

    fn order_risk_quantity(
        &self,
        check: RiskCheck<'_>,
        instrument: &InstrumentAny,
        order: &OrderAny,
        quantity: Quantity,
        price: Price,
    ) -> Result<Quantity, ()> {
        if !order.is_quote_quantity() || instrument.is_inverse() {
            return Ok(quantity);
        }

        let effective_price = if matches!(order, OrderAny::Limit(_) | OrderAny::StopLimit(_)) {
            let usable = self.market_price_filter(instrument);
            let quote = self
                .cache
                .borrow()
                .quote(&instrument.id())
                .copied()
                .filter(|q| usable(q.ts_event, q.ts_init) && instrument.meets_quote_rules(q));

            match quote {
                Some(quote) => match order.order_side() {
                    OrderSide::Buy => price.min(quote.ask_price),
                    OrderSide::Sell => price.max(quote.bid_price),
                },
                None if self.config.max_market_price_age_ns.is_some() => {
                    self.deny_no_market_price(instrument.id(), order, check);
                    return Err(());
                }
                None => price,
            }
        } else {
            price
        };

        instrument
            .try_calculate_base_quantity(quantity, effective_price)
            .map_err(|e| {
                check.reject(
                    self,
                    order,
                    &OrderDeniedReason::QuantityConversionFailed {
                        detail: e.to_string(),
                    }
                    .to_string(),
                );
            })
    }

    fn check_risk_increase(
        &self,
        check: RiskCheck<'_>,
        order: &OrderAny,
        current: Money,
        previous: Money,
    ) -> Option<Money> {
        // A reduction cannot fund another amendment before the venue acknowledges it
        let increase = if current.currency == previous.currency {
            Money::from_decimal_native(
                (current.as_decimal().max(Decimal::ZERO)
                    - previous.as_decimal().max(Decimal::ZERO))
                .max(Decimal::ZERO),
                current.currency,
            )
            .ok()
        } else {
            None
        };

        if increase.is_none() {
            check.reject(
                self,
                order,
                &OrderDeniedReason::NotionalCalculationFailed {
                    detail:
                        "amendment risk increase exceeds Money bounds or has incompatible currency"
                            .to_string(),
                }
                .to_string(),
            );
        }

        increase
    }

    fn market_price_window(&self) -> Option<(UnixNanos, UnixNanos)> {
        self.config.max_market_price_age_ns.map(|limit| {
            let now = self.clock.borrow().timestamp_ns();
            (
                UnixNanos::from(now.as_u64().saturating_sub(limit.get())),
                now,
            )
        })
    }

    fn market_price_filter(
        &self,
        instrument: &InstrumentAny,
    ) -> impl Fn(UnixNanos, UnixNanos) -> bool {
        let window = self.market_price_window();
        let moex = instrument.id().venue.as_str() == "MOEX";
        move |at, received| {
            window.is_none_or(|(from, to)| {
                (from..=to).contains(&at) && (!moex || (at <= received && received <= to))
            })
        }
    }

    fn market_order_price(
        &self,
        instrument: &InstrumentAny,
        order_side: OrderSide,
    ) -> Option<Price> {
        self.cache.borrow().market_order_price_filtered(
            &instrument.id(),
            order_side,
            self.market_price_filter(instrument),
        )
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "cash sell validation shares the account, cumulative exposure, and rejection context"
    )]
    fn check_cash_sell_balance(
        &self,
        check: RiskCheck<'_>,
        account: &dyn Account,
        allow_borrowing: bool,
        order: &OrderAny,
        quantity: Quantity,
        base_free: Money,
        cum_notional_sell: &mut Option<Money>,
    ) -> Result<Money, ()> {
        let base_currency = base_free.currency;
        let cash_value = match Money::from_quantity(quantity, base_currency) {
            Ok(value) => value,
            Err(e) => {
                check.reject(
                    self,
                    order,
                    &OrderDeniedReason::QuantityConversionFailed {
                        detail: e.to_string(),
                    }
                    .to_string(),
                );

                return Err(());
            }
        };

        if self.config.debug {
            log::debug!("Cash value: {cash_value:?}");
            log::debug!("Total: {:?}", account.balance_total(Some(base_currency)));
            log::debug!("Locked: {:?}", account.balance_locked(Some(base_currency)));
            log::debug!("Free: {base_free:?}");
        }

        if !self.accumulate_notional(check, order, cum_notional_sell, cash_value) {
            return Err(());
        }

        if self.config.debug {
            log::debug!("Cumulative notional SELL: {cum_notional_sell:?}");
        }

        if !allow_borrowing
            && let Some(cum_notional_sell) = *cum_notional_sell
            && cum_notional_sell > base_free
        {
            check.reject(
                self,
                order,
                &OrderDeniedReason::CumulativeNotionalExceedsFreeBalance {
                    free_balance: base_free,
                    cumulative_notional: cum_notional_sell,
                }
                .to_string(),
            );
            return Err(());
        }

        Ok(cash_value)
    }

    fn accumulate_notional(
        &self,
        check: RiskCheck<'_>,
        order: &OrderAny,
        total: &mut Option<Money>,
        value: Money,
    ) -> bool {
        let next = match *total {
            Some(current) if current.currency == value.currency => current.checked_add(value),
            Some(_) => None,
            None => Some(value),
        };

        let Some(next) = next else {
            check.reject(self,
                order,
                &OrderDeniedReason::NotionalCalculationFailed {
                    detail: "cumulative notional exceeds Money bounds or has incompatible currency or scale".to_string(),
                }
                .to_string(),
            );

            return false;
        };

        *total = Some(next);
        true
    }

    fn deny_no_market_price(
        &self,
        instrument_id: InstrumentId,
        order: &OrderAny,
        check: RiskCheck<'_>,
    ) {
        check.reject(
            self,
            order,
            &OrderDeniedReason::MarketPriceUnavailable {
                order_type: order.order_type(),
                instrument_id,
            }
            .to_string(),
        );
    }

    fn check_price(
        instrument: &InstrumentAny,
        price: Option<Price>,
        field: OrderPriceField,
    ) -> Option<OrderDeniedReason> {
        let price_val = price?;

        if price_val.precision > instrument.price_precision() {
            return Some(OrderDeniedReason::PricePrecisionExceedsMaximum {
                field,
                price: price_val,
                price_precision: price_val.precision,
                max_precision: instrument.price_precision(),
            });
        }

        if !instrument.allows_negative_price() && (price_val.is_zero() || price_val.is_negative()) {
            return Some(OrderDeniedReason::PriceNotPositive {
                field,
                price: price_val,
            });
        }

        instrument.order_tick_rejection(price_val, field)
    }

    fn check_quantity(
        instrument: &InstrumentAny,
        quantity: Option<Quantity>,
        is_quote_quantity: bool,
        full_position_exit: bool,
    ) -> Option<OrderDeniedReason> {
        let quantity_val = quantity?;

        // Check precision
        if quantity_val.precision > instrument.size_precision() {
            return Some(OrderDeniedReason::QuantityPrecisionExceedsMaximum {
                quantity: quantity_val,
                quantity_precision: quantity_val.precision,
                max_precision: instrument.size_precision(),
            });
        }

        if let Some(reason) = instrument.order_lot_rejection(quantity_val, is_quote_quantity) {
            return Some(reason);
        }

        // Base-quantity bounds do not apply to quote-denominated or validated whole-position
        // exits. Applicable quote-quantity notional limits are checked during account risk.
        if is_quote_quantity || full_position_exit {
            return None;
        }

        // Check maximum quantity
        if let Some(max_quantity) = instrument.max_quantity()
            && quantity_val > max_quantity
        {
            return Some(OrderDeniedReason::QuantityExceedsMaximum {
                effective_quantity: quantity_val,
                max_quantity,
            });
        }

        // Check minimum quantity
        if let Some(min_quantity) = instrument.min_quantity()
            && quantity_val < min_quantity
        {
            return Some(OrderDeniedReason::QuantityBelowMinimum {
                effective_quantity: quantity_val,
                min_quantity,
            });
        }

        None
    }

    fn deny_command(&self, command: TradingCommand, reason: &str) {
        match command {
            TradingCommand::SubmitOrder(command) => {
                let order = {
                    let cache = self.cache.borrow();
                    cache.order(&command.client_order_id).map(|o| o.clone())
                };

                if let Some(ref order) = order {
                    self.deny_order(order, reason, Some(command.command_id));
                } else {
                    log::error!(
                        "Cannot deny order: not found in cache for {}",
                        command.client_order_id
                    );
                }
            }
            TradingCommand::SubmitOrderList(command) => {
                let orders: Vec<OrderAny> = self
                    .cache
                    .borrow()
                    .orders_for_ids(&command.order_list.client_order_ids, &command);
                self.deny_order_list(&orders, reason, Some(command.command_id));
            }
            TradingCommand::ModifyOrder(change) => {
                let order = Self::get_existing_order(&self.cache, &change);
                self.deny_modify_order(order.as_ref(), &change, reason);
            }
            TradingCommand::ModifyOrders(batch) => {
                for change in &batch.modifies {
                    let order = Self::get_existing_order(&self.cache, change);
                    self.deny_modify_order(order.as_ref(), change, reason);
                }
            }
            _ => {
                log::error!("Cannot deny command {command}");
            }
        }
    }

    fn deny_order(&self, order: &OrderAny, reason: &str, causation_id: Option<UUID4>) {
        log::warn!(
            "SubmitOrder for {} DENIED: {}",
            order.client_order_id(),
            reason
        );

        if !matches!(
            order.status(),
            OrderStatus::Initialized | OrderStatus::Released
        ) {
            return;
        }

        // Scope the cache borrow to avoid RefCell conflict when sending to ExecEngine
        {
            let mut cache = self.cache.borrow_mut();
            if cache.is_order_dispatched(&order.client_order_id()) {
                return;
            }

            if !cache.order_exists(&order.client_order_id())
                && let Err(e) = cache.add_order(order.clone(), None, None, false)
            {
                log::error!("Cannot add order to cache: {e}");
                return;
            }
        }

        let event = OrderDenied::new(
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

        let denied = OrderEventAny::Denied(event);

        let endpoint = MessagingSwitchboard::exec_engine_process();
        msgbus::send_order_event(endpoint, denied);
    }

    fn deny_order_list(&self, orders: &[OrderAny], reason: &str, causation_id: Option<UUID4>) {
        for order in orders {
            if !order.is_closed() {
                self.deny_order(order, reason, causation_id);
            }
        }
    }

    fn deny_modify_order(&self, order: Option<&OrderAny>, command: &ModifyOrder, reason: &str) {
        let denied = Self::create_modify_denied(order, command, reason, &self.clock);
        let endpoint = MessagingSwitchboard::exec_engine_process();
        msgbus::send_order_event(endpoint, denied);
    }

    fn execution_gateway(&mut self, command: TradingCommand, reservations: Vec<Reservation>) {
        match self.trading_state {
            TradingState::Halted => match command {
                TradingCommand::SubmitOrder(submit_order) => {
                    let order = {
                        let cache = self.cache.borrow();
                        cache
                            .order(&submit_order.client_order_id)
                            .map(|order| order.clone())
                    };

                    if let Some(order) = order {
                        self.deny_order(
                            &order,
                            &OrderDeniedReason::TradingHalted.to_string(),
                            Some(submit_order.command_id),
                        );
                    }
                }
                TradingCommand::SubmitOrderList(submit_order_list) => {
                    let orders: Vec<OrderAny> = self.cache.borrow().orders_for_ids(
                        &submit_order_list.order_list.client_order_ids,
                        &submit_order_list,
                    );
                    self.deny_order_list(
                        &orders,
                        &OrderDeniedReason::TradingHalted.to_string(),
                        Some(submit_order_list.command_id),
                    );
                }
                _ => {}
            },
            TradingState::Reducing => match command {
                TradingCommand::SubmitOrder(submit_order) => {
                    let order = {
                        let cache = self.cache.borrow();
                        cache
                            .order(&submit_order.client_order_id)
                            .map(|order| order.clone())
                    };
                    let Some(order) = order else {
                        return;
                    };

                    if Self::is_reducing_submission(&self.cache.borrow(), &submit_order, &order) {
                        self.record_reservations(reservations);
                        self.throttler_submit
                            .send(TradingCommand::SubmitOrder(submit_order));
                    } else {
                        self.deny_order(
                            &order,
                            &OrderDeniedReason::TradingStateReducing {
                                order_side: order.order_side(),
                                instrument_id: order.instrument_id(),
                            }
                            .to_string(),
                            Some(submit_order.command_id),
                        );
                    }
                }
                TradingCommand::SubmitOrderList(submit_order_list) => {
                    let orders: Vec<OrderAny> = self.cache.borrow().orders_for_ids(
                        &submit_order_list.order_list.client_order_ids,
                        &submit_order_list,
                    );

                    for order in &orders {
                        self.deny_order(
                            order,
                            &OrderDeniedReason::TradingStateReducing {
                                order_side: order.order_side(),
                                instrument_id: order.instrument_id(),
                            }
                            .to_string(),
                            Some(submit_order_list.command_id),
                        );
                    }
                }
                _ => {}
            },
            TradingState::Active => match command {
                TradingCommand::SubmitOrder(_) | TradingCommand::SubmitOrderList(_) => {
                    self.record_reservations(reservations);
                    self.throttler_submit.send(command);
                }
                _ => {}
            },
        }
    }

    fn send_to_execution(command: TradingCommand) {
        let endpoint = MessagingSwitchboard::exec_engine_queue_execute();
        msgbus::send_trading_command(endpoint, command);
    }

    fn handle_event(&self, event: &OrderEventAny) {
        // We intend to extend the risk engine to be able to handle additional events.
        // For now we just log.
        if self.config.debug {
            log::debug!("{RECV}{EVT} {event}");
        }
    }

    fn handle_position_event(&self, event: &PositionEvent) {
        if self.config.debug {
            log::debug!("{RECV}{EVT} {event:?}");
        }
    }
}

// Exposure an approved order uses until its account or open-order index reflects it
struct Reservation {
    client_order_id: ClientOrderId,
    account_id: AccountId,
    exposure: ReservedExposure,
    wallet: bool,
}

enum ReservedExposure {
    Balance(Money),
    Position {
        instrument_id: InstrumentId,
        side: OrderSide,
        quantity: Quantity,
        reduce_only: bool,
    },
}

impl Reservation {
    // Accounts reflect open orders, and wallet accounts also in-flight orders, in their locked
    // balances. A closed order no longer uses free balance.
    fn is_released(&self, order: &OrderAny) -> bool {
        order.is_open() || order.is_closed() || (self.wallet && order.is_inflight())
    }
}

#[derive(Clone, Copy)]
enum RiskCheck<'a> {
    Submit(UUID4),
    Modify(&'a [OrderAny], &'a [ModifyOrder]),
}

impl<'a> RiskCheck<'a> {
    fn reject_orders(self, engine: &RiskEngine, orders: &[&OrderAny], reason: &str) {
        for order in orders {
            self.reject(engine, order, reason);

            if matches!(self, Self::Modify(_, _)) {
                break;
            }
        }
    }

    fn reject(self, engine: &RiskEngine, order: &OrderAny, reason: &str) {
        match self {
            Self::Submit(command_id) => engine.deny_order(order, reason, Some(command_id)),
            Self::Modify(originals, commands) => {
                for (index, command) in commands.iter().enumerate() {
                    if commands[..index]
                        .iter()
                        .any(|previous| previous.command_id == command.command_id)
                    {
                        continue;
                    }

                    let original = originals
                        .iter()
                        .find(|order| order.client_order_id() == command.client_order_id);
                    engine.deny_modify_order(original, command, reason);
                }
            }
        }
    }

    fn original(self, order: &OrderAny) -> Option<&'a OrderAny> {
        match self {
            Self::Submit(_) => None,
            Self::Modify(originals, _) => originals
                .iter()
                .find(|original| original.client_order_id() == order.client_order_id()),
        }
    }
}

#[derive(Default)]
struct ClosingCapacity {
    available: QuantityRaw,
    // Only reduce-only peers consume this higher-priority allocation.
    // Track amendments separately from the orders they replace.
    reduce_only: QuantityRaw,
    original_reduce_only: QuantityRaw,
}

#[derive(Default)]
struct AccountFunding {
    margins: Vec<Money>,
    reservations: Vec<Reservation>,
}

// Account balances and quotes stay fixed within one check; cached values expire before the next
// command so it observes new balances, order states, and quotes.
struct AccountRisk<'a> {
    cash_asset: Option<Currency>,
    engine: &'a RiskEngine,
    instrument: &'a InstrumentAny,
    account: AccountAny,
    check: RiskCheck<'a>,
    orders: &'a [&'a OrderAny],
    full_position_exit: bool,
    max_notional: Option<Money>,
    allow_borrowing: bool,
    long_capacity: ClosingCapacity,
    short_capacity: ClosingCapacity,
    net_futures: bool,
    cum_sell_qty_raw: QuantityRaw,
    cum_buy_qty_raw: QuantityRaw,
    cum_original_sell_qty_raw: QuantityRaw,
    cum_original_buy_qty_raw: QuantityRaw,
    cum_notional_buy: Option<Money>,
    cum_notional_sell: Option<Money>,
    cum_margin_required: &'a mut Vec<Money>,
    prior_reservations: &'a [Reservation],
    balances_free: RefCell<Vec<(Currency, Money)>>,
    xrates: RefCell<Option<AHashMap<(Currency, OrderSide), Decimal>>>,
    reservations: Vec<Reservation>,
}

impl AccountRisk<'_> {
    fn independent_moex_sale(&self, order: &OrderAny) -> bool {
        !self.allow_borrowing
            && matches!(self.account, AccountAny::Cash(_))
            && order.is_sell()
            && order.instrument_id().venue.as_str() == "MOEX"
            && order.order_list_id().is_some()
            && order.contingency_type().is_none()
            && order.parent_order_id().is_none()
    }

    // Cash accounts lock principal once an order opens. Reserve the fee on
    // the remaining quantity separately until a fill or cancellation arrives.
    fn open_cash_fees(&self) -> anyhow::Result<Vec<Money>> {
        let mut fees = Vec::new();
        let cache = self.engine.cache.borrow();

        for open in cache.orders_open(None, None, None, Some(&self.account.id()), None) {
            if !open.is_buy() && !self.independent_moex_sale(&open) {
                continue;
            }
            let id = open.instrument_id();
            let Some(model) = self.engine.cash_fees.get(&id.venue) else {
                continue;
            };
            let Some(price) = open.price().or_else(|| open.trigger_price()) else {
                continue;
            };
            let instrument = cache
                .instrument(&id)
                .context("missing instrument for open cash order")?;

            if !matches!(instrument, InstrumentAny::Equity(_)) {
                continue;
            }
            let fee = model.estimate_commission(&open, open.leaves_qty(), price, instrument)?;
            if fee.is_positive() {
                fees.push(fee);
            }
        }
        Ok(fees)
    }

    // Orders approved by earlier commands still use free balance until the account reflects them
    fn balance_free(&self, order: &OrderAny, currency: Currency) -> Result<Money, ()> {
        let cached = self
            .balances_free
            .borrow()
            .iter()
            .find(|(cached, _)| *cached == currency && cached.precision == currency.precision)
            .map(|(_, free)| *free);

        if let Some(free) = cached {
            return Ok(free);
        }

        let mut free = self
            .account
            .balance_free(Some(currency))
            .unwrap_or_else(|| Money::zero(currency));

        if matches!(self.account, AccountAny::Cash(_)) && !self.engine.cash_fees.is_empty() {
            let fees = self.open_cash_fees().map_err(|e| {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::NotionalCalculationFailed {
                        detail: e.to_string(),
                    }
                    .to_string(),
                );
            })?;

            for fee in fees {
                let amount = self.account_currency_amount(order, fee, OrderSide::Buy)?;
                if amount.currency == currency {
                    free = self.deduct_reservation(order, free, amount)?;
                }
            }
        }

        if matches!(self.account, AccountAny::Cash(_)) {
            for held in self.prior_reservations {
                if let ReservedExposure::Balance(amount) = held.exposure
                    && amount.currency == currency
                {
                    free = self.deduct_reservation(order, free, amount)?;
                }
            }
        }

        // Amendments are checked against the account alone and stay venue-enforced
        if matches!(self.check, RiskCheck::Modify(_, _)) || self.engine.reservations.is_empty() {
            self.balances_free.borrow_mut().push((currency, free));
            return Ok(free);
        }

        let free = self
            .engine
            .unreflected_reservations(self.account.id(), self.orders)
            .try_fold(free, |free, amount| {
                let amount = if self.account.base_currency() == Some(currency) {
                    self.account_currency_amount(order, amount, OrderSide::Sell)?
                } else {
                    amount
                };

                if amount.currency == currency {
                    self.deduct_reservation(order, free, amount)
                } else {
                    Ok(free)
                }
            })?;

        self.balances_free.borrow_mut().push((currency, free));
        Ok(free)
    }

    // Wallet reservations are held at the observed balance precision, and like the wallet's own
    // locks they cannot be deducted once the observed precision has changed
    fn deduct_reservation(
        &self,
        order: &OrderAny,
        free: Money,
        amount: Money,
    ) -> Result<Money, ()> {
        let remaining = if matches!(self.account, AccountAny::Wallet(_))
            && amount.currency.precision != free.currency.precision
        {
            Err(format!(
                "reserved balance precision {} differed from balance precision {} for {}",
                amount.currency.precision, free.currency.precision, free.currency
            ))
        } else {
            free.checked_sub(amount).ok_or_else(|| {
                "reserved balance exceeds Money bounds or has incompatible scale".to_string()
            })
        };

        remaining.map_err(|detail| {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::NotionalCalculationFailed { detail }.to_string(),
            );
        })
    }

    fn reserve_balance(&mut self, order: &OrderAny, amount: Money) {
        if amount.is_positive() {
            self.reservations.push(Reservation {
                client_order_id: order.client_order_id(),
                account_id: self.account.id(),
                exposure: ReservedExposure::Balance(amount),
                wallet: matches!(self.account, AccountAny::Wallet(_)),
            });
        }
    }

    fn check_order(&mut self, order: &OrderAny, market_price: Option<Price>) -> bool {
        let Ok(last_px) = self.order_price(order, market_price) else {
            return false;
        };

        let Some(last_px) = last_px else {
            self.engine
                .deny_no_market_price(self.instrument.id(), order, self.check);
            return false;
        };

        let Ok(effective_quantity) = self.engine.order_risk_quantity(
            self.check,
            self.instrument,
            order,
            order.quantity(),
            last_px,
        ) else {
            return false;
        };

        if !self.check_order_limits(order, effective_quantity, last_px) {
            return false;
        }

        // Caps apply to total size, but only unfilled exposure needs funds on amendment
        let effective_quantity = if matches!(self.check, RiskCheck::Modify(_, _)) {
            let Ok(quantity) = self.engine.order_risk_quantity(
                self.check,
                self.instrument,
                order,
                order.leaves_qty(),
                last_px,
            ) else {
                return false;
            };

            quantity
        } else {
            effective_quantity
        };

        let Ok(original) = self.original_exposure(order, market_price) else {
            return false;
        };

        // Pending reductions cannot release closing capacity for other amendments
        let reserved_quantity = original.map_or(effective_quantity.raw(), |(_, quantity, _)| {
            quantity.raw().max(effective_quantity.raw())
        });

        if matches!(self.account, AccountAny::Margin(_)) {
            return self.check_margin(
                order,
                effective_quantity,
                last_px,
                original,
                reserved_quantity,
            );
        }

        self.check_balance(
            order,
            effective_quantity,
            last_px,
            original,
            reserved_quantity,
        )
    }

    fn original_exposure(
        &mut self,
        order: &OrderAny,
        market_price: Option<Price>,
    ) -> Result<Option<(Price, Quantity, bool)>, ()> {
        let Some(original) = self.check.original(order).filter(|original| {
            original.is_open()
                || (matches!(self.account, AccountAny::Wallet(_)) && original.is_inflight())
        }) else {
            return Ok(None);
        };

        let original_price = match self.order_price(original, market_price) {
            Ok(Some(price)) => price,
            Ok(None) => {
                self.engine
                    .deny_no_market_price(self.instrument.id(), order, self.check);
                return Err(());
            }
            Err(()) => return Err(()),
        };

        let quantity = self.engine.order_risk_quantity(
            self.check,
            self.instrument,
            original,
            original.leaves_qty(),
            original_price,
        )?;
        let is_reducing = !self.is_cash_disposal(original, original_price)
            && !matches!(self.account, AccountAny::Wallet(_))
            && ((original.is_reduce_only()
                && (matches!(self.account, AccountAny::Margin(_)) || original.is_sell()))
                || (original.is_sell()
                    && self.cum_original_sell_qty_raw + quantity.raw()
                        <= self.long_capacity.available)
                || (original.is_buy()
                    && self.cum_original_buy_qty_raw + quantity.raw()
                        <= self.short_capacity.available));

        if original.is_sell() {
            self.cum_original_sell_qty_raw += quantity.raw();
        } else {
            self.cum_original_buy_qty_raw += quantity.raw();
        }

        Ok(Some((original_price, quantity, is_reducing)))
    }

    fn order_price(
        &mut self,
        order: &OrderAny,
        market_price: Option<Price>,
    ) -> Result<Option<Price>, ()> {
        match order {
            OrderAny::MarketToLimit(_) if order.price().is_some() => Ok(order.price()),
            OrderAny::Market(_) | OrderAny::MarketToLimit(_) => {
                let Some(price) = market_price else {
                    let is_reducing = !matches!(self.account, AccountAny::Wallet(_))
                        && (order.is_reduce_only()
                            || (order.is_sell()
                                && (self.cum_sell_qty_raw + order.quantity().raw())
                                    <= self.long_capacity.available));

                    if !order.is_quote_quantity()
                        && order.is_sell()
                        && !is_reducing
                        && let Some(unleveraged) = cash_or_wallet_account(&self.account)
                        && unleveraged.base_currency().is_none()
                        && let Some(base_currency) = self.cash_asset
                    {
                        let base_free = self.balance_free(order, base_currency)?;
                        self.engine.check_cash_sell_balance(
                            self.check,
                            unleveraged,
                            self.allow_borrowing,
                            order,
                            order.quantity(),
                            base_free,
                            &mut self.cum_notional_sell,
                        )?;
                    }

                    self.engine
                        .deny_no_market_price(self.instrument.id(), order, self.check);
                    return Err(());
                };

                Ok(Some(price))
            }
            OrderAny::StopMarket(_) | OrderAny::MarketIfTouched(_) => Ok(order.trigger_price()),
            OrderAny::TrailingStopMarket(_) | OrderAny::TrailingStopLimit(_) => {
                self.trailing_order_price(order)
            }
            _ => Ok(order.price()),
        }
    }

    fn trailing_order_price(&self, order: &OrderAny) -> Result<Option<Price>, ()> {
        if let Some(price) = order.trigger_price() {
            return Ok(order.price().or(Some(price)));
        }

        // Validate trailing offset type is supported
        let Some(offset_type) = order.trailing_offset_type() else {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::MissingTrailingOffsetType.to_string(),
            );
            return Err(()); // Denied
        };

        if !matches!(
            offset_type,
            TrailingOffsetType::Price | TrailingOffsetType::BasisPoints | TrailingOffsetType::Ticks
        ) {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::UnsupportedTrailingOffsetType { offset_type }.to_string(),
            );
            return Err(());
        }

        let Some(trigger_type) = order.trigger_type() else {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::MissingTriggerType.to_string(),
            );
            return Err(()); // Denied
        };

        let Some(trailing_offset) = order.trailing_offset() else {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::MissingTrailingOffset.to_string(),
            );
            return Err(()); // Denied
        };

        if let Some(price) = order.price() {
            return Ok(Some(price));
        }

        // Release the cache borrow before publishing a rejection
        self.calculate_trailing_price(order, offset_type, trigger_type, trailing_offset)
            .map_err(|detail| {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::TrailingStopCalculationFailed { detail }.to_string(),
                );
            })
    }

    fn calculate_trailing_price(
        &self,
        order: &OrderAny,
        offset_type: TrailingOffsetType,
        trigger_type: TriggerType,
        trailing_offset: Decimal,
    ) -> Result<Option<Price>, String> {
        let usable = self.engine.market_price_filter(self.instrument);
        let cache = self.engine.cache.borrow();

        if trigger_type != TriggerType::BidAsk
            && let Some(trade) = cache.trade(&self.instrument.id())
            && usable(trade.ts_event, trade.ts_init)
            && self.instrument.meets_trade_rules(trade)
        {
            return trailing_stop_calculate_with_last(
                self.instrument.price_increment(),
                offset_type,
                order.order_side(),
                trailing_offset,
                trade.price,
            )
            .map(Some)
            .map_err(|e| e.to_string());
        }

        if matches!(
            trigger_type,
            TriggerType::BidAsk | TriggerType::LastOrBidAsk
        ) && let Some(quote) = cache.quote(&self.instrument.id())
            && usable(quote.ts_event, quote.ts_init)
            && self.instrument.meets_quote_rules(quote)
        {
            return trailing_stop_calculate_with_bid_ask(
                self.instrument.price_increment(),
                offset_type,
                order.order_side(),
                trailing_offset,
                quote.bid_price,
                quote.ask_price,
            )
            .map(Some)
            .map_err(|e| e.to_string());
        }

        if trigger_type == TriggerType::BidAsk {
            log::warn!(
                "Cannot check {} order risk: no trigger price set and no bid/ask quotes available for {}",
                order.order_type(),
                self.instrument.id()
            );
        } else {
            log::warn!(
                "Cannot check {} order risk: no trigger price set and no market data available for {}",
                order.order_type(),
                self.instrument.id()
            );
        }

        Ok(None)
    }

    fn check_order_limits(
        &self,
        order: &OrderAny,
        effective_quantity: Quantity,
        last_px: Price,
    ) -> bool {
        // Base-quantity bounds (`min_quantity`/`max_quantity`) do not apply to
        // quote-denominated orders: the client-side conversion uses an estimated
        // price and may differ from the venue fill, and some venues enforce
        // distinct per-order-type minimums. The venue is authoritative for
        // quote-denominated sizing; rely on `min_notional`/`max_notional` below.
        if !order.is_quote_quantity() && !self.full_position_exit {
            if let Some(max_quantity) = self.instrument.max_quantity()
                && effective_quantity > max_quantity
            {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::QuantityExceedsMaximum {
                        effective_quantity,
                        max_quantity,
                    }
                    .to_string(),
                );

                return false; // Denied
            }

            if let Some(min_quantity) = self.instrument.min_quantity()
                && effective_quantity < min_quantity
            {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::QuantityBelowMinimum {
                        effective_quantity,
                        min_quantity,
                    }
                    .to_string(),
                );

                return false; // Denied
            }
        }

        // Limits apply to exposure, so a negative price must not reduce the notional
        let notional = match self.instrument.try_calculate_notional_value(
            effective_quantity,
            last_px,
            Some(true),
        ) {
            Ok(notional) => notional.abs(),
            Err(e) => {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::NotionalCalculationFailed {
                        detail: e.to_string(),
                    }
                    .to_string(),
                );

                return false;
            }
        };

        if self.engine.config.debug {
            log::debug!("Notional: {notional:?}");
        }

        // Check MAX notional per order limit
        if !self.full_position_exit
            && let Some(max_notional_value) = self.max_notional
            && notional > max_notional_value
        {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::NotionalExceedsMaxPerOrder {
                    max_notional: max_notional_value,
                    notional,
                }
                .to_string(),
            );

            return false; // Denied
        }

        // Whole-position and reduce-only orders may close residual positions below the
        // venue minimum
        if !order.is_reduce_only()
            && !self.full_position_exit
            && let Some(min_notional) = self.instrument.min_notional()
            && notional.currency == min_notional.currency
            && notional < min_notional
        {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::NotionalBelowMinimum {
                    min_notional,
                    notional,
                }
                .to_string(),
            );

            return false; // Denied
        }

        // Check MAX notional instrument limit
        if !self.full_position_exit
            && let Some(max_notional) = self.instrument.max_notional()
            && notional.currency == max_notional.currency
            && notional > max_notional
        {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::NotionalExceedsMaximum {
                    max_notional,
                    notional,
                }
                .to_string(),
            );

            return false; // Denied
        }

        true
    }

    fn check_margin(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        price: Price,
        original: Option<(Price, Quantity, bool)>,
        reserved_quantity: QuantityRaw,
    ) -> bool {
        // A reversal retains the existing position collateral until execution.
        // Price only the excess lots, using the original allocation separately
        // so an earlier amendment cannot change the prior exposure of a peer.
        let (quantity_to_fund, original) = if self.net_futures {
            let (capacity, pending, prior) = match order.order_side() {
                OrderSide::Buy => (
                    &mut self.short_capacity,
                    self.cum_buy_qty_raw,
                    self.cum_original_buy_qty_raw,
                ),
                OrderSide::Sell => (
                    &mut self.long_capacity,
                    self.cum_sell_qty_raw,
                    self.cum_original_sell_qty_raw,
                ),
            };
            let available = capacity.available;
            let opening = |qty: Quantity, used: QuantityRaw, remaining: QuantityRaw| {
                let free = available.saturating_sub(used);
                // A reduce-only exit can displace an ordinary exit into opening
                // exposure, but only up to the position other exits can still close.
                let offset = if order.is_reduce_only() {
                    qty.raw() - qty.raw().min(remaining).saturating_sub(free)
                } else {
                    free
                };
                AccountsManager::futures_opening_quantity(self.instrument, qty, offset).map_err(
                    |e| {
                        self.check.reject(
                            self.engine,
                            order,
                            &OrderDeniedReason::InitialMarginCalculationFailed {
                                detail: e.to_string(),
                            }
                            .to_string(),
                        );
                    },
                )
            };
            let Ok(current) = opening(quantity, pending, capacity.reduce_only) else {
                return false;
            };
            let previous = if let Some((price, qty, reducing)) = original {
                let Ok(uncovered) = opening(
                    qty,
                    prior.saturating_sub(qty.raw()),
                    capacity.original_reduce_only,
                ) else {
                    return false;
                };

                if order.is_reduce_only() {
                    capacity.original_reduce_only =
                        capacity.original_reduce_only.saturating_sub(qty.raw());
                }
                Some((price, uncovered, reducing && !order.is_reduce_only()))
            } else {
                None
            };

            if order.is_reduce_only() {
                capacity.reduce_only = capacity.reduce_only.saturating_sub(reserved_quantity);
            }
            (current, previous)
        } else {
            (quantity, original)
        };
        let Ok(required) = self.initial_margin(order, quantity_to_fund, price) else {
            return false;
        };

        if self.engine.config.debug {
            log::debug!("Initial margin required: {required}");
        }

        if self.reserve_position(order, quantity, reserved_quantity)
            && (!self.net_futures || quantity_to_fund.is_zero())
        {
            if self.engine.config.debug {
                log::debug!("Position-reducing order skips margin check");
            }

            return true;
        }

        let Ok(required) = self.margin_increase(order, required, original) else {
            return false;
        };

        // A stale publication cannot fund additional exposure. Keep existing
        // collateral intact and allow reductions without a new publication.
        if !required.is_zero()
            && let InstrumentAny::FuturesContract(future) = self.instrument
            && let Some(bound) = future
                .info
                .as_ref()
                .and_then(|info| info.get(FUTURES_MARGIN_VALID_THROUGH_NS))
        {
            let now = self.engine.clock.borrow().timestamp_ns();

            if future.ts_init > now || bound.as_u64().is_none_or(|end| now.as_u64() > end) {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::InitialMarginCalculationFailed {
                        detail: "Futures margin outside its admission window".to_owned(),
                    }
                    .to_string(),
                );
                return false;
            }
        }

        self.check_margin_balance(order, required)
    }

    fn margin_increase(
        &mut self,
        order: &OrderAny,
        required: Money,
        original: Option<(Price, Quantity, bool)>,
    ) -> Result<Money, ()> {
        let Some((price, quantity, was_reducing)) = original else {
            return Ok(required);
        };

        let previous = if was_reducing {
            Money::zero(required.currency)
        } else {
            self.initial_margin(order, quantity, price)?
        };

        self.engine
            .check_risk_increase(self.check, order, required, previous)
            .ok_or(())
    }

    fn initial_margin(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        price: Price,
    ) -> Result<Money, ()> {
        let AccountAny::Margin(margin) = &mut self.account else {
            unreachable!()
        };

        margin
            .calculate_initial_margin_for_side(
                self.instrument,
                quantity,
                price,
                order.order_side(),
                None,
            )
            .map_err(|e| {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::InitialMarginCalculationFailed {
                        detail: e.to_string(),
                    }
                    .to_string(),
                );
            })
    }

    fn check_margin_balance(&mut self, order: &OrderAny, required: Money) -> bool {
        if matches!(self.check, RiskCheck::Modify(_, _)) && required.is_zero() {
            return true;
        }

        let Ok(required) = self.account_currency_amount(order, required, order.order_side()) else {
            return false;
        };

        // Inverse instruments can require collateral in the base currency
        let Ok(free) = self.balance_free(order, required.currency) else {
            return false;
        };

        if required > free {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::InitialMarginExceedsFreeBalance {
                    free_balance: free,
                    initial_margin: required,
                }
                .to_string(),
            );

            return false;
        }

        let prior = self
            .cum_margin_required
            .iter_mut()
            .find(|amount| amount.currency == required.currency);
        let total = match prior.as_deref() {
            Some(total) => total.checked_add(required),
            None => Some(required),
        };

        let Some(total) = total else {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::CumulativeInitialMarginCalculationFailed {
                    detail: "total exceeds Money bounds".to_string(),
                }
                .to_string(),
            );

            return false;
        };

        if let Some(amount) = prior {
            *amount = total;
        } else {
            self.cum_margin_required.push(total);
        }

        if self.engine.config.debug {
            log::debug!("Cumulative margin required: {:?}", self.cum_margin_required);
        }

        if total > free {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::CumulativeInitialMarginExceedsFreeBalance {
                    free_balance: free,
                    cumulative_initial_margin: total,
                }
                .to_string(),
            );

            return false;
        }

        self.reserve_balance(order, required);
        true
    }

    // A cash list must be fundable before any sale executes. Pending exits
    // and earlier legs already consume the available position and rubles.
    fn check_list_sale(&mut self, order: &OrderAny, quantity: Quantity, price: Price) -> bool {
        if quantity.raw()
            > self
                .long_capacity
                .available
                .saturating_sub(self.cum_sell_qty_raw)
        {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::ValidationFailed {
                    detail: format!(
                        "insufficient unreserved units of {} for cash list sale",
                        order.instrument_id()
                    ),
                }
                .to_string(),
            );
            return false;
        }
        let Some(model) = self.engine.cash_fees.get(&self.instrument.id().venue) else {
            return true;
        };

        match model.estimate_commission(order, quantity, price, self.instrument) {
            Ok(fee) => !fee.is_positive() || self.check_balance_funding(order, fee, -fee, true),
            Err(e) => {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::NotionalCalculationFailed {
                        detail: e.to_string(),
                    }
                    .to_string(),
                );
                false
            }
        }
    }

    fn check_balance(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        price: Price,
        original: Option<(Price, Quantity, bool)>,
        reserved_quantity: QuantityRaw,
    ) -> bool {
        let Ok((notional, impact)) = self.balance_impact(order, quantity, price) else {
            return false;
        };

        if self.engine.config.debug {
            log::debug!("Balance impact: {impact}");
        }

        if matches!(self.check, RiskCheck::Submit(_))
            && matches!(self.instrument, InstrumentAny::Equity(_))
            && self.independent_moex_sale(order)
            && !self.check_list_sale(order, quantity, price)
        {
            return false;
        }
        let reducing = self.reserve_position(order, quantity, reserved_quantity);
        let cash_disposal = self.is_cash_disposal(order, price);
        if reducing && !cash_disposal {
            if self.engine.config.debug {
                log::debug!("Position-reducing order skips balance check");
            }

            return self.check_balance_inventory(
                order,
                quantity,
                original,
                reducing,
                cash_disposal,
            );
        }

        let Ok(impact) = self.balance_increase(order, impact, original) else {
            return false;
        };

        let is_debit =
            order.is_buy() || matches!(self.account, AccountAny::Betting(_)) || cash_disposal;

        if !self.check_balance_funding(order, notional, impact, is_debit) {
            return false;
        }

        self.check_balance_inventory(order, quantity, original, reducing, cash_disposal)
    }

    fn check_balance_inventory(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        original: Option<(Price, Quantity, bool)>,
        reducing: bool,
        cash_disposal: bool,
    ) -> bool {
        if order.is_buy()
            || matches!(self.account, AccountAny::Betting(_))
            || (order.is_reduce_only() && !matches!(self.account, AccountAny::Wallet(_)))
            || (reducing && matches!(self.check, RiskCheck::Modify(_, _)))
        {
            return true;
        }

        if self.account.base_currency().is_some()
            && !reducing
            && !cash_disposal
            && !original.is_some_and(|(price, _, _)| price.is_negative())
        {
            return true;
        }

        self.check_asset_balance(order, quantity, original, reducing)
    }

    fn check_balance_funding(
        &mut self,
        order: &OrderAny,
        notional: Money,
        impact: Money,
        is_debit: bool,
    ) -> bool {
        if matches!(self.check, RiskCheck::Modify(_, _))
            && impact.is_zero()
            && (is_debit || self.account.base_currency().is_some())
        {
            return true;
        }

        let Ok(impact) = self.account_currency_amount(order, impact, order.order_side()) else {
            return false;
        };

        let Ok(free) = self.balance_free(order, impact.currency) else {
            return false;
        };

        if !self.allow_borrowing && free.as_decimal() + impact.as_decimal() < Decimal::ZERO {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::NotionalExceedsFreeBalance {
                    free_balance: free,
                    notional,
                }
                .to_string(),
            );

            return false;
        }

        if is_debit {
            let required = (-impact).max(Money::zero(impact.currency));
            return self.check_cumulative_balance(order, required, true);
        }

        // Without an instrument base currency there is no asset to check, so fall through to
        // `check_asset_balance` rather than comparing sale proceeds against free collateral.
        if self.instrument.base_currency().is_some() && self.account.base_currency().is_some() {
            return self.check_cumulative_balance(order, impact, false);
        }

        true
    }

    fn is_cash_disposal(&self, order: &OrderAny, price: Price) -> bool {
        matches!(self.account, AccountAny::Cash(_)) && order.is_sell() && price.is_negative()
    }

    fn reserve_position(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        reserved: QuantityRaw,
    ) -> bool {
        let (cumulative, available) = match order.order_side() {
            OrderSide::Buy => (&mut self.cum_buy_qty_raw, self.short_capacity.available),
            OrderSide::Sell => (&mut self.cum_sell_qty_raw, self.long_capacity.available),
        };

        let reducing = self.full_position_exit
            || (order.is_reduce_only()
                && (matches!(self.account, AccountAny::Margin(_)) || order.is_sell()))
            || *cumulative + quantity.raw() <= available;
        *cumulative += reserved;
        let reducing = reducing && !matches!(self.account, AccountAny::Wallet(_));
        if !matches!(self.check, RiskCheck::Submit(_))
            || matches!(self.account, AccountAny::Wallet(_))
            || !quantity.is_positive()
        {
            return reducing;
        }

        let unfilled_oto_parent = order.parent_order_id().is_some_and(|parent_id| {
            self.engine
                .cache
                .borrow()
                .order(&parent_id)
                .is_some_and(|parent| {
                    parent.contingency_type() == Some(ContingencyType::Oto)
                        && parent.filled_qty().is_zero()
                })
        });

        if !unfilled_oto_parent {
            self.reservations.push(Reservation {
                client_order_id: order.client_order_id(),
                account_id: self.account.id(),
                exposure: ReservedExposure::Position {
                    instrument_id: self.instrument.id(),
                    side: order.order_side(),
                    quantity,
                    reduce_only: order.is_reduce_only(),
                },
                wallet: false,
            });
        }

        reducing
    }

    fn balance_impact(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        price: Price,
    ) -> Result<(Money, Money), ()> {
        let notional = self.notional_value(order, quantity, price).map_err(|e| {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::NotionalCalculationFailed { detail: e }.to_string(),
            );
        })?;

        let impact = if let AccountAny::Betting(betting) = &mut self.account {
            -betting
                .calculate_balance_locked(
                    self.instrument,
                    order.order_side(),
                    quantity,
                    price,
                    None,
                )
                .map_err(|e| {
                    self.check.reject(
                        self.engine,
                        order,
                        &OrderDeniedReason::BettingBalanceLockedCalculationFailed {
                            detail: e.to_string(),
                        }
                        .to_string(),
                    );
                })?
        } else if let Some(funding) =
            self.wallet_buy_funding(order, quantity, price, notional.currency)
        {
            let funding = funding.map_err(|detail| {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::NotionalCalculationFailed { detail }.to_string(),
                );
            })?;

            // Denials report the amount checked against free balance
            return Ok((funding, -funding));
        } else {
            match order.order_side() {
                OrderSide::Buy => -notional,
                OrderSide::Sell => notional,
            }
        };

        Ok((notional, impact))
    }

    fn notional_value(
        &self,
        order: &OrderAny,
        quantity: Quantity,
        price: Price,
    ) -> Result<Money, String> {
        if self.is_cash_disposal(order, price)
            && let AccountAny::Cash(account) = &self.account
        {
            return account
                .calculate_balance_locked(self.instrument, OrderSide::Buy, quantity, -price, None)
                .map(|amount| -amount)
                .map_err(|e| e.to_string());
        }

        // Match open_cash_fees: reserve against an order's price or trigger.
        // An unpriced market buy uses a quote for the principal check. The
        // cash account checks the actual fill cost including commission.
        if order.is_buy()
            && (order.price().is_some() || order.trigger_price().is_some())
            && matches!(self.instrument, InstrumentAny::Equity(_))
            && let AccountAny::Cash(account) = &self.account
            && let Some(model) = self.engine.cash_fees.get(&self.instrument.id().venue)
        {
            let principal = account
                .calculate_balance_locked(self.instrument, OrderSide::Buy, quantity, price, None)
                .map_err(|e| e.to_string())?;
            let fee = model
                .estimate_commission(order, quantity, price, self.instrument)
                .map_err(|e| e.to_string())?;
            return principal
                .checked_add(fee)
                .ok_or_else(|| "cash purchase and commission overflow".to_string());
        }

        self.instrument
            .try_calculate_notional_value(quantity, price, None)
            .map_err(|e| e.to_string())
    }

    // A wallet locks the quote amount of a quote-quantity buy, and the notional of any other buy
    // rounded up at the observed balance precision, so that amount is checked and reserved.
    // Without an observed balance in the funding currency, the buy is checked against zero free
    // balance
    fn wallet_buy_funding(
        &self,
        order: &OrderAny,
        quantity: Quantity,
        price: Price,
        notional_currency: Currency,
    ) -> Option<Result<Money, String>> {
        let AccountAny::Wallet(wallet) = &self.account else {
            return None;
        };

        if !order.is_buy() {
            return None;
        }

        if order.is_quote_quantity() {
            let quote_currency = self.instrument.quote_currency();
            let currency = wallet
                .balance_total(Some(quote_currency))
                .map_or(quote_currency, |observed| observed.currency);
            return Some(
                Money::from_quantity(order.leaves_qty(), currency).map_err(|e| e.to_string()),
            );
        }

        wallet.balance_total(Some(notional_currency))?;
        Some(
            wallet
                .calculate_balance_locked(self.instrument, OrderSide::Buy, quantity, price, None)
                .map_err(|e| e.to_string()),
        )
    }

    fn balance_increase(
        &mut self,
        order: &OrderAny,
        impact: Money,
        original: Option<(Price, Quantity, bool)>,
    ) -> Result<Money, ()> {
        let Some((price, quantity, was_reducing)) = original else {
            return Ok(impact);
        };

        let previous = if was_reducing {
            Ok(Money::zero(impact.currency))
        } else if let AccountAny::Betting(betting) = &mut self.account {
            betting
                .calculate_balance_locked(
                    self.instrument,
                    order.order_side(),
                    quantity,
                    price,
                    None,
                )
                .map_err(|e| e.to_string())
        } else if let Some(funding) = self.check.original(order).and_then(|original| {
            self.wallet_buy_funding(original, quantity, price, impact.currency)
        }) {
            funding
        } else {
            self.notional_value(order, quantity, price)
        }
        .map_err(|detail| {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::NotionalCalculationFailed { detail }.to_string(),
            );
        })?;

        let cash_disposal = matches!(self.account, AccountAny::Cash(_))
            && order.is_sell()
            && (impact.is_negative() || price.is_negative());

        let previous = if cash_disposal { -previous } else { previous };
        let is_debit =
            order.is_buy() || matches!(self.account, AccountAny::Betting(_)) || cash_disposal;

        let current = if is_debit { -impact } else { impact };
        let increase = self
            .engine
            .check_risk_increase(self.check, order, current, previous)
            .ok_or(())?;
        Ok(if is_debit { -increase } else { increase })
    }

    fn check_cumulative_balance(
        &mut self,
        order: &OrderAny,
        required: Money,
        is_debit: bool,
    ) -> bool {
        let (current, other) = if is_debit {
            (self.cum_notional_buy, self.cum_notional_sell)
        } else {
            (self.cum_notional_sell, self.cum_notional_buy)
        };

        let Ok(current) = current
            .map(|amount| self.account_currency_amount(order, amount, OrderSide::Sell))
            .transpose()
        else {
            return false;
        };

        let Ok(other) = other
            .map(|amount| self.account_currency_amount(order, amount, OrderSide::Sell))
            .transpose()
        else {
            return false;
        };

        let cumulative = if is_debit {
            &mut self.cum_notional_buy
        } else {
            &mut self.cum_notional_sell
        };

        *cumulative = current;

        if !self
            .engine
            .accumulate_notional(self.check, order, cumulative, required)
        {
            return false;
        }

        if self.engine.config.debug {
            log::debug!(
                "Cumulative balance required for {}: {cumulative:?}",
                order.order_side()
            );
        }

        let cumulative = *cumulative;

        let Ok(mut free) = self.balance_free(order, required.currency) else {
            return false;
        };

        if let Some(other) = other.filter(|amount| amount.currency == required.currency) {
            let Ok(remaining) = self.deduct_reservation(order, free, other) else {
                return false;
            };

            free = remaining;
        }

        if !self.allow_borrowing
            && let Some(total) = cumulative
            && total > free
        {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::CumulativeNotionalExceedsFreeBalance {
                    free_balance: free,
                    cumulative_notional: total,
                }
                .to_string(),
            );

            return false;
        }

        self.reserve_balance(order, required);
        true
    }

    fn account_currency_amount(
        &self,
        order: &OrderAny,
        amount: Money,
        side: OrderSide,
    ) -> Result<Money, ()> {
        let Some(currency) = self.account.base_currency() else {
            return Ok(amount);
        };

        if amount.currency == currency {
            return Ok(amount);
        }

        if amount.is_zero() {
            return Ok(Money::zero(currency));
        }

        // Match the portfolio's order-funding conversion convention
        let price_type = match side {
            OrderSide::Buy => PriceType::Bid,
            OrderSide::Sell => PriceType::Ask,
        };

        let key = (amount.currency, side);
        let window = self.engine.market_price_window().or_else(|| {
            (self.instrument.id().venue.as_str() == "MOEX").then(|| {
                (
                    UnixNanos::default(),
                    self.engine.clock.borrow().timestamp_ns(),
                )
            })
        });
        let xrate = if let Some((start, end)) = window {
            // A rate cached by an earlier order may have expired before this check.
            self.engine.cache.borrow().try_get_xrate_in_window(
                self.instrument.id().venue,
                amount.currency,
                currency,
                price_type,
                start,
                end,
            )
        } else {
            let cached = self
                .xrates
                .borrow()
                .as_ref()
                .and_then(|xrates| xrates.get(&key).copied());

            match cached {
                Some(xrate) => Ok(Some(xrate)),
                None => {
                    let xrate = self.engine.cache.borrow().try_get_xrate(
                        self.instrument.id().venue,
                        amount.currency,
                        currency,
                        price_type,
                    );

                    if let Ok(Some(rate)) = &xrate {
                        self.xrates
                            .borrow_mut()
                            .get_or_insert_with(AHashMap::new)
                            .insert(key, *rate);
                    }

                    xrate
                }
            }
        };

        xrate
            .map_err(|e| e.to_string())
            .and_then(|xrate| {
                let xrate = xrate.ok_or_else(|| {
                    format!("No exchange rate from {} to {currency}", amount.currency)
                })?;

                let value = amount.as_decimal().checked_mul(xrate).ok_or_else(|| {
                    "Account currency conversion exceeds Decimal bounds".to_string()
                })?;

                Money::from_decimal_native(value, currency).map_err(|e| e.to_string())
            })
            .map_err(|e| {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::ValidationFailed {
                        detail: format!("Account currency conversion failed: {e}"),
                    }
                    .to_string(),
                );
            })
    }

    fn check_asset_balance(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        original: Option<(Price, Quantity, bool)>,
        reducing: bool,
    ) -> bool {
        let Some(base_currency) = self.cash_asset else {
            return true;
        };

        let quantity = match original {
            Some((_, previous, false)) => quantity.saturating_sub(previous),
            _ => quantity,
        };

        let currency = self
            .account
            .balance_total(Some(base_currency))
            .map_or(base_currency, |balance| balance.currency);

        let cash_value = match Money::from_quantity(quantity, currency) {
            Ok(value) => value,
            Err(e) => {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::QuantityConversionFailed {
                        detail: e.to_string(),
                    }
                    .to_string(),
                );

                return false;
            }
        };

        if reducing {
            if !self.engine.accumulate_notional(
                self.check,
                order,
                &mut self.cum_notional_sell,
                cash_value,
            ) {
                return false;
            }

            self.reserve_balance(order, cash_value);
            return true;
        }

        let Ok(cash_value) = self.account_currency_amount(order, cash_value, OrderSide::Sell)
        else {
            return false;
        };

        self.check_cumulative_balance(order, cash_value, false)
    }
}

// Returns cash and wallet accounts for sell-balance checks; margin and betting accounts
// follow their own sell paths.
fn cash_or_wallet_account(account: &AccountAny) -> Option<&dyn Account> {
    match account {
        AccountAny::Cash(cash) => Some(cash),
        AccountAny::Wallet(wallet) => Some(wallet),
        AccountAny::Margin(_) | AccountAny::Betting(_) => None,
    }
}

#[cfg(test)]
mod tests;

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
//! Checked translation of native commands to the existing bond collateral ledger.
//! This is a preparation boundary, not an execution client or order matcher.

use std::{cell::RefCell, fmt::Debug, rc::Rc};

use ahash::AHashSet;
use anyhow::Context;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderSide, OrderStatus, OrderType, TimeInForce, TriggerType},
    events::OrderEventAny,
    financial::{
        ExactMoney, FinancialAction, FinancialEvent, FinancialProjection, FinancialScope,
        PublishedBondQuote, ReservedBondOrder, TermsBook,
    },
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, TradeId, TraderId,
    },
    instruments::Bond,
    orders::{Order, OrderAny},
    types::Price,
};
use rust_decimal::Decimal;

use super::{CancelOrder, SubmitOrder, TradingCommand};
use crate::{cache::Cache, msgbus};

/// Trusted command lane identity. The caller binds this to the account's
/// financial projection and validates ownership before constructing the lane.
#[derive(Clone, Debug)]
pub struct BondCommandLane {
    pub scope: FinancialScope,
    pub trader_id: TraderId,
    pub strategy_id: StrategyId,
    pub client_id: Option<ClientId>,
}

/// Runtime configuration for one strategy and issue on an isolated simulated wallet.
/// Routes for the same wallet share a projection. The evidence provider stays local.
#[derive(Clone)]
pub struct SandboxBondRoute {
    pub instrument: InstrumentId,
    pub account: AccountId,
    pub projection: Rc<RefCell<FinancialProjection>>,
    pub lane: BondCommandLane,
    pub book: Rc<TermsBook>,
    pub evidence: Rc<dyn BondStrategyEvidence>,
    pub max_age_ns: u64,
}

impl Debug for SandboxBondRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(SandboxBondRoute))
            .field("instrument", &self.instrument)
            .field("strategy", &self.lane.strategy_id)
            .finish_non_exhaustive()
    }
}

/// Explicit event clock, evidence and optimistic revision for a single command.
#[derive(Clone, Debug)]
pub struct BondCommandClock {
    pub at: UnixNanos,
    pub sequence: u64,
    pub expected_revision: u64,
    pub source_sha256: String,
}

impl BondCommandClock {
    /// Build a command at the current revision, after processing all due deadlines.
    ///
    /// # Errors
    /// Returns an error if settlement or expiry is due or the sequence would overflow.
    pub fn next(
        projection: &FinancialProjection,
        now: UnixNanos,
        source_sha256: String,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            projection.next_bond_deadline().is_none_or(|at| now < at),
            "process due bond deadline before native command"
        );
        Ok(Self {
            at: now,
            sequence: projection
                .last_sequence()
                .unwrap_or(0)
                .checked_add(1)
                .context("bond command sequence overflow")?,
            expected_revision: projection.revision(),
            source_sha256,
        })
    }
}

/// Explicit, independently sourced execution inputs. No market data or
/// settlement terms are synthesized from a limit order.
#[derive(Clone, Debug)]
pub struct NativeBondExecution {
    pub command_id: UUID4,
    pub instrument: InstrumentId,
    pub client_order_id: ClientOrderId,
    pub trade_id: TradeId,
    pub quote: PublishedBondQuote,
    pub commission: ExactMoney,
    pub source_sha256: String,
    pub max_age_ns: u64,
}

/// A marketable reserved order (or slice) at a single executable price.
#[derive(Debug)]
pub struct BondExecutionCandidate<'a> {
    pub instrument: InstrumentId,
    pub client_order_id: ClientOrderId,
    pub reservation: &'a ReservedBondOrder,
    pub clean_price: Price,
    /// Exact native units requested for this fill, not the remaining order size.
    pub quantity: Decimal,
    pub now: UnixNanos,
}

/// One published validity window for DAY orders in a single bond.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BondDaySession {
    pub instrument: InstrumentId,
    pub opens_at: UnixNanos,
    pub closes_at: UnixNanos,
    pub available_at: UnixNanos,
    pub source_sha256: String,
}

/// Validated, ordered DAY windows for one calculated bond route.
#[derive(Clone, Debug)]
pub struct BondDaySchedule {
    instrument: InstrumentId,
    sessions: Vec<BondDaySession>,
}

impl BondDaySchedule {
    /// Validate a single listing's published windows without assuming a trading calendar.
    ///
    /// # Errors
    /// Returns an error if windows are absent, unsourced, late, unordered or overlapping.
    pub fn new(instrument: InstrumentId, sessions: Vec<BondDaySession>) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !sessions.is_empty()
                && sessions.iter().all(|row| {
                    row.instrument == instrument
                        && !row.available_at.is_zero()
                        && row.available_at <= row.opens_at
                        && row.opens_at < row.closes_at
                        && row.source_sha256.len() == 64
                        && row
                            .source_sha256
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                })
                && sessions
                    .windows(2)
                    .all(|pair| pair[0].closes_at <= pair[1].opens_at),
            "invalid or overlapping bond DAY session"
        );
        Ok(Self {
            instrument,
            sessions,
        })
    }

    /// Listing whose orders can use this schedule.
    #[must_use]
    pub fn instrument(&self) -> InstrumentId {
        self.instrument
    }

    /// Return the published session that includes submission or trigger release.
    ///
    /// # Errors
    /// Returns an error if the listing differs or the timestamp falls outside all sessions.
    pub fn session(
        &self,
        instrument: InstrumentId,
        at: UnixNanos,
    ) -> anyhow::Result<&BondDaySession> {
        let index = self.sessions.partition_point(|row| row.closes_at <= at);
        self.sessions
            .get(index)
            .filter(|row| instrument == self.instrument && row.opens_at <= at)
            .context("no published bond DAY session at submission")
    }
}

/// Independently supplied settlement-date quote and fee ceiling.
#[derive(Clone, Debug)]
pub struct BondSubmissionEvidence {
    pub quote: PublishedBondQuote,
    pub fee_bound: ExactMoney,
    pub source_sha256: String,
}

/// A trusted point-in-time evidence source, configured before simulation.
/// Implementations must not use future publications or synthesize missing
/// settlement terms. No broker interaction is authorized by this trait.
pub trait BondStrategyEvidence {
    /// Optional published DAY windows for this route. GTD needs no calendar.
    fn day_schedule(&self) -> Option<&BondDaySchedule> {
        None
    }

    /// Resolve terms for an indicative limit without constructing an order.
    /// Only published evidence at the supplied simulation time is eligible.
    ///
    /// # Errors
    /// Returns an error if the source cannot price this issue at this time.
    fn limit_terms(
        &self,
        _instrument: InstrumentId,
        _price: Price,
        _now: UnixNanos,
    ) -> anyhow::Result<(&TermsBook, PublishedBondQuote, ExactMoney)> {
        anyhow::bail!("bond limit preview unavailable")
    }

    /// Resolve quote and fee evidence visible when `RiskEngine` handles a submit.
    ///
    /// # Errors
    /// Returns an error if the evidence is absent or not applicable.
    fn submission(
        &self,
        command: &SubmitOrder,
        now: UnixNanos,
    ) -> anyhow::Result<BondSubmissionEvidence>;

    /// Reprice an existing reservation with its remaining commission budget.
    ///
    /// # Errors
    /// Returns an error if the provider cannot verify the new terms or fee.
    fn replacement(
        &self,
        _order: &ReservedBondOrder,
        _price: Price,
        _remaining: Decimal,
        _now: UnixNanos,
    ) -> anyhow::Result<PublishedBondQuote> {
        anyhow::bail!("bond replacement evidence unavailable")
    }

    /// Explicit opt-in; existing manual providers are not inspected by the
    /// automatic scheduler, even when registered on an L3 venue.
    fn automatic_execution_enabled(&self) -> bool {
        false
    }

    /// Opt in to partial and successive price-level fills. Existing evidence
    /// providers remain full-fill only unless they support per-slice fees and IDs.
    fn partial_execution_enabled(&self) -> bool {
        false
    }

    /// Opt in to automatic execution using independently sourced settlement
    /// quote, fees and stable execution identities. None leaves the order open.
    /// The default preserves explicit/manual execution for existing providers.
    /// # Errors
    /// Returns an error if the evidence source detects invalid data.
    fn execution(
        &self,
        _candidate: &BondExecutionCandidate<'_>,
    ) -> anyhow::Result<Option<NativeBondExecution>> {
        Ok(None)
    }

    /// Provide the retained source digest for a cancellation command.
    ///
    /// # Errors
    /// Returns an error if cancellation evidence cannot be authenticated.
    fn cancellation(&self, command: &CancelOrder) -> anyhow::Result<String>;
}

impl BondCommandLane {
    /// Resolve a cached direct limit or a locally released bond trigger for dated admission.
    /// The original stop and its release stay intact in the native cache.
    ///
    /// # Errors
    /// Returns an error if the order, command, release history or clock disagree.
    pub fn resolve_cached_submit(
        &self,
        cache: &Cache,
        command: &SubmitOrder,
        now: UnixNanos,
    ) -> anyhow::Result<SubmitOrder> {
        let id = command.client_order_id;
        let order = cache.try_order_owned(&id)?;
        anyhow::ensure!(
            cache.position_id(&id).copied() == command.position_id
                && cache.client_id(&id).copied() == command.client_id,
            "bond command differs from cached ownership"
        );

        if order.status() == OrderStatus::Initialized {
            anyhow::ensure!(
                order.init_event() == &command.order_init,
                "bond command differs from cached initialization"
            );
            return Ok(command.clone());
        }
        let [
            OrderEventAny::Initialized(stop),
            ..,
            OrderEventAny::Initialized(limit),
            OrderEventAny::Released(release),
        ] = order.events_ref()
        else {
            anyhow::bail!("missing bond stop release history");
        };
        self.check_owner(command.trader_id, command.strategy_id, command.client_id)?;
        anyhow::ensure!(
            order.status() == OrderStatus::Released
                && order.venue_order_id().is_none()
                && order.filled_qty().is_zero()
                && matches!(
                    stop.order_type,
                    OrderType::StopLimit | OrderType::LimitIfTouched
                )
                && stop.emulation_trigger == Some(TriggerType::BidAsk)
                && stop.ts_init <= command.ts_init
                && command.ts_init <= limit.ts_init
                && limit.ts_init <= release.ts_event
                && release.ts_event <= now
                && release.causation_id == Some(command.command_id)
                && limit == &command.order_init
                && limit.trigger_instrument_id == Some(command.instrument_id)
                && cache.supports_calculated_bond_tif(
                    command.instrument_id,
                    command.strategy_id,
                    command.client_id,
                    limit.time_in_force,
                )
                && cache.can_release_order(command.client_id, &order),
            "bond stop release differs from cached submission"
        );
        // Native replay verifies the exact stop-to-limit transformation including any edits.
        OrderAny::from_events(order.events_ref().to_vec())?;
        let mut resolved = command.clone();
        resolved.order_init.trigger_instrument_id = None;
        resolved.ts_init = release.ts_event;
        Ok(resolved)
    }

    fn check_owner(
        &self,
        trader: TraderId,
        strategy: StrategyId,
        client: Option<ClientId>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            (self.scope.environment == "backtest"
                || (self.scope.environment == "sandbox" && self.client_id.is_some()))
                && trader == self.trader_id
                && strategy == self.strategy_id
                && client == self.client_id,
            "bond command owner or environment mismatch"
        );
        Ok(())
    }

    fn order_key(&self, instrument: InstrumentId, id: ClientOrderId) -> anyhow::Result<String> {
        // A tuple encoding avoids delimiter collisions between native identifiers.
        let value = serde_json::to_string(&(
            self.trader_id,
            self.strategy_id,
            self.client_id,
            instrument,
            id,
        ))?;
        anyhow::ensure!(value.len() <= 512, "bond order identity too long");
        Ok(value)
    }

    fn position_key(&self, instrument: InstrumentId, id: PositionId) -> anyhow::Result<String> {
        let value = serde_json::to_string(&(
            self.trader_id,
            self.strategy_id,
            self.client_id,
            instrument,
            id,
        ))?;
        anyhow::ensure!(value.len() <= 512, "bond position identity too long");
        Ok(value)
    }

    /// Re-reserve the unfilled balance with the original order provenance and deadline.
    ///
    /// # Errors
    /// Returns an error if the order is unknown, a deadline is due or the clock is invalid.
    pub fn replacement_event(
        &self,
        projection: &FinancialProjection,
        command: &super::ModifyOrder,
        limit: PublishedBondQuote,
        remaining: Decimal,
        now: UnixNanos,
    ) -> anyhow::Result<FinancialEvent> {
        self.check_owner(command.trader_id, command.strategy_id, command.client_id)?;
        let order_id = self.order_key(command.instrument_id, command.client_order_id)?;
        let order = projection
            .reserved_bond_order(&order_id)
            .context("unknown bond replacement")?;
        let clock = BondCommandClock::next(projection, now, order.source_sha256.clone())?;
        anyhow::ensure!(
            &self.scope == projection.scope()
                && command.ts_init <= now
                && command.params.is_none()
                && command.trigger_price.is_none()
                && limit.trade_at == now
                && limit.instrument == command.instrument_id
                && command
                    .price
                    .map_or(order.limit.clean_percent, |p| p.as_decimal())
                    == limit.clean_percent,
            "invalid bond replacement terms"
        );
        self.event(
            command.command_id,
            &clock,
            FinancialAction::ReplaceBondOrder {
                order_id,
                expected_sequence: order.reservation_sequence,
                limit,
                quantity: remaining,
                fee_bound: order.fee_bound,
            },
        )
    }

    fn event(
        &self,
        command: UUID4,
        clock: &BondCommandClock,
        action: FinancialAction,
    ) -> anyhow::Result<FinancialEvent> {
        anyhow::ensure!(
            !clock.at.is_zero()
                && clock.sequence > 0
                && clock.source_sha256.len() == 64
                && clock
                    .source_sha256
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
            "invalid bond command clock or evidence digest"
        );
        Ok(FinancialEvent {
            scope: self.scope.clone(),
            event_id: format!("bond-command:{command}"),
            source_sha256: clock.source_sha256.clone(),
            effective_at: clock.at,
            available_at: clock.at,
            sequence: clock.sequence,
            expected_revision: clock.expected_revision,
            action,
        })
    }

    /// Translate an explicit-position, full-fill GTD limit order. Unsupported
    /// instructions are rejected; no default calendar, ACI or fee is invented.
    /// The order owner must cancel at expiration before advancing the ledger.
    ///
    /// # Errors
    /// Returns an error if it encounters mismatched native identity, unsupported order
    /// instructions, incorrect quotation, fee, quantity, publication or expiration.
    pub fn submit_event(
        &self,
        command: &SubmitOrder,
        bond: &Bond,
        book: &TermsBook,
        limit: PublishedBondQuote,
        fee_bound: ExactMoney,
        clock: &BondCommandClock,
    ) -> anyhow::Result<FinancialEvent> {
        self.submit_event_with_schedule(command, bond, book, limit, fee_bound, clock, None)
    }

    /// Reserve a GTD or DAY limit using the route's published session at admission.
    /// The native order retains its original time in force and explicit expiry.
    ///
    /// # Errors
    /// Returns an error if instructions or evidence are invalid or expiry follows settlement.
    #[expect(clippy::too_many_arguments)]
    pub fn submit_event_with_schedule(
        &self,
        command: &SubmitOrder,
        bond: &Bond,
        book: &TermsBook,
        limit: PublishedBondQuote,
        fee_bound: ExactMoney,
        clock: &BondCommandClock,
        schedule: Option<&BondDaySchedule>,
    ) -> anyhow::Result<FinancialEvent> {
        self.check_owner(command.trader_id, command.strategy_id, command.client_id)?;
        let init = &command.order_init;
        anyhow::ensure!(
            command.instrument_id == bond.id()
                && command.instrument_id == init.instrument_id
                && command.client_order_id == init.client_order_id
                && command.trader_id == init.trader_id
                && command.strategy_id == init.strategy_id
                && limit.instrument == bond.id(),
            "bond submit identity mismatch"
        );
        anyhow::ensure!(
            init.ts_event <= init.ts_init
                && init.ts_init <= command.ts_init
                && command.ts_init <= clock.at
                && limit.trade_at == clock.at,
            "invalid bond submit chronology"
        );
        // Bond sales reserve only settled, unencumbered long title.
        anyhow::ensure!(
            command.params.is_none()
                && command.exec_algorithm_id.is_none()
                && !init.reconciliation
                && !init.post_only
                && (!init.reduce_only || init.order_side == OrderSide::Sell)
                && !init.quote_quantity
                && init.activation_price.is_none()
                && init.trigger_price.is_none()
                && init.trigger_type.is_none()
                && init.limit_offset.is_none()
                && init.trailing_offset.is_none()
                && init.trailing_offset_type.is_none()
                && init.display_qty.is_none()
                && init.emulation_trigger.is_none()
                && init.trigger_instrument_id.is_none()
                && init.contingency_type.is_none()
                && init.order_list_id.is_none()
                && init.linked_order_ids.as_ref().is_none_or(Vec::is_empty)
                && init.parent_order_id.is_none()
                && init.exec_algorithm_id.is_none()
                && init.exec_algorithm_params.is_none()
                && init.exec_spawn_id.is_none(),
            "unsupported native bond instructions"
        );
        anyhow::ensure!(init.order_type == OrderType::Limit, "expected a bond limit");
        let expiration = match (init.time_in_force, init.expire_time) {
            (TimeInForce::Gtd, Some(at)) => at,
            (TimeInForce::Day, None) => {
                schedule
                    .context("missing bond DAY schedule")?
                    .session(command.instrument_id, clock.at)?
                    .closes_at
            }
            _ => anyhow::bail!("bond limit requires DAY or an explicit GTD deadline"),
        };
        anyhow::ensure!(
            clock.at < expiration && expiration <= limit.settlement_at,
            "bond order expires outside its settlement window"
        );
        let price = init.price.context("missing bond clean limit price")?;
        anyhow::ensure!(
            price.as_decimal() == limit.clean_percent,
            "native limit differs from published clean quote"
        );
        let position = command
            .position_id
            .context("explicit bond position cycle required")?;
        let quantity = init.quantity.as_decimal();
        bond.order_economics(book, &limit, init.order_side, quantity, fee_bound)?;
        let delta = match init.order_side {
            OrderSide::Buy => quantity,
            OrderSide::Sell => -quantity,
        };
        self.event(
            command.command_id,
            clock,
            FinancialAction::ReserveBondOrder {
                order_id: self.order_key(command.instrument_id, command.client_order_id)?,
                position_id: self.position_key(command.instrument_id, position)?,
                bond: bond.clone(),
                limit,
                delta,
                fee_bound,
                expires_at: Some(expiration),
            },
        )
    }

    /// Snapshot a cancellation group before any wallet mutation or callback.
    /// Batch order is retained. Cancel-all targets use stable client order ID order.
    ///
    /// # Errors
    /// Returns an error if the envelope or any child conflicts with the owning lane,
    /// cached order identity or pending cancellation.
    pub fn plan_cancellations(
        &self,
        cache: &Cache,
        command: &TradingCommand,
        now: UnixNanos,
    ) -> anyhow::Result<Vec<CancelOrder>> {
        let trader = match command {
            TradingCommand::CancelOrders(batch) => batch.trader_id,
            TradingCommand::CancelAllOrders(all) => all.trader_id,
            _ => anyhow::bail!("expected bond cancellation group"),
        };
        let account = AccountId::new_checked(&self.scope.account)?;
        let client = command.client_id().or(self.client_id);
        self.check_owner(
            trader,
            command.strategy_id().context("missing strategy")?,
            client,
        )?;
        anyhow::ensure!(
            command.ts_init() <= now && command.params().is_none(),
            "unsupported bond cancellation group parameters or time"
        );
        let mut children = match command {
            TradingCommand::CancelAllOrders(all) => {
                let mut selected = Vec::new();

                for order in cache.orders_open(
                    None,
                    Some(&all.instrument_id),
                    Some(&self.strategy_id),
                    Some(&account),
                    all.order_side,
                ) {
                    if order.is_pending_cancel() {
                        continue;
                    }
                    let child = CancelOrder::new(
                        trader,
                        client,
                        self.strategy_id,
                        all.instrument_id,
                        order.client_order_id(),
                        order.venue_order_id(),
                        UUID4::new(),
                        all.ts_init,
                        None,
                        all.correlation_id.or(Some(all.command_id)),
                        Some(all.command_id),
                    );
                    selected.push(child);
                }
                selected.sort_unstable_by_key(|cmd| cmd.client_order_id);
                selected
            }
            TradingCommand::CancelOrders(batch) => {
                anyhow::ensure!(!batch.cancels.is_empty(), "empty bond cancellation batch");
                batch.cancels.clone()
            }
            _ => anyhow::bail!("expected bond cancellation group"),
        };
        let mut ids = AHashSet::new();
        let mut commands = AHashSet::new();

        for child in &mut children {
            let id = child.client_order_id;
            let order = cache
                .order(&id)
                .context("missing bond cancellation target")?;
            anyhow::ensure!(
                ids.insert(id)
                    && commands.insert(child.command_id)
                    && child.trader_id == trader
                    && child.strategy_id == self.strategy_id
                    && child.instrument_id == command.instrument_id()
                    && child.client_id.or(client) == client
                    && child.ts_init == command.ts_init()
                    && child.params.is_none()
                    && order.is_open()
                    && order.account_id() == Some(account)
                    && order.trader_id() == trader
                    && order.strategy_id() == self.strategy_id
                    && order.instrument_id() == child.instrument_id
                    && cache.client_id(&id).copied() == client
                    && order.venue_order_id() == child.venue_order_id
                    && (!order.is_pending_cancel()
                        || matches!(order.last_event(), OrderEventAny::PendingCancel(request) if request.causation_id == Some(child.command_id))),
                "invalid bond cancellation target"
            );
            child.client_id = client;
        }
        Ok(children)
    }

    /// Translate cancellation of the unfilled remainder of a reserved bond order.
    /// The projection checks that the reservation still exists.
    ///
    /// # Errors
    /// Returns an error if it encounters wrong owner, future command clocks and unsupported
    /// broker IDs/params.
    pub fn cancel_event(
        &self,
        command: &CancelOrder,
        clock: &BondCommandClock,
    ) -> anyhow::Result<FinancialEvent> {
        self.check_owner(command.trader_id, command.strategy_id, command.client_id)?;
        anyhow::ensure!(
            command.ts_init <= clock.at
                && command.params.is_none()
                && command.venue_order_id.is_none(),
            "unsupported bond cancellation identity or clock"
        );
        self.event(
            command.command_id,
            clock,
            FinancialAction::CancelBondOrder {
                order_id: self.order_key(command.instrument_id, command.client_order_id)?,
            },
        )
    }

    /// Translate a typed execution identity to the existing reserved-order
    /// transition. The caller must supply confirmed execution evidence or
    /// atomically consume simulated liquidity before committing it.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent instrument, clocks or invalid event
    /// identity.
    #[expect(clippy::too_many_arguments)]
    pub fn execution_event(
        &self,
        command_id: UUID4,
        instrument: InstrumentId,
        client_order_id: ClientOrderId,
        trade_id: TradeId,
        quote: PublishedBondQuote,
        commission: ExactMoney,
        clock: &BondCommandClock,
    ) -> anyhow::Result<FinancialEvent> {
        self.check_owner(self.trader_id, self.strategy_id, self.client_id)?;
        anyhow::ensure!(
            quote.instrument == instrument && quote.trade_at == clock.at,
            "native bond execution identity or clock mismatch"
        );
        self.event(
            command_id,
            clock,
            FinancialAction::ExecuteReservedBondOrder {
                order_id: self.order_key(instrument, client_order_id)?,
                trade_id: trade_id.to_string(),
                quote,
                commission,
            },
        )
    }

    /// Build the same full or partial execution event for replay and sandbox fills.
    /// A partial quantity must leave a remainder, checked by the financial ledger.
    ///
    /// # Errors
    /// Returns an error if identity, time, quantity or source evidence is inconsistent.
    pub fn execution_slice_event(
        &self,
        fill: NativeBondExecution,
        partial: Option<Decimal>,
        clock: &BondCommandClock,
    ) -> anyhow::Result<FinancialEvent> {
        anyhow::ensure!(
            fill.source_sha256 == clock.source_sha256
                && partial.is_none_or(|qty| qty > Decimal::ZERO),
            "invalid bond execution slice"
        );
        let mut event = self.execution_event(
            fill.command_id,
            fill.instrument,
            fill.client_order_id,
            fill.trade_id,
            fill.quote,
            fill.commission,
            clock,
        )?;

        if let Some(quantity) = partial {
            let FinancialAction::ExecuteReservedBondOrder {
                order_id,
                trade_id,
                quote,
                commission,
            } = event.action
            else {
                anyhow::bail!("unexpected native bond execution action");
            };
            event.action = FinancialAction::PartiallyExecuteReservedBondOrder {
                order_id,
                trade_id,
                quote,
                commission,
                quantity,
            };
        }
        Ok(event)
    }

    /// Resolve a financial cycle only when a cached acquisition confirms the
    /// same native owner. Imported financial positions can have arbitrary keys.
    #[must_use]
    pub fn settled_position_owner(
        cache: &Cache,
        account: AccountId,
        instrument: InstrumentId,
        key: &str,
    ) -> Option<(StrategyId, PositionId)> {
        cache.dated_position_owner(account, instrument, key, OrderSide::Buy)
    }

    /// Returns the financial position identity for an explicit native cycle.
    ///
    /// # Errors
    /// Returns an error if it encounters an oversized encoded identity.
    pub fn financial_position_id(
        &self,
        instrument: InstrumentId,
        id: PositionId,
    ) -> anyhow::Result<String> {
        self.position_key(instrument, id)
    }

    /// Returns the financial order identity for confirmed execution reconciliation.
    ///
    /// # Errors
    /// Returns an error if it encounters an oversized encoded identity.
    pub fn financial_order_id(
        &self,
        instrument: InstrumentId,
        id: ClientOrderId,
    ) -> anyhow::Result<String> {
        self.order_key(instrument, id)
    }
}

/// Notify native subscribers after committing the financial and order projections.
/// Dispatching these observations through generic execution would post cash twice.
pub fn publish_bond_observations(events: &[OrderEventAny]) {
    for event in events {
        let topic = msgbus::switchboard::get_event_order_topic(event.strategy_id());
        msgbus::publish_order_event(topic, event);
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        events::OrderInitialized,
        financial::{
            CashAuthority, DatedTerms, FinancialProjection, MarginRates, MoneyTerms,
            QuoteConvention,
        },
        identifiers::Symbol,
        types::{Price, Quantity},
    };
    use rust_decimal::Decimal;

    use super::*;

    #[rstest::rstest]
    fn bond_day_sessions_require_published_disjoint_windows_for_one_issue() {
        let id = InstrumentId::from("OFZ.MOEX");
        let other = InstrumentId::from("OTHER.MOEX");
        let window = |opens_at: u64, closes_at: u64| BondDaySession {
            instrument: id,
            opens_at: opens_at.into(),
            closes_at: closes_at.into(),
            available_at: 1.into(),
            source_sha256: "f".repeat(64),
        };
        let build = |rows| BondDaySchedule::new(id, rows);
        let schedule = build(vec![window(2, 4), window(4, 6), window(7, 9)]).unwrap();

        for (at, close) in [(2_u64, 4_u64), (3, 4), (4, 6), (7, 9)] {
            assert_eq!(
                schedule.session(id, at.into()).unwrap().closes_at.as_u64(),
                close
            );
        }

        for at in [1_u64, 6, 9] {
            assert!(schedule.session(id, at.into()).is_err());
        }
        assert!(schedule.session(other, 2.into()).is_err());

        for invalid in [
            vec![],
            vec![window(2, 2)],
            vec![window(2, 4), window(3, 5)],
            vec![window(4, 6), window(2, 4)],
            vec![BondDaySession {
                instrument: other,
                ..window(2, 4)
            }],
            vec![BondDaySession {
                available_at: 0.into(),
                ..window(2, 4)
            }],
            vec![BondDaySession {
                available_at: 3.into(),
                ..window(2, 4)
            }],
            vec![BondDaySession {
                source_sha256: "z".repeat(64),
                ..window(2, 4)
            }],
        ] {
            assert!(build(invalid).is_err());
        }
    }

    #[rstest::rstest]
    fn everdeep_bond_native_commands_reserve_and_cancel() {
        let currency = "RUB".parse().unwrap();
        let instrument: InstrumentId = "OFZ.MOEX".parse().unwrap();
        let book = TermsBook::new(vec![DatedTerms {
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
            2_u64.into(),
            2_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let trader_id = TraderId::from("TRADER-001");
        let strategy_id = StrategyId::from("STRATEGY-001");
        let order_id = ClientOrderId::from("O-001");
        let lane = BondCommandLane {
            scope: FinancialScope {
                dataset: "fixture".into(),
                environment: "backtest".into(),
                account: "MOEX-001".into(),
            },
            trader_id,
            strategy_id,
            client_id: None,
        };
        let init = OrderInitialized {
            trader_id,
            strategy_id,
            instrument_id: instrument,
            client_order_id: order_id,
            order_side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: Quantity::from(2),
            time_in_force: TimeInForce::Gtd,
            price: Some(Price::from("99")),
            expire_time: Some(4_u64.into()),
            ts_event: 2_u64.into(),
            ts_init: 2_u64.into(),
            ..Default::default()
        };
        let submit = SubmitOrder::new(
            trader_id,
            None,
            strategy_id,
            instrument,
            order_id,
            init,
            None,
            Some(PositionId::from("P-001")),
            None,
            UUID4::from("00000000-0000-4000-8000-000000000001"),
            2_u64.into(),
            None,
            None,
        );
        let limit = PublishedBondQuote {
            instrument,
            terms_id: "bond".into(),
            trade_at: 2_u64.into(),
            settlement_at: 5_u64.into(),
            available_at: 2_u64.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let fee = ExactMoney {
            currency,
            amount_nanos: 1_000_000_000,
        };
        let clock = BondCommandClock {
            at: 2_u64.into(),
            sequence: 1,
            expected_revision: 0,
            source_sha256: "c".repeat(64),
        };
        let mut projection = FinancialProjection::new(
            lane.scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 2_000_000_000_000,
            }],
        )
        .unwrap();
        let mut wrong = submit.clone();
        wrong.order_init.quote_quantity = true;
        assert!(
            lane.submit_event(&wrong, &bond, &book, limit.clone(), fee, &clock)
                .is_err()
        );
        let event = lane
            .submit_event(&submit, &bond, &book, limit, fee, &clock)
            .unwrap();
        projection.apply(&book, event).unwrap();
        assert_eq!(
            projection.reserved_bond_order_cash(currency).unwrap(),
            1_609_680_000_000
        );
        let cancel = CancelOrder::new(
            trader_id,
            None,
            strategy_id,
            instrument,
            order_id,
            None,
            UUID4::from("00000000-0000-4000-8000-000000000002"),
            4_u64.into(),
            None,
            None,
            None,
        );
        let clock = BondCommandClock {
            at: 4_u64.into(),
            sequence: 2,
            expected_revision: 1,
            ..clock
        };
        let mut wrong = cancel.clone();
        wrong.strategy_id = StrategyId::from("OTHER-001");
        assert!(lane.cancel_event(&wrong, &clock).is_err());
        projection
            .apply(&book, lane.cancel_event(&cancel, &clock).unwrap())
            .unwrap();
        assert_eq!(projection.reserved_bond_order_cash(currency).unwrap(), 0);
        assert_eq!(projection.balance(currency), Some(2_000_000_000_000));
    }
}

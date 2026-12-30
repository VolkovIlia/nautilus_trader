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

//! Execution client trait definition.

use std::{fmt::Debug, future::Future, pin::Pin};

use anyhow::Context;
use async_trait::async_trait;
use indexmap::IndexMap;
use nautilus_core::{DurationNanos, Params, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::AccountAny,
    enums::{LiquiditySide, OmsType, TimeInForce},
    events::{AccountState, OrderAccepted, OrderSubmitted, OrderUpdated},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, StrategyId, Venue,
        VenueOrderId,
    },
    instruments::{InstrumentAny, bond::BondOrderEconomics},
    orders::OrderAny,
    position::Position,
    reports::{
        ExecutionFeeCorrectionDraft, ExecutionFillFact, ExecutionMassStatus, FillReport,
        OrderStatusReport, PositionStatusReport, mass_status::OptionDelivery,
    },
    types::{AccountBalance, MarginBalance, Money, Price, Quantity},
};
use rust_decimal::Decimal;

use super::log_not_implemented;
use crate::{
    cache::{ExecutionStreamCheck, OrderReleaseCheck},
    messages::execution::{
        BatchCancelOrders, BatchModifyOrders, CancelAllOrders, CancelOrder, GenerateFillReports,
        GenerateFillReportsBuilder, GenerateOrderStatusReport, GenerateOrderStatusReports,
        GenerateOrderStatusReportsBuilder, GeneratePositionStatusReports,
        GeneratePositionStatusReportsBuilder, ModifyOrder, QueryAccount, QueryOrder, SubmitOrder,
        SubmitOrderList, bond::SandboxBondRoute,
    },
};

/// Broker-verified opening state for a previously uninitialized native account.
#[derive(Clone, Debug)]
pub struct ExecutionStartupAccount {
    pub account: AccountAny,
    pub instruments: Vec<InstrumentAny>,
    pub positions: Vec<Position>,
}

/// Complete independent order list accepted locally before any member was dispatched.
#[derive(Clone, Debug)]
pub struct UndispatchedOrderList {
    pub id: OrderListId,
    /// Original ordered client order IDs and their initialization event IDs.
    pub members: Vec<(ClientOrderId, nautilus_core::UUID4)>,
}

/// Journal-scoped recovery from one broker observation pass. It never asserts
/// complete account history. Legacy clients may return facts without order reports.
#[derive(Clone, Debug)]
pub struct RetainedExecutionRecovery {
    pub orders: Option<Vec<OrderStatusReport>>,
    pub facts: Vec<ExecutionFillFact>,
    /// Account-scoped option payouts confirmed by the same broker cut.
    pub option_deliveries: Vec<OptionDelivery>,
}

/// Default maximum absolute position difference tolerated during reconciliation.
pub const DEFAULT_POSITION_RECONCILIATION_TOLERANCE: Decimal =
    Decimal::from_parts(1, 0, 0, false, 8);

/// Owned report collection with a core-thread continuation.
///
/// Only `collection` runs on a worker. After the worker terminates, `finish` uses the caller's
/// core state to complete reports without moving the live client or cache.
#[must_use]
pub struct ExecutionReportTask<T> {
    /// Worker-safe collection, including decoding and report construction.
    pub collection: Pin<Box<dyn Future<Output = ()> + Send>>,
    /// Synchronous core-thread finalization after the collection worker is joined.
    pub finish: Box<dyn FnOnce() -> anyhow::Result<T>>,
}

impl<T> Debug for ExecutionReportTask<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct(stringify!(ExecutionReportTask))
            .finish_non_exhaustive()
    }
}

impl<T: 'static> ExecutionReportTask<T> {
    /// Creates an owned collection and a synchronous core-thread continuation.
    ///
    /// The collection must not access the live cache. Neither phase may apply execution events.
    /// The continuation runs only after the worker terminates; canceled collections never run it.
    ///
    /// Finalization propagates collection errors without calling the continuation. It also returns
    /// an error if collection is unfinished or stopped without a result.
    pub fn new<C, F, M>(collection: F, finish: M) -> Self
    where
        C: Send + 'static,
        F: Future<Output = anyhow::Result<C>> + Send + 'static,
        M: FnOnce(C) -> anyhow::Result<T> + 'static,
    {
        let (sender, mut receiver) = futures::channel::oneshot::channel();
        Self {
            collection: Box::pin(async move {
                let _ = sender.send(collection.await);
            }),
            finish: Box::new(move || {
                let collected = receiver
                    .try_recv()
                    .context("report collection stopped without a result")?
                    .context("report collection has not finished")??;
                finish(collected)
            }),
        }
    }
}

/// Defines the interface for an execution client managing order operations.
///
/// # Thread Safety
///
/// Client instances are not intended to be sent across threads. The `?Send` bound
/// allows implementations to hold non-Send state for any Python interop.
#[async_trait(?Send)]
pub trait ExecutionClient {
    /// Reports connection status for the configured execution client.
    ///
    /// Live clients report `true` only after establishing a session and `false` after a
    /// successful disconnect. When the client tracks transport readiness, it reports `false`
    /// while a required transport is down or recovering.
    ///
    /// The client can report `false` while it still owns session resources. Await a successful
    /// [`Self::disconnect`] to confirm teardown.
    fn is_connected(&self) -> bool;

    fn client_id(&self) -> ClientId;

    fn account_id(&self) -> AccountId;

    fn venue(&self) -> Venue;

    fn oms_type(&self) -> OmsType;

    fn get_account(&self) -> Option<AccountAny>;

    /// Whether standalone reduce-only orders need an owned NETTING position
    /// linked before risk admission when the strategy omits the target.
    fn requires_netting_reduction_target(&self) -> bool {
        false
    }

    /// Supplies a local stream readiness check for strategies at registration.
    /// Clients without a private stream readiness signal leave this unset.
    fn execution_stream_check(&self) -> Option<ExecutionStreamCheck> {
        None
    }

    /// Supplies a non-blocking local check for the order emulator at registration.
    /// Returning false from the check leaves the order held for the next match.
    fn order_release_check(&self) -> Option<OrderReleaseCheck> {
        None
    }

    /// Whether a local worker still owns dispatch and status resolution for
    /// this exact order command. Live reconciliation defers timeout retries
    /// while the worker is active. A retained request alone is insufficient.
    /// Implementations must not block or perform I/O.
    fn is_order_command_active(&self, _order: &OrderAny) -> bool {
        false
    }

    /// Returns whether unacknowledged orders require venue evidence before local closure.
    ///
    /// `LiveNode` registers this requirement with the live execution manager automatically.
    /// Registered clients retain these orders after recovery exhaustion, even when local timeout
    /// or missing-order resolution is enabled.
    fn retain_unresolved_submissions(&self) -> bool {
        false
    }

    /// Returns venue order ID histories for startup reconciliation, keyed by client order ID.
    ///
    /// Each history covers one proven logical order: at least two IDs, oldest first and current last.
    ///
    /// - Reports share a client order ID and exclude cached orders and indexed venue IDs.
    /// - Previous reports are closed and contribute only fills and ID history.
    /// - The current report is open, with logical quantity and cumulative fills.
    /// - Its acceptance time is no later than any fill in the history.
    ///
    /// The live execution manager consumes these histories. Defaults to `None`; overrides must not
    /// change client state.
    fn venue_order_ids(
        &self,
        _mass_status: &ExecutionMassStatus,
    ) -> Option<IndexMap<ClientOrderId, Vec<VenueOrderId>>> {
        None
    }

    /// Returns the maximum absolute position difference tolerated during reconciliation.
    fn position_reconciliation_tolerance(&self) -> Decimal {
        DEFAULT_POSITION_RECONCILIATION_TOLERANCE
    }

    /// Returns whether reconciliation may raise the order quantity so this fill can apply.
    ///
    /// The default is `false`, so an overfill stays rejected when `allow_overfills` is disabled.
    /// An override must not change client state. The engine raises the quantity to the order's
    /// filled quantity plus this fill, then applies the fill unchanged.
    fn allows_reconciliation_overfill(&self, _order: &OrderAny, _report: &FillReport) -> bool {
        false
    }

    /// Returns whether order status reconciliation requires authoritative fills.
    ///
    /// When true, order status alone cannot create inferred fills. Missing executions and dependent
    /// status transitions wait for venue fills from private updates or reconciliation. Defaults to
    /// `false`. Position-only synthetic corrections are unaffected.
    fn requires_authoritative_fills(&self) -> bool {
        false
    }

    /// Whether legacy fill reports must be backed by an independently admitted
    /// execution fact with a final commission before they can change state.
    ///
    /// Clients opting into this contract must publish their facts before fill
    /// reports. This does not change legacy behavior for other venues.
    fn requires_durable_execution_facts(&self) -> bool {
        false
    }

    /// Optional instrument for quantity-only fills on a broker-reported cash account.
    /// Requires durable execution facts and native netting. Final fees must arrive
    /// as a stronger observation of the same execution.
    fn deferred_cash_fill_instrument(&self) -> Option<InstrumentId> {
        None
    }

    /// Whether this instrument accepts quantity-only cash fills pending final fees.
    /// Multi-instrument clients must check membership in their verified account scope.
    fn supports_deferred_cash_fill(&self, instrument: InstrumentId) -> bool {
        self.deferred_cash_fill_instrument() == Some(instrument)
    }

    /// Optional futures contract for quantity-only fills on a broker-reported margin account.
    /// Requires durable execution facts and native netting. The broker supplies collateral
    /// and cash balances independently of the trade notional.
    fn deferred_futures_fill_instrument(&self) -> Option<InstrumentId> {
        None
    }

    /// Whether a broker-reported margin account can apply this contract's
    /// confirmed fills while final fees are pending. Clients covering several
    /// contracts must validate membership in the verified futures scope.
    fn supports_deferred_futures_fill(&self, instrument: InstrumentId) -> bool {
        self.deferred_futures_fill_instrument() == Some(instrument)
    }

    /// Whether this premium option can receive long-only fills pending final fees
    /// on a broker-reported margin account. Requires durable execution facts,
    /// netting and independent broker reporting of premiums and collateral.
    fn supports_deferred_margin_option_fill(&self, _instrument: InstrumentId) -> bool {
        false
    }

    /// Returns whether this client can execute orders for the given instrument venue.
    ///
    /// Single-venue clients should use the default behavior. Routing execution providers can
    /// override this when their client venue identifies the provider rather than
    /// the instrument's exchange venue.
    fn handles_order_venue(&self, venue: Venue) -> bool {
        self.venue() == venue
    }

    /// Returns whether this client supports targeted order status queries for the instrument.
    ///
    /// Defaults to `true`. When `false`, periodic open-order checks skip missing-order retries
    /// and targeted status queries for orders this client owns on the instrument. The node
    /// still requests bulk reports.
    ///
    /// Overrides must match the instrument scope of [`Self::generate_order_status_report`].
    fn supports_order_status_query(&self, _instrument_id: InstrumentId) -> bool {
        true
    }

    /// Returns whether a bulk position status report request provides complete coverage for the
    /// given instrument, so that an absent report is evidence the position is flat.
    fn provides_bulk_position_coverage(&self, _instrument_id: InstrumentId) -> bool {
        true
    }

    /// Returns whether this client's venue settles expiring contracts itself, such as a
    /// simulated venue that closes positions with expiration fills.
    ///
    /// The execution engine does not apply `InstrumentClose` settlement for such a venue.
    fn settles_contract_expirations(&self) -> bool {
        false
    }

    /// Generates and publishes the account state event.
    ///
    /// Implementations may publish synchronously. Callers must release shared state borrows,
    /// including clock and cache borrows, before calling this method because subscribers may
    /// access the same state.
    ///
    /// # Errors
    ///
    /// Returns an error if generating the account state fails.
    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> anyhow::Result<()>;

    /// Starts the execution client.
    ///
    /// # Errors
    ///
    /// Returns an error if the client fails to start.
    fn start(&mut self) -> anyhow::Result<()>;

    /// Stops the execution client.
    ///
    /// Implementations must be idempotent: the engine and node teardown paths
    /// (e.g. backtest `end` -> `reset` -> `dispose`) may call `stop()` more
    /// than once per run. Guard with an internal `is_stopped` check or
    /// equivalent so repeated calls are safe.
    ///
    /// # Errors
    ///
    /// Returns an error if the client fails to stop.
    fn stop(&mut self) -> anyhow::Result<()>;

    /// Resets the execution client to its initial state.
    ///
    /// The default implementation is a no-op. Adapters with reconnectable state
    /// (caches, sequence counters, in-flight orders) should override this.
    ///
    /// # Errors
    ///
    /// Returns an error if the client fails to reset.
    fn reset(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Disposes of client resources and cleans up.
    ///
    /// The default implementation is a no-op. Adapters that hold async tasks,
    /// background threads, or external handles should override this.
    ///
    /// # Errors
    ///
    /// Returns an error if the client fails to dispose.
    fn dispose(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Connects the client to the execution venue.
    ///
    /// # Errors
    ///
    /// Returns an error if connection fails.
    async fn connect(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Disconnects the client from the execution venue.
    ///
    /// Live clients close owned transports, release shared handles, and finish session tasks
    /// before returning success.
    ///
    /// # Errors
    ///
    /// Returns an error if disconnection fails.
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Submits a single order command to the execution venue.
    ///
    /// # Errors
    ///
    /// Returns an error if submission fails.
    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        log_not_implemented(self.client_id(), &cmd);
        Ok(())
    }

    /// Submits a list of orders to the execution venue.
    ///
    /// # Errors
    ///
    /// Returns an error if submission fails.
    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        log_not_implemented(self.client_id(), &cmd);
        Ok(())
    }

    /// Modifies an existing order.
    ///
    /// # Errors
    ///
    /// Returns an error if modification fails.
    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        log_not_implemented(self.client_id(), &cmd);
        Ok(())
    }

    /// Modifies a batch of orders.
    ///
    /// The default implementation fans out to [`Self::modify_order`] so existing execution
    /// clients remain compatible until they add native batch support.
    ///
    /// # Errors
    ///
    /// Returns an error if any child modification fails.
    fn batch_modify_orders(&self, cmd: BatchModifyOrders) -> anyhow::Result<()> {
        for modify in cmd.modifies {
            self.modify_order(modify)?;
        }

        Ok(())
    }

    /// Cancels a specific order.
    ///
    /// # Errors
    ///
    /// Returns an error if cancellation fails.
    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        log_not_implemented(self.client_id(), &cmd);
        Ok(())
    }

    /// Cancels all orders.
    ///
    /// # Errors
    ///
    /// Returns an error if cancellation fails.
    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        log_not_implemented(self.client_id(), &cmd);
        Ok(())
    }

    /// Cancels a batch of orders.
    ///
    /// # Errors
    ///
    /// Returns an error if batch cancellation fails.
    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        log_not_implemented(self.client_id(), &cmd);
        Ok(())
    }

    /// Queries the status of an account.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails.
    fn query_account(&self, cmd: QueryAccount) -> anyhow::Result<()> {
        log_not_implemented(self.client_id(), &cmd);
        Ok(())
    }

    /// Queries the status of an order.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails.
    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        log_not_implemented(self.client_id(), &cmd);
        Ok(())
    }

    /// Prepares worker-safe single-order collection, or uses inline collection.
    ///
    /// Preparation and the task's continuation run synchronously on the core thread.
    /// Return `None` when collection is not yet worker-safe.
    fn generate_order_status_report_task(
        &self,
        _cmd: &GenerateOrderStatusReport,
    ) -> Option<ExecutionReportTask<Option<OrderStatusReport>>> {
        None
    }

    /// Generates a single order status report.
    ///
    /// # Errors
    ///
    /// Returns an error if report generation fails.
    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        log_not_implemented(self.client_id(), cmd);
        Ok(None)
    }

    /// Prepares worker-safe bulk order collection, or uses inline collection.
    fn generate_order_status_reports_task(
        &self,
        _cmd: &GenerateOrderStatusReports,
    ) -> Option<ExecutionReportTask<Vec<OrderStatusReport>>> {
        None
    }

    /// Generates multiple order status reports.
    ///
    /// # Errors
    ///
    /// Returns an error if report generation fails.
    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        log_not_implemented(self.client_id(), cmd);
        Ok(Vec::new())
    }

    /// Prepares worker-safe fill collection, or uses inline collection.
    fn generate_fill_reports_task(
        &self,
        _cmd: &GenerateFillReports,
    ) -> Option<ExecutionReportTask<Vec<FillReport>>> {
        None
    }

    /// Generates fill reports based on execution results.
    ///
    /// # Errors
    ///
    /// Returns an error if fill report generation fails.
    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        log_not_implemented(self.client_id(), &cmd);
        Ok(Vec::new())
    }

    /// Prepares worker-safe position collection, or uses inline collection.
    fn generate_position_status_reports_task(
        &self,
        _cmd: &GeneratePositionStatusReports,
    ) -> Option<ExecutionReportTask<Vec<PositionStatusReport>>> {
        None
    }

    /// Generates position status reports.
    ///
    /// # Errors
    ///
    /// Returns an error if generation fails.
    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        log_not_implemented(self.client_id(), cmd);
        Ok(Vec::new())
    }

    /// Refresh execution facts for orders retained by this client's durable journal.
    ///
    /// This is scoped evidence only, not complete account history or position
    /// reconciliation. `None` means the client does not support this operation.
    ///
    /// # Errors
    /// Returns an error if collection or verification of retained orders fails.
    async fn generate_retained_execution_facts(
        &self,
    ) -> anyhow::Result<Option<Vec<ExecutionFillFact>>> {
        Ok(None)
    }

    /// Explicitly refresh a quarantined, verified fee-only correction from
    /// authenticated broker evidence. This is separate from ordinary journal
    /// recovery: it must never dispatch executions or release quarantine.
    /// None means unsupported or no retained conflict.
    ///
    /// # Errors
    /// Returns an error if the retained correction cannot be verified.
    async fn refresh_retained_execution_fee_correction(
        &self,
    ) -> anyhow::Result<Option<ExecutionFeeCorrectionDraft>> {
        Ok(None)
    }

    /// Collect order lifecycle reports and execution facts from one retained
    /// journal observation pass. The default preserves facts-only clients.
    ///
    /// # Errors
    /// Returns an error if the retained recovery evidence cannot be collected.
    async fn generate_retained_execution_recovery(
        &self,
    ) -> anyhow::Result<Option<RetainedExecutionRecovery>> {
        Ok(self
            .generate_retained_execution_facts()
            .await?
            .map(|facts| RetainedExecutionRecovery {
                orders: None,
                facts,
                option_deliveries: Vec::new(),
            }))
    }

    /// Recover the original acceptance when a submitted limit has since
    /// been replaced. The complete venue ID chain must also be available
    /// through `retained_order_updates`.
    ///
    /// # Errors
    /// Returns an error if the original acceptance cannot be verified.
    fn retained_original_acceptance(
        &self,
        _order: &OrderAny,
        _report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderAccepted>> {
        Ok(None)
    }

    /// Return missing confirmed venue replacements from the retained broker journal.
    /// The engine checks the complete sequence before restoring the order.
    ///
    /// # Errors
    /// Returns an error if the journal does not link the cached and reported venue IDs.
    fn retained_order_updates(
        &self,
        _order: &OrderAny,
        _report: &OrderStatusReport,
    ) -> anyhow::Result<Vec<OrderUpdated>> {
        Ok(Vec::new())
    }

    /// Confirms from durable records that a pending modification never reached dispatch.
    /// An unchanged venue report alone cannot prove this.
    ///
    /// # Errors
    /// Returns an error if the dispatch history cannot be checked.
    fn retained_modify_undispatched(
        &self,
        _order: &OrderAny,
        _report: &OrderStatusReport,
        _command_id: nautilus_core::UUID4,
    ) -> anyhow::Result<bool> {
        Ok(false)
    }

    /// Confirms from durable records that a pending cancellation never reached dispatch.
    /// The proof must cover the target order even if a batch used a different command ID.
    /// A working order alone cannot establish that the cancellation was never sent.
    ///
    /// # Errors
    /// Returns an error if the dispatch history cannot be checked.
    fn retained_cancel_undispatched(
        &self,
        _order: &OrderAny,
        _report: &OrderStatusReport,
        _command_id: nautilus_core::UUID4,
    ) -> anyhow::Result<bool> {
        Ok(false)
    }

    /// Returns the exact journaled submission caused by a local release.
    /// Only consulted alongside a refreshed retained broker report.
    ///
    /// # Errors
    /// Returns an error if the submission and report cannot be verified together.
    fn retained_release_submission(
        &self,
        _report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        Ok(None)
    }

    /// Returns the journaled submission of a standalone initialized order.
    /// The client must verify the native initialization and the refreshed broker report.
    ///
    /// # Errors
    /// Returns an error if the retained submission conflicts with either source.
    fn retained_direct_submission(
        &self,
        _order: &OrderAny,
        _report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        Ok(None)
    }

    /// Returns the journaled submission of an initialized OTO parent.
    /// The client must verify the parent and child initializations and the refreshed broker report.
    ///
    /// # Errors
    /// Returns an error if the retained submission conflicts with either source.
    fn retained_oto_submission(
        &self,
        _order: &OrderAny,
        _report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        Ok(None)
    }

    /// Returns the journaled submission of an initialized independent list leg.
    /// The client must verify native membership and the refreshed broker report.
    ///
    /// # Errors
    /// Returns an error if the retained submission conflicts with either source.
    fn retained_list_submission(
        &self,
        _order: &OrderAny,
        _report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        Ok(None)
    }

    /// Returns standalone orders accepted into a durable local queue but never
    /// sent to the venue. Each ID is paired with the initialization event ID
    /// or, for a transformed emulator order, its release event ID.
    /// Only used during retained startup reconciliation.
    ///
    /// # Errors
    /// Returns an error if local dispatch evidence is ambiguous or inconsistent.
    fn retained_undispatched_orders(
        &self,
    ) -> anyhow::Result<Vec<(ClientOrderId, nautilus_core::UUID4)>> {
        Ok(Vec::new())
    }

    /// Returns complete independent lists proven never dispatched, including the first member.
    ///
    /// # Errors
    /// Returns an error if list membership or dispatch evidence is inconsistent.
    fn retained_undispatched_lists(&self) -> anyhow::Result<Vec<UndispatchedOrderList>> {
        Ok(Vec::new())
    }

    /// Confirms a different instrument and its side from a durable list admission.
    /// Called only for an undispatched independent member on the same venue.
    ///
    /// # Errors
    /// Returns an error if the client cannot read its retained evidence.
    fn confirms_mixed_list_member(
        &self,
        _head: &OrderAny,
        _member: &OrderAny,
    ) -> anyhow::Result<bool> {
        Ok(false)
    }

    /// Returns client order IDs and initialization event IDs for independent
    /// list members proven never dispatched by this client's durable journal.
    /// The report belongs to the submitted first member of the same list.
    ///
    /// # Errors
    /// Returns an error if the journal or dispatch evidence is inconsistent.
    fn retained_undispatched_list_members(
        &self,
        _order: &OrderAny,
        _report: &OrderStatusReport,
    ) -> anyhow::Result<Vec<(ClientOrderId, nautilus_core::UUID4)>> {
        Ok(Vec::new())
    }

    /// Returns the maximum lag of broker order timestamps behind local submission receipts.
    fn order_clock_lag_tolerance_ns(&self) -> u64 {
        0
    }

    /// Returns a broker-verified opening state staged during connection, if supported.
    fn startup_account(&self) -> Option<ExecutionStartupAccount> {
        None
    }

    /// Whether a simulated client owns an isolated dated bond ledger.
    /// Portfolio must know this before the first account event arrives.
    fn has_sandbox_bond_routes(&self) -> bool {
        false
    }

    /// Bind simulated bond wallets once clients and accounts are ready.
    ///
    /// # Errors
    /// Returns an error if a configured wallet cannot be isolated.
    fn activate_sandbox_bond_routes(&self) -> anyhow::Result<Vec<SandboxBondRoute>> {
        Ok(Vec::new())
    }

    /// Identifies a bond whose dated order economics and financial state are supplied by the broker client.
    fn reported_bond_instrument(&self) -> Option<InstrumentId> {
        None
    }

    /// Returns every bond with broker-owned order economics and settlement.
    /// Single-instrument clients can continue implementing `reported_bond_instrument`.
    fn reported_bond_instruments(&self) -> Vec<InstrumentId> {
        self.reported_bond_instrument().into_iter().collect()
    }

    /// Limit instructions supported after local bond stop release.
    /// This is a static capability. Current admission still requires a release guard.
    fn reported_bond_stop_tifs(&self) -> &'static [TimeInForce] {
        &[TimeInForce::Day, TimeInForce::Ioc]
    }

    /// Whether this account owns settlement and cancellation for the bond.
    /// A retained issue may be outside the current submission scope.
    fn reports_bond_settlement(&self, instrument: InstrumentId) -> bool {
        self.reported_bond_instruments().contains(&instrument)
    }

    /// Identifies a cash-settled option settled by this client's broker account.
    fn reported_option_instrument(&self) -> Option<InstrumentId> {
        None
    }

    /// Returns the exclusive scope for broker-reported option deliveries.
    /// An empty scope rejects all deliveries. Clients returning `None` use
    /// the standard exchange expiration path.
    fn reported_option_instruments(&self) -> Option<Vec<InstrumentId>> {
        self.reported_option_instrument().map(|id| vec![id])
    }

    /// Returns dated clean and accrued consideration for the client's configured bond.
    ///
    /// # Errors
    /// Returns an error if it encounters missing or stale broker terms or an out-of-scope order.
    fn reported_bond_order_economics(&self, _: &SubmitOrder) -> anyhow::Result<BondOrderEconomics> {
        anyhow::bail!("broker-reported bond admission unavailable")
    }

    /// Values all independent legs against the same broker bond terms, in list order.
    ///
    /// # Errors
    /// Returns an error if direct lists are unsupported or any leg cannot be verified.
    fn reported_bond_list_economics(
        &self,
        _: &SubmitOrderList,
    ) -> anyhow::Result<Vec<BondOrderEconomics>> {
        anyhow::bail!("broker-reported bond lists unavailable")
    }

    /// Prices a proposed change using current broker bond terms and the retained order.
    ///
    /// # Errors
    /// Returns an error if replacement is unsupported or the terms cannot be verified.
    fn reported_bond_modify_economics(
        &self,
        _: &ModifyOrder,
        _: &OrderAny,
    ) -> anyhow::Result<BondOrderEconomics> {
        anyhow::bail!("broker-reported bond modification unavailable")
    }

    /// Returns an authoritative cash update after retained startup executions have been applied.
    ///
    /// # Errors
    /// Returns an error if the account scope or cash reconciliation fails.
    async fn generate_startup_cash_state(&self) -> anyhow::Result<Option<AccountState>> {
        Ok(None)
    }

    /// Verify the native financial state against independent broker observations
    /// for the client's supported recovery scope, without applying account events.
    ///
    /// `false` means unsupported. A successful scoped verification is not proof
    /// of complete account history and does not authorize trading startup.
    ///
    /// # Errors
    /// Returns an error if the supported recovery scope cannot be verified.
    async fn verify_retained_financial_state(&self) -> anyhow::Result<bool> {
        Ok(false)
    }

    /// Collects mass status after startup has applied retained executions and opening cash.
    ///
    /// The default verifies financial state first. Clients with an authoritative
    /// account snapshot may verify native inventory and build the full report
    /// from that same snapshot. Scoped verification alone never supplies a report.
    ///
    /// # Errors
    /// Returns an error if financial verification or status generation fails.
    async fn generate_recovered_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        let client_id = self.client_id();

        if self
            .verify_retained_financial_state()
            .await
            .with_context(|| {
                format!("Failed to verify retained financial state from {client_id}")
            })?
        {
            log::info!("Verified scoped native financial inventory for {client_id}");
        }
        self.generate_mass_status(lookback_mins).await
    }

    /// Generates mass status for executions.
    ///
    /// The default composes the granular report generators using the realtime atomic clock.
    /// This is clock-correct only for live/realtime clients; clients using a mocked or backtest
    /// clock must override this method to compose reports with their own clock.
    ///
    /// # Errors
    ///
    /// Returns an error if status generation fails.
    async fn generate_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        generate_mass_status(
            self,
            lookback_mins,
            get_atomic_clock_realtime().get_time_ns(),
        )
        .await
    }

    /// Generates startup mass status with the configured reconciliation instrument scope.
    ///
    /// An empty scope includes all instruments. By default, the client generates its usual
    /// mass status and the execution manager applies the scope to the reports.
    ///
    /// # Errors
    /// Returns an error if status generation fails.
    async fn generate_startup_mass_status(
        &self,
        lookback_mins: Option<u64>,
        _instrument_ids: &[InstrumentId],
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        self.generate_mass_status(lookback_mins).await
    }

    /// Registers an external order for tracking by the execution client.
    ///
    /// This is called after reconciliation creates an external order, allowing the
    /// execution client to track it for subsequent events (e.g., cancellations).
    fn register_external_order(
        &self,
        _client_order_id: ClientOrderId,
        _venue_order_id: VenueOrderId,
        _instrument_id: InstrumentId,
        _strategy_id: StrategyId,
        _ts_init: UnixNanos,
    ) {
        // Default no-op implementation
    }

    /// Applies an explicitly supplied instrument definition to the client's local state.
    ///
    /// Clients with local instrument state subscribe to the message bus for live updates.
    fn on_instrument(&mut self, _instrument: InstrumentAny) {
        // Default no-op
    }

    /// Calculates the commission for a reconciliation fill.
    ///
    /// Override this method to provide venue-specific commission logic
    /// for inferred fills generated during reconciliation.
    /// The quantity, price, and liquidity side match the inferred fill event,
    /// including any price derived for only the unbooked incremental quantity.
    ///
    /// Returns `Ok(None)` by default, signaling callers to use their own
    /// generic commission formula. An error means the venue formula applies
    /// but its result could not be represented, so callers must not substitute
    /// a zero or generic commission for it.
    ///
    /// # Errors
    ///
    /// Returns an error if the venue commission cannot be calculated or represented.
    #[expect(unused_variables)]
    fn calculate_commission(
        &self,
        instrument: &InstrumentAny,
        last_qty: Quantity,
        last_px: Price,
        liquidity_side: LiquiditySide,
    ) -> anyhow::Result<Option<Money>> {
        Ok(None)
    }
}

/// Composes an execution mass status using the supplied client clock timestamp.
///
/// # Errors
///
/// Returns an error if the lookback cannot be represented or a report source fails.
pub async fn generate_mass_status<C: ExecutionClient + ?Sized>(
    client: &C,
    lookback_mins: Option<u64>,
    ts_init: UnixNanos,
) -> anyhow::Result<Option<ExecutionMassStatus>> {
    let start = lookback_mins
        .map(DurationNanos::try_from_mins)
        .transpose()?
        .map(|lookback| ts_init.saturating_sub(lookback));

    let order_cmd = GenerateOrderStatusReportsBuilder::default()
        .ts_init(ts_init)
        .open_only(false)
        .start(start)
        .build()
        .context("failed to build order status reports command")?;
    let fill_cmd = GenerateFillReportsBuilder::default()
        .ts_init(ts_init)
        .start(start)
        .build()
        .context("failed to build fill reports command")?;
    let position_cmd = GeneratePositionStatusReportsBuilder::default()
        .ts_init(ts_init)
        .start(start)
        .build()
        .context("failed to build position status reports command")?;

    let (order_reports, fill_reports, position_reports) = futures::try_join!(
        async {
            client
                .generate_order_status_reports(&order_cmd)
                .await
                .context("failed to generate order status reports")
        },
        async {
            client
                .generate_fill_reports(fill_cmd)
                .await
                .context("failed to generate fill reports")
        },
        async {
            client
                .generate_position_status_reports(&position_cmd)
                .await
                .context("failed to generate position status reports")
        },
    )?;

    let mut mass_status = ExecutionMassStatus::new(
        client.client_id(),
        client.account_id(),
        client.venue(),
        ts_init,
        None,
    );

    mass_status.set_report_window(start, true);
    mass_status.add_order_reports(order_reports);
    mass_status.add_fill_reports(fill_reports);
    mass_status.add_position_reports(position_reports);

    Ok(Some(mass_status))
}

#[cfg(test)]
mod tests {
    use std::{
        cell::{Cell, RefCell},
        rc::Rc,
    };

    use nautilus_core::UUID4;
    use nautilus_model::{
        enums::{
            LiquiditySide, OmsType, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce,
        },
        identifiers::{PositionId, TradeId, TraderId, Venue},
        types::Currency,
    };
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn report_task_rejects_unfinished_collection() {
        let finalized = Rc::new(Cell::new(0));
        let finalized_for_task = Rc::clone(&finalized);

        let task = ExecutionReportTask::new(async { Ok(17) }, move |value| {
            finalized_for_task.set(value);
            Ok(value)
        });

        let error = (task.finish)().unwrap_err();

        assert_eq!(error.to_string(), "report collection has not finished");
        assert_eq!(finalized.get(), 0);
    }

    #[rstest]
    fn report_task_propagates_collection_error_without_finalizing() {
        let finalized = Rc::new(Cell::new(0));
        let finalized_for_task = Rc::clone(&finalized);

        let task = ExecutionReportTask::new(
            async { Err::<usize, _>(anyhow::anyhow!("report endpoint unavailable")) },
            move |value| {
                finalized_for_task.set(value);
                Ok(value)
            },
        );

        futures::executor::block_on(task.collection);

        let error = (task.finish)().unwrap_err();

        assert_eq!(error.to_string(), "report endpoint unavailable");
        assert_eq!(finalized.get(), 0);
    }

    #[rstest]
    #[case::unpolled(false)]
    #[case::pending(true)]
    fn report_task_rejects_dropped_collection(#[case] poll_collection: bool) {
        let finalized = Rc::new(Cell::new(0));
        let finalized_for_task = Rc::clone(&finalized);
        let mut task = ExecutionReportTask::new(std::future::pending(), move |value: usize| {
            finalized_for_task.set(value);
            Ok(value)
        });

        if poll_collection {
            let mut context = std::task::Context::from_waker(futures::task::noop_waker_ref());
            assert!(task.collection.as_mut().poll(&mut context).is_pending());
        }

        drop(task.collection);

        let error = (task.finish)().unwrap_err();

        assert_eq!(
            error.to_string(),
            "report collection stopped without a result"
        );
        assert_eq!(finalized.get(), 0);
    }

    #[rstest]
    fn report_task_finalizes_with_current_core_state() {
        let current = Rc::new(Cell::new(11));
        let current_for_task = Rc::clone(&current);

        let task = ExecutionReportTask::new(async { Ok(13) }, move |value| {
            Ok(value + current_for_task.get())
        });

        futures::executor::block_on(task.collection);
        current.set(29);

        let result = (task.finish)().unwrap();

        assert_eq!(result, 42);
    }

    #[rstest]
    fn report_task_propagates_continuation_error() {
        let finalized = Rc::new(Cell::new(0));
        let finalized_for_task = Rc::clone(&finalized);

        let task = ExecutionReportTask::new(async { Ok(23) }, move |value| {
            finalized_for_task.set(value);
            Err::<usize, _>(anyhow::anyhow!("report finalization failed"))
        });

        futures::executor::block_on(task.collection);

        let error = (task.finish)().unwrap_err();

        assert_eq!(error.to_string(), "report finalization failed");
        assert_eq!(finalized.get(), 23);
    }

    struct RecordingExecutionClient {
        modified_order_ids: Rc<RefCell<Vec<ClientOrderId>>>,
    }

    impl RecordingExecutionClient {
        fn new(modified_order_ids: Rc<RefCell<Vec<ClientOrderId>>>) -> Self {
            Self { modified_order_ids }
        }
    }

    #[async_trait(?Send)]
    impl ExecutionClient for RecordingExecutionClient {
        fn is_connected(&self) -> bool {
            true
        }

        fn client_id(&self) -> ClientId {
            ClientId::from("TEST")
        }

        fn account_id(&self) -> AccountId {
            AccountId::from("TEST-001")
        }

        fn venue(&self) -> Venue {
            Venue::from("SIM")
        }

        fn oms_type(&self) -> OmsType {
            OmsType::Netting
        }

        fn get_account(&self) -> Option<AccountAny> {
            None
        }

        fn generate_account_state(
            &self,
            _balances: Vec<AccountBalance>,
            _margins: Vec<MarginBalance>,
            _reported: bool,
            _ts_event: UnixNanos,
            _info: Option<Params>,
        ) -> anyhow::Result<()> {
            Ok(())
        }

        fn start(&mut self) -> anyhow::Result<()> {
            Ok(())
        }

        fn stop(&mut self) -> anyhow::Result<()> {
            Ok(())
        }

        fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
            self.modified_order_ids
                .borrow_mut()
                .push(cmd.client_order_id);

            Ok(())
        }
    }

    struct MassStatusExecutionClient {
        order_commands: RefCell<Vec<GenerateOrderStatusReports>>,
        fill_requests: RefCell<Vec<GenerateFillReports>>,
        position_queries: RefCell<Vec<GeneratePositionStatusReports>>,
        fail_fill: bool,
    }

    impl MassStatusExecutionClient {
        fn new(fail_fill: bool) -> Self {
            Self {
                order_commands: RefCell::new(Vec::new()),
                fill_requests: RefCell::new(Vec::new()),
                position_queries: RefCell::new(Vec::new()),
                fail_fill,
            }
        }
    }

    #[async_trait(?Send)]
    impl ExecutionClient for MassStatusExecutionClient {
        fn is_connected(&self) -> bool {
            true
        }

        fn client_id(&self) -> ClientId {
            ClientId::from("MASS-STATUS")
        }

        fn account_id(&self) -> AccountId {
            AccountId::from("MASS-STATUS-001")
        }

        fn venue(&self) -> Venue {
            Venue::from("SIM")
        }

        fn oms_type(&self) -> OmsType {
            OmsType::Netting
        }

        fn get_account(&self) -> Option<AccountAny> {
            None
        }

        fn generate_account_state(
            &self,
            _balances: Vec<AccountBalance>,
            _margins: Vec<MarginBalance>,
            _reported: bool,
            _ts_event: UnixNanos,
            _info: Option<Params>,
        ) -> anyhow::Result<()> {
            Ok(())
        }

        fn start(&mut self) -> anyhow::Result<()> {
            Ok(())
        }

        fn stop(&mut self) -> anyhow::Result<()> {
            Ok(())
        }

        async fn generate_order_status_reports(
            &self,
            cmd: &GenerateOrderStatusReports,
        ) -> anyhow::Result<Vec<OrderStatusReport>> {
            self.order_commands.borrow_mut().push(cmd.clone());
            Ok(vec![test_order_report()])
        }

        async fn generate_fill_reports(
            &self,
            cmd: GenerateFillReports,
        ) -> anyhow::Result<Vec<FillReport>> {
            self.fill_requests.borrow_mut().push(cmd);

            if self.fail_fill {
                anyhow::bail!("sentinel fill report failure");
            }

            Ok(vec![test_fill_report()])
        }

        async fn generate_position_status_reports(
            &self,
            cmd: &GeneratePositionStatusReports,
        ) -> anyhow::Result<Vec<PositionStatusReport>> {
            self.position_queries.borrow_mut().push(cmd.clone());
            Ok(vec![test_position_report()])
        }
    }

    fn test_order_report() -> OrderStatusReport {
        OrderStatusReport::new(
            AccountId::from("MASS-STATUS-001"),
            InstrumentId::from("AUD/USD.SIM"),
            None,
            VenueOrderId::from("ORDER-001"),
            OrderSide::Buy.into(),
            OrderType::Limit,
            TimeInForce::Gtc,
            OrderStatus::Accepted,
            Quantity::from("10"),
            Quantity::from("0"),
            UnixNanos::from(1_000_000_000),
            UnixNanos::from(2_000_000_000),
            UnixNanos::from(3_000_000_000),
            None,
        )
    }

    fn test_fill_report() -> FillReport {
        FillReport::new(
            AccountId::from("MASS-STATUS-001"),
            InstrumentId::from("AUD/USD.SIM"),
            VenueOrderId::from("ORDER-001"),
            TradeId::from("TRADE-001"),
            OrderSide::Buy,
            Quantity::from("5"),
            Price::from("1.00010"),
            Money::new(1.0, Currency::USD()),
            LiquiditySide::Taker,
            None,
            None,
            UnixNanos::from(4_000_000_000),
            UnixNanos::from(5_000_000_000),
            None,
        )
    }

    fn test_position_report() -> PositionStatusReport {
        PositionStatusReport::new(
            AccountId::from("MASS-STATUS-001"),
            InstrumentId::from("AUD/USD.SIM"),
            PositionSide::Long,
            Quantity::from("5"),
            UnixNanos::from(6_000_000_000),
            UnixNanos::from(7_000_000_000),
            None,
            Some(PositionId::from("POSITION-001")),
            None,
        )
    }

    #[rstest]
    fn batch_modify_orders_default_fans_out_to_modify_order() {
        let modified_order_ids = Rc::new(RefCell::new(Vec::new()));
        let client = RecordingExecutionClient::new(modified_order_ids.clone());
        let instrument_id = InstrumentId::from("AUD/USD.SIM");
        let order1 = ClientOrderId::from("O-DEFAULT-BATCH-001");
        let order2 = ClientOrderId::from("O-DEFAULT-BATCH-002");

        let command = BatchModifyOrders::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from("TEST")),
            StrategyId::from("S-001"),
            instrument_id,
            vec![
                ModifyOrder::new(
                    TraderId::from("TRADER-001"),
                    Some(ClientId::from("TEST")),
                    StrategyId::from("S-001"),
                    instrument_id,
                    order1,
                    None,
                    Some(Quantity::from("10")),
                    Some(Price::from("1.00010")),
                    None,
                    UUID4::new(),
                    UnixNanos::default(),
                    None,
                    None,
                    None,
                ),
                ModifyOrder::new(
                    TraderId::from("TRADER-001"),
                    Some(ClientId::from("TEST")),
                    StrategyId::from("S-001"),
                    instrument_id,
                    order2,
                    None,
                    Some(Quantity::from("20")),
                    Some(Price::from("1.00020")),
                    None,
                    UUID4::new(),
                    UnixNanos::default(),
                    None,
                    None,
                    None,
                ),
            ],
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
            None,
        );

        client.batch_modify_orders(command).unwrap();

        assert_eq!(modified_order_ids.borrow().as_slice(), &[order1, order2]);
    }

    #[rstest]
    fn generate_mass_status_default_composes_granular_reports() {
        let client = MassStatusExecutionClient::new(false);

        let mass_status = futures::executor::block_on(client.generate_mass_status(Some(5)))
            .unwrap()
            .unwrap();

        assert_eq!(mass_status.client_id, ClientId::from("MASS-STATUS"));
        assert_eq!(mass_status.account_id, AccountId::from("MASS-STATUS-001"));
        assert_eq!(mass_status.venue, Venue::from("SIM"));

        let order_reports = mass_status.order_reports();
        let fill_reports = mass_status.fill_reports();
        let position_reports = mass_status.position_reports();
        let order_report = order_reports.get(&VenueOrderId::from("ORDER-001")).unwrap();
        let fill_report = &fill_reports.get(&VenueOrderId::from("ORDER-001")).unwrap()[0];
        let position_report = &position_reports
            .get(&InstrumentId::from("AUD/USD.SIM"))
            .unwrap()[0];
        assert_eq!(order_reports.len(), 1);
        assert_eq!(fill_reports.len(), 1);
        assert_eq!(position_reports.len(), 1);
        assert_eq!(
            order_report.instrument_id,
            InstrumentId::from("AUD/USD.SIM")
        );
        assert_eq!(fill_report.trade_id, TradeId::from("TRADE-001"));
        assert_eq!(
            position_report.venue_position_id,
            Some(PositionId::from("POSITION-001")),
        );

        let order_commands = client.order_commands.borrow();
        let fill_requests = client.fill_requests.borrow();
        let position_queries = client.position_queries.borrow();
        assert_eq!(order_commands.len(), 1);
        assert_eq!(fill_requests.len(), 1);
        assert_eq!(position_queries.len(), 1);

        let order_cmd = &order_commands[0];
        let fill_cmd = &fill_requests[0];
        let position_cmd = &position_queries[0];
        assert_eq!(order_cmd.ts_init, mass_status.ts_init);
        assert_eq!(fill_cmd.ts_init, mass_status.ts_init);
        assert_eq!(position_cmd.ts_init, mass_status.ts_init);
        assert_ne!(test_order_report().ts_init, mass_status.ts_init);
        assert_ne!(test_fill_report().ts_init, mass_status.ts_init);
        assert_ne!(test_position_report().ts_init, mass_status.ts_init);

        let expected_start = mass_status
            .ts_init
            .saturating_sub(DurationNanos::from_mins(5));
        assert_eq!(order_cmd.start, Some(expected_start));
        assert_eq!(fill_cmd.start, Some(expected_start));
        assert_eq!(position_cmd.start, Some(expected_start));
        assert!(!order_cmd.open_only);
        assert!(order_cmd.instrument_id.is_none());
        assert!(order_cmd.end.is_none());
        assert!(order_cmd.params.is_none());
        assert!(fill_cmd.instrument_id.is_none());
        assert!(fill_cmd.venue_order_id.is_none());
        assert!(fill_cmd.end.is_none());
        assert!(fill_cmd.params.is_none());
        assert!(position_cmd.instrument_id.is_none());
        assert!(position_cmd.end.is_none());
        assert!(position_cmd.params.is_none());
    }

    #[rstest]
    fn generate_mass_status_uses_supplied_clock_for_all_sources() {
        let client = MassStatusExecutionClient::new(false);
        let timestamp = UnixNanos::from(900_000_000_123);

        let report = futures::executor::block_on(generate_mass_status(&client, Some(3), timestamp))
            .unwrap()
            .unwrap();

        let expected_start = Some(UnixNanos::from(720_000_000_123));
        assert_eq!(report.ts_init, timestamp);
        assert_eq!(client.order_commands.borrow()[0].ts_init, timestamp);
        assert_eq!(client.order_commands.borrow()[0].start, expected_start);
        assert_eq!(client.fill_requests.borrow()[0].ts_init, timestamp);
        assert_eq!(client.fill_requests.borrow()[0].start, expected_start);
        assert_eq!(client.position_queries.borrow()[0].ts_init, timestamp);
        assert_eq!(client.position_queries.borrow()[0].start, expected_start);
    }

    #[rstest]
    fn generate_mass_status_default_propagates_granular_error() {
        let client = MassStatusExecutionClient::new(true);

        let error = futures::executor::block_on(client.generate_mass_status(Some(5))).unwrap_err();

        let error_chain = format!("{error:#}");
        assert!(error_chain.contains("failed to generate fill reports"));
        assert!(error_chain.contains("sentinel fill report failure"));
    }
}

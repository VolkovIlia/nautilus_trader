//! Journal-backed T-Bank reconciliation and explicitly scoped execution clients.

use std::{
    any::Any,
    cell::RefCell,
    collections::{HashMap, HashSet},
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use async_trait::async_trait;
use nautilus_common::{
    cache::{Cache, CacheView, ExecutionStreamCheck, OrderReleaseCheck},
    clients::{
        ClientConnectionIssue, ExecutionClient, ExecutionStartupAccount, PrivateStreamStage,
        RetainedExecutionRecovery, UndispatchedOrderList,
    },
    clock::Clock,
    factories::{ClientConfig, ExecutionClientFactory},
    live::{runner::try_get_exec_event_sender, sender::EventSender},
    messages::{
        ExecutionEvent,
        execution::{
            BatchCancelOrders, BatchModifyOrders, CancelAllOrders, CancelOrder, ExecutionFactBatch,
            ExecutionReport, GenerateFillReports, GenerateOrderStatusReport,
            GenerateOrderStatusReports, GeneratePositionStatusReports, ModifyOrder, QueryAccount,
            QueryOrder, SubmitOrder, SubmitOrderList,
        },
    },
};
use nautilus_core::{
    Params, UUID4, UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime,
};
use nautilus_live::{SocketControl, task::TaskGroup};
use nautilus_model::{
    accounts::AccountAny,
    data::BarType,
    enums::{AccountType, ContingencyType, OmsType, OrderSide, OrderStatus},
    events::{
        AccountState, OrderAccepted, OrderDenied, OrderEventAny, OrderInitialized, OrderSubmitted,
        OrderUpdated,
    },
    financial::{DatedTerms, TermsBook},
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TraderId, Venue},
    instruments::{InstrumentAny, bond::BondOrderEconomics},
    orders::{Order, OrderAny},
    reports::{
        ExecutionFeeCorrectionDraft, ExecutionFillFact, ExecutionMassStatus, FillReport,
        OrderStatusReport, PositionStatusReport,
    },
    types::{AccountBalance, MarginBalance, Price, Quantity},
};
use rust_decimal::Decimal;

use crate::{
    automatic_recovery::CashListSync,
    command_outcomes::{CommandScope, Dispatch, Dispatches, Request, modification_denial},
    execution::{ActiveCashSnapshot, SandboxOrderClient},
    financial_stream::MissingInitialSnapshot,
    live_instruments::spot_instrument,
    order_journal::{FinancialSource, OrderJournal},
    production_risk::ProductionCashRisk,
    provider::{InstrumentFamily, InstrumentManifest, VerifiedInstrument},
    recovery::WorkingAction,
};

mod amendment;
mod cash_limits;
mod derivative_capabilities;
mod derivative_routes;
mod submission;

pub use cash_limits::{CashOrderCheck, CashOrderLimits, SandboxCashOrderLimits};
pub use derivative_capabilities::{DerivativeOrderCapabilities, DerivativeRouteCheck};
pub use derivative_routes::{
    DerivativeOrderRoute, LongDayLimits, LongIocLimits, SandboxDerivativeOrderRoute,
};

fn private_failure(stage: PrivateStreamStage, e: anyhow::Error) -> anyhow::Error {
    if e.is::<ClientConnectionIssue>() {
        return e;
    }
    let issue = if e.is::<crate::grpc::Interrupted>() {
        ClientConnectionIssue::PrivateStreamInterrupted(stage)
    } else if e.is::<MissingInitialSnapshot>() {
        ClientConnectionIssue::MissingPrivateSnapshot(stage)
    } else {
        ClientConnectionIssue::PrivateStreamVerification(stage)
    };
    e.context(issue)
}

async fn open_reader<T>(
    stage: PrivateStreamStage,
    open: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    open.await.map_err(|e| private_failure(stage, e))
}

// A confirmed subscription with heartbeats but no snapshot is distinct
// from a failed reader. Only the former can participate in REST recovery.
async fn initial_snapshot<T>(
    stage: PrivateStreamStage,
    read: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<Option<T>> {
    match read.await {
        Ok(snapshot) => Ok(Some(snapshot)),
        Err(e) if e.is::<MissingInitialSnapshot>() => Ok(None),
        Err(e) => Err(private_failure(stage, e)),
    }
}

enum InitialFinancial<T> {
    Pair(T, T),
    Rest(Option<T>),
}

fn initial_financial<T>(
    positions: Option<T>,
    portfolio: Option<T>,
    production_scope: bool,
    require_pair: bool,
) -> anyhow::Result<InitialFinancial<T>> {
    match (positions, portfolio) {
        (Some(positions), Some(portfolio)) => Ok(InitialFinancial::Pair(positions, portfolio)),
        (None, None) if !require_pair => Ok(InitialFinancial::Rest(None)),
        (Some(positions), None) if production_scope && !require_pair => {
            Ok(InitialFinancial::Rest(Some(positions)))
        }
        (None, _) => Err(private_failure(
            PrivateStreamStage::InitialPositions,
            MissingInitialSnapshot.into(),
        )),
        (Some(_), None) => Err(private_failure(
            PrivateStreamStage::InitialPortfolio,
            MissingInitialSnapshot.into(),
        )),
    }
}

// Drop the whole read-only group before retrying. An asymmetric snapshot
// must be replaced by a complete pair, never by a weaker REST fallback.
async fn private_handshake<T, F>(mut open: impl FnMut(bool) -> F) -> anyhow::Result<T>
where
    F: Future<Output = anyhow::Result<T>>,
{
    let e = match open(false).await {
        Ok(group) => return Ok(group),
        Err(e) => e,
    };
    let Some(issue) = e.downcast_ref::<ClientConnectionIssue>() else {
        return Err(e);
    };
    let require_pair = match issue {
        ClientConnectionIssue::MissingPrivateSnapshot(
            PrivateStreamStage::InitialPositions | PrivateStreamStage::InitialPortfolio,
        ) => true,
        ClientConnectionIssue::PrivateStreamInterrupted(
            PrivateStreamStage::OpenOrders
            | PrivateStreamStage::OpenTrades
            | PrivateStreamStage::OpenPositions
            | PrivateStreamStage::OpenPortfolio
            | PrivateStreamStage::ConfirmOrders
            | PrivateStreamStage::ConfirmTrades,
        ) => false,
        _ => return Err(e),
    };

    log::warn!("{issue}, reopening private streams once");
    tokio::time::sleep(Duration::from_millis(500)).await;
    open(require_pair).await
}

/// Publish journal-backed execution facts independently of terminal fee
/// reconciliation. Unknown fees stay unknown on the observation channel.
pub(crate) fn publish_execution_facts(
    owner: &SandboxOrderClient,
    request_id: UUID4,
    verified: &VerifiedInstrument,
    client_id: ClientId,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<()> {
    let facts = owner.retained_execution_facts(request_id, verified)?;
    if facts.is_empty() {
        return Ok(());
    }
    send_execution_facts(client_id, facts, sender)
}

fn send_execution_facts(
    client_id: ClientId,
    facts: Vec<ExecutionFillFact>,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<()> {
    let batch = ExecutionFactBatch { client_id, facts };
    batch.validate()?;
    sender
        .send(ExecutionEvent::Report(ExecutionReport::Facts(Box::new(
            batch,
        ))))
        .map_err(|_| anyhow::anyhow!("execution fact receiver closed"))?;
    Ok(())
}

// The final cancellation report must wait for actual costs. A complete
// authenticated trade prefix can update exposure while the fee is unknown.
pub(crate) fn publish_cancel_facts_before_fee(
    owner: &SandboxOrderClient,
    request: UUID4,
    verified: &VerifiedInstrument,
    client_id: ClientId,
    cached: Option<(&OrderAny, TraderId)>,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<bool> {
    let journal = owner.journal();
    let obs = journal
        .latest(request)
        .context("missing cancellation observation")?;

    if obs.status != crate::orders::BrokerOrderStatus::Cancelled
        || obs.lots_executed == 0
        || obs.actual_commission.is_some()
        || !journal.has_cancel_intent(request)
        || journal.matched_costs(request).is_some()
    {
        return Ok(false);
    }
    let intent = journal.order(request).context("missing canceled order")?;
    let report = crate::reports::order_report(owner.account_id()?, intent, obs)?;
    let facts = owner.retained_execution_facts(request, verified)?;
    if let Some((order, trader)) = cached {
        if crate::recovery::verify_unsettled_fact_prefix(order, trader, &report, &facts)? {
            return Ok(true);
        }
    } else {
        crate::recovery::broker_fact_prefix(&report, &facts)?;
    }
    send_execution_facts(client_id, facts, sender)?;
    Ok(true)
}

// Keep disputed commissions out of final reports across submission, query,
// cancellation and automatic recovery. A missing stream never blocks a
// cancellation RPC. It only prevents publishing a disputed trade.
pub(crate) struct CashFillRecovery<'a> {
    pub(crate) client_id: ClientId,
    pub(crate) sender: &'a EventSender<ExecutionEvent>,
    pub(crate) health: &'a crate::private_supervisor::PrivateHealth,
    pub(crate) source: Option<FinancialSource>,
    pub(crate) cached: Option<(&'a OrderAny, TraderId)>,
}

impl CashFillRecovery<'_> {
    pub(crate) async fn reconcile(
        &self,
        owner: &mut SandboxOrderClient,
        obs: &crate::orders::BrokerOrderObservation,
        report: &OrderStatusReport,
        verified: &VerifiedInstrument,
        pages: usize,
    ) -> anyhow::Result<Vec<FillReport>> {
        let request = obs.request_id;
        let result = owner
            .fills_for_observation(report.account_id, request, obs, verified, pages)
            .await;
        let Err(e) = result else { return result };
        if !e.is::<crate::reports::FeeDebitMismatch>()
            || owner.environment() != crate::tbank::Environment::Sandbox
            || !matches!(
                report.order_status,
                OrderStatus::Filled | OrderStatus::Canceled
            )
            || self.cached.is_some_and(|(order, _)| order.is_closed())
        {
            return Err(e);
        }
        let Some(source) = self.source.filter(|source| self.health.is_current(*source)) else {
            return Err(e);
        };
        let facts = owner
            .disputed_sandbox_facts(request, verified, pages)
            .await?;
        anyhow::ensure!(
            self.health.is_current(source),
            "private generation changed during sandbox trade recovery"
        );
        let needs_acceptance = if let Some((order, trader)) = self.cached {
            if crate::recovery::verify_unsettled_fact_prefix(order, trader, report, &facts)? {
                return Err(e);
            }
            order.status() == OrderStatus::Submitted
        } else {
            true
        };
        publish_observed_trades(
            report.clone(),
            ExecutionFactBatch {
                client_id: self.client_id,
                facts,
            },
            needs_acceptance,
            self.sender,
        )?;
        // Never advance the remaining list or report settled cash.
        Err(e)
    }
}

// A fresh submission needs the broker's acceptance before the authoritative
// partial trades. Never move a pending cancellation back to an active state.
pub(crate) fn publish_partial(
    report: OrderStatusReport,
    batch: ExecutionFactBatch,
    needs_acceptance: bool,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        report.order_status == OrderStatus::PartiallyFilled,
        "expected partial broker order"
    );
    publish_observed_trades(report, batch, needs_acceptance, sender)
}

// Order status establishes acceptance for a submitted order. The durable
// execution source prevents the engine from inferring missing fills.
fn publish_observed_trades(
    report: OrderStatusReport,
    batch: ExecutionFactBatch,
    needs_acceptance: bool,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<()> {
    use nautilus_model::reports::FillCommission;
    batch.validate()?;
    anyhow::ensure!(
        report.order_status == OrderStatus::PartiallyFilled
            || (matches!(
                report.order_status,
                OrderStatus::Filled | OrderStatus::Canceled
            ) && batch
                .facts
                .iter()
                .all(|fact| fact.commission == FillCommission::Unknown)),
        "unexpected unsettled broker execution"
    );
    crate::recovery::broker_fact_prefix(&report, &batch.facts)?;

    if needs_acceptance {
        sender
            .send(ExecutionEvent::Report(ExecutionReport::Order(Box::new(
                report,
            ))))
            .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
    }
    sender
        .send(ExecutionEvent::Report(ExecutionReport::Facts(Box::new(
            batch,
        ))))
        .map_err(|_| anyhow::anyhow!("execution fact receiver closed"))?;
    Ok(())
}

/// Replay each confirmed broker revision after the native cache's venue ID.
/// Validate the complete suffix on a copy before publishing any updates.
pub(crate) fn retained_replacement_updates(
    journal: &OrderJournal,
    request: UUID4,
    cached: &OrderAny,
) -> anyhow::Result<Vec<OrderEventAny>> {
    if journal.replacement_target(request).is_none() {
        return Ok(Vec::new());
    }
    let id = cached.client_order_id();
    anyhow::ensure!(
        journal.request_for_client(id) == Some(request),
        "replacement is not confirmed"
    );
    journal.submission_intent(request)?.retained_event(cached)?;
    let account = cached
        .account_id()
        .context("missing native replacement account")?;
    let venue = cached
        .venue_order_id()
        .context("missing native replacement venue")?;
    let report = |key| {
        let intent = journal.order(key).context("missing retained replacement")?;
        anyhow::ensure!(
            intent.account() == account.get_issuers_id()
                && intent.client_order_id() == id
                && intent.reduction.is_none_or(
                    |(strategy, _)| cached.is_reduce_only() && strategy == cached.strategy_id()
                ),
            "replacement native order identity differs"
        );
        crate::reports::order_report(
            account,
            intent,
            journal
                .latest(key)
                .context("missing replacement observation")?,
        )
    };
    let mut cursor = request;
    let mut revisions = Vec::new();

    loop {
        let current = report(cursor)?;
        if current.venue_order_id == venue {
            crate::recovery::verify_order_report_identity(cached, cached.trader_id(), &current)?;
            break;
        }
        // Each link points to a previously admitted UUID. The journal
        // rejects duplicate request IDs and unconfirmed predecessors.
        revisions.push((cursor, current));
        cursor = journal
            .replacement_target(cursor)
            .context("native venue ID outside the confirmed replacement chain")?;
    }

    if revisions.is_empty() {
        return Ok(Vec::new());
    }
    anyhow::ensure!(
        matches!(
            cached.status(),
            OrderStatus::Accepted | OrderStatus::PendingUpdate
        ) && cached.filled_qty().is_zero(),
        "native order does not match the superseded unfilled limit"
    );
    let mut projected = cached.clone();
    let mut updates = Vec::with_capacity(revisions.len());

    for (key, next) in revisions.into_iter().rev() {
        let now = get_atomic_clock_realtime().get_time_ns();
        let mut update = OrderUpdated::new(
            cached.trader_id(),
            cached.strategy_id(),
            cached.instrument_id(),
            id,
            next.quantity,
            key,
            next.ts_last.max(projected.ts_last()),
            now,
            true,
            Some(next.venue_order_id),
            Some(account),
            next.price,
            None,
            None,
            false,
            None,
        );
        // A cache prefix can precede the pending marker. If one is
        // present, only its own successor may consume it. An unscoped
        // OrderUpdated would also clear unrelated modification commands.
        if projected.is_pending_update() {
            anyhow::ensure!(
                projected.has_pending_command(OrderStatus::PendingUpdate, key)
                    && matches!(projected.last_event(), OrderEventAny::PendingUpdate(marker)
                        if marker.causation_id == Some(key)
                            && marker.account_id == Some(account)
                            && marker.venue_order_id == projected.venue_order_id()),
                "retained replacement differs from pending modification"
            );
            update.causation_id = Some(key);
        }
        let event = OrderEventAny::Updated(update);
        projected.apply(event.clone())?;
        anyhow::ensure!(
            projected.status() == OrderStatus::Accepted
                && !projected.has_pending_update_command()
                && !projected.has_pending_quantity_upsizes()
                && !projected.has_pending_cancel_command(),
            "retained replacement leaves unresolved commands"
        );
        crate::recovery::verify_order_report_identity(&projected, cached.trader_id(), &next)?;
        updates.push(event);
    }
    Ok(updates)
}

/// Validate startup on an owned copy. Only `ExecutionEngine` publishes events.
pub(crate) fn project_replacement(
    journal: &OrderJournal,
    request: UUID4,
    order: &mut OrderAny,
    report: &OrderStatusReport,
) -> anyhow::Result<()> {
    if matches!(
        order.status(),
        OrderStatus::Initialized | OrderStatus::Released
    ) {
        let initial = journal.submission_intent(request)?;
        let submitted = if order.status() == OrderStatus::Released {
            initial.release_submission().filter(|event| {
                matches!(order.last_event(),
                OrderEventAny::Released(release) if event.causation_id == Some(release.event_id))
            })
        } else {
            crate::recovery::retained_submission(journal, order, report)?
        }
        .context("missing retained submission before replacement")?;
        order.apply(OrderEventAny::Submitted(submitted))?;
    }

    if order.status() == OrderStatus::Submitted {
        let first = crate::recovery::original_acceptance(journal, order, report)?
            .context("missing original acceptance before replacement")?;
        order.apply(OrderEventAny::Accepted(first))?;
    }

    for update in retained_replacement_updates(journal, request, order)? {
        order.apply(update)?;
    }
    crate::recovery::verify_order_report_identity(order, order.trader_id(), report)
}

pub(crate) fn confirmed_updates(
    journal: &OrderJournal,
    order: &OrderAny,
    report: &OrderStatusReport,
    trader: TraderId,
) -> anyhow::Result<Vec<OrderUpdated>> {
    let request = journal
        .request_for_client(order.client_order_id())
        .context("missing retained replacement identity")?;
    anyhow::ensure!(
        order.trader_id() == trader
            && order.account_id() == Some(report.account_id)
            && journal.request_for_venue(report.venue_order_id.as_str()) == Some(request)
            && journal.unconfirmed_replacement().is_none(),
        "replacement report is outside confirmed journal scope"
    );
    retained_replacement_updates(journal, request, order)?
        .into_iter()
        .map(|event| {
            let OrderEventAny::Updated(update) = event else {
                anyhow::bail!("unexpected replacement event");
            };
            Ok(update)
        })
        .collect()
}

pub(crate) fn validate_modify_inventory(
    cache: &Cache,
    account: AccountId,
    commands: &[ModifyOrder],
) -> anyhow::Result<()> {
    // A reconciliation timeout can restore Accepted while the venue can still
    // fill the larger quantity. The in-flight index alone misses this exposure.
    for id in cache.iter_client_order_ids_open(None, None, None, Some(&account)) {
        let order = cache.order(&id).context("missing open order")?;
        anyhow::ensure!(
            !order.has_pending_quantity_upsizes(),
            "replacement blocked by unresolved quantity increase for {id}"
        );
    }

    for id in cache.iter_client_order_ids_inflight(None, None, None, Some(&account)) {
        let order = cache.order(&id).context("missing in-flight order")?;
        anyhow::ensure!(
            commands.iter().any(|cmd| cmd.client_order_id == id
                && order.has_only_pending_command(OrderStatus::PendingUpdate, cmd.command_id)),
            "unresolved replacement peer or competing command"
        );
    }
    Ok(())
}

pub(crate) fn validate_modify_batch(batch: &BatchModifyOrders) -> anyhow::Result<()> {
    let mut ids = HashSet::new();
    let mut requests = HashSet::from([batch.command_id]);
    anyhow::ensure!(
        !batch.modifies.is_empty()
            && batch.params.is_none()
            && batch
                .modifies
                .iter()
                .all(|cmd| cmd.trader_id == batch.trader_id
                    && cmd.strategy_id == batch.strategy_id
                    && cmd.instrument_id == batch.instrument_id
                    && cmd.client_id == batch.client_id
                    && cmd.ts_init == batch.ts_init
                    && cmd.params.is_none()
                    && requests.insert(cmd.command_id)
                    && ids.insert(cmd.client_order_id)
                    && (batch.modifies.len() == 1
                        || ((cmd.price.is_some() || cmd.quantity.is_some())
                            && cmd.trigger_price.is_none()))),
        "invalid T-Bank modification batch"
    );
    Ok(())
}

/// Read-only sandbox reconciliation configuration; the journal must already exist.
#[derive(Clone, Debug)]
pub struct TBankReconciliationConfig {
    pub broker_account: String,
    pub token: SecretString,
    pub journal_path: PathBuf,
    pub timeout_secs: u64,
    pub max_operation_pages: usize,
    pub instruments: Vec<VerifiedInstrument>,
}

impl TBankReconciliationConfig {
    /// Read local order statuses using the configured inventory. Pass the original
    /// production anchor or `None` for sandbox. Opening orders are opt-in.
    ///
    /// # Errors
    /// Returns an error if the query, journal, listing or order evidence is invalid.
    pub fn retained_order_status_reports(
        &self,
        anchor: Option<InstrumentId>,
        cmd: &GenerateOrderStatusReports,
        include_opening: bool,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let journal = OrderJournal::read_scoped(&self.journal_path, &self.broker_account, anchor)?;
        if include_opening {
            journal.retained_order_status_reports_with_opening(cmd, &self.instruments)
        } else {
            journal.report_inventory(&self.instruments, cmd.instrument_id)?;
            journal.retained_order_status_reports(cmd)
        }
    }

    /// Read settled fills using the configured inventory. Pass the original
    /// production anchor or `None` for sandbox. Opening fills are opt-in.
    ///
    /// # Errors
    /// Returns an error if the query, journal or listing is invalid or final fees are missing.
    pub fn retained_fill_reports(
        &self,
        anchor: Option<InstrumentId>,
        cmd: &GenerateFillReports,
        include_opening: bool,
    ) -> anyhow::Result<Vec<FillReport>> {
        let journal = OrderJournal::read_scoped(&self.journal_path, &self.broker_account, anchor)?;
        if include_opening {
            journal.retained_fill_reports_with_opening(cmd, &self.instruments)
        } else {
            journal.report_inventory(&self.instruments, cmd.instrument_id)?;
            journal.retained_fill_reports(cmd)
        }
    }

    pub(crate) fn market_data_config(
        &self,
        environment: crate::tbank::Environment,
        bars: &[BarType],
    ) -> anyhow::Result<crate::data::TBankDataConfig> {
        anyhow::ensure!(!bars.is_empty(), "at least one bar type is required");
        reconciliation_ids(self.instruments.iter().map(|item| &item.manifest))?;
        let mut seen = HashSet::new();
        let mut instruments = Vec::with_capacity(bars.len());

        for &bar_type in bars {
            anyhow::ensure!(seen.insert(bar_type), "duplicate bar mapping");
            let mapping = self
                .instruments
                .iter()
                .map(|item| &item.manifest.mapping)
                .find(|mapping| mapping.instrument == bar_type.instrument_id())
                .context("bar instrument outside verified reconciliation inventory")?;
            mapping.validate()?;
            let bar = crate::BarMapping {
                bar_type,
                price_precision: mapping.price_precision,
                size_precision: mapping.size_precision,
                volume_multiplier: Decimal::from(mapping.lot_size),
            };
            crate::tbank::interval(bar.minutes()?)?;
            instruments.push((bar, mapping.uid.clone()));
        }
        Ok(crate::data::TBankDataConfig {
            instruments,
            environment,
            token: self.token.clone(),
            timeout_secs: self.timeout_secs,
        })
    }

    pub(crate) fn dated_market_data_config(
        &self,
        environment: crate::tbank::Environment,
        bars: &[BarType],
        history: &[DatedTerms],
    ) -> anyhow::Result<crate::data::TBankDatedDataConfig> {
        let base = self.market_data_config(environment, bars)?;
        let selected: HashSet<_> = bars.iter().map(|bar| bar.instrument_id()).collect();
        let terms = TermsBook::new(
            history
                .iter()
                .filter(|term| selected.contains(&term.instrument))
                .cloned()
                .collect(),
        )?;

        for item in &self.instruments {
            if !selected.contains(&item.manifest.mapping.instrument) {
                continue;
            }
            let bound =
                item.manifest
                    .verify_reference(item.source.clone(), &terms, item.observed_at)?;
            anyhow::ensure!(
                bound.terms_id == item.terms_id
                    && bound.min_price_increment == item.min_price_increment,
                "market data terms conflict with the verified execution instrument"
            );
        }
        Ok(crate::data::TBankDatedDataConfig {
            base,
            terms: Arc::new(terms),
        })
    }

    pub(crate) fn sandbox_equity_order_scope(&self) -> Vec<InstrumentId> {
        // Other sandbox classes require a dedicated single-instrument account.
        let scope: Vec<_> = self.equity_instruments().collect();
        if scope.len() == self.instruments.len() {
            scope
        } else {
            Vec::new()
        }
    }

    fn equity_instruments(&self) -> impl Iterator<Item = InstrumentId> + '_ {
        self.instruments
            .iter()
            .filter(|item| {
                matches!(
                    item.manifest.family,
                    InstrumentFamily::Share | InstrumentFamily::Fund
                )
            })
            .map(|item| item.manifest.mapping.instrument)
    }

    /// Refresh one executed order from the sandbox opening history.
    ///
    /// # Errors
    /// Returns an error if the identity, execution evidence or order terms cannot be verified.
    pub async fn opening_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
        max_age_ns: u64,
    ) -> anyhow::Result<OrderStatusReport> {
        let owner = SandboxOrderClient::reopen(
            &self.journal_path,
            &self.broker_account,
            self.token.clone(),
            self.timeout_secs,
        )?;
        self.query_opening_order(&owner, cmd, max_age_ns).await
    }

    /// Refresh the sandbox journal's executed opening orders in one reconciliation.
    ///
    /// # Errors
    /// Returns an error if the baseline, query, broker state or execution evidence is invalid.
    pub async fn opening_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let owner = SandboxOrderClient::reopen(
            &self.journal_path,
            &self.broker_account,
            self.token.clone(),
            self.timeout_secs,
        )?;
        owner
            .opening_order_reports(cmd, &self.instruments, self.max_operation_pages, max_age_ns)
            .await
    }

    async fn query_opening_order(
        &self,
        owner: &SandboxOrderClient,
        cmd: &GenerateOrderStatusReport,
        max_age_ns: u64,
    ) -> anyhow::Result<OrderStatusReport> {
        reconciliation_ids(self.instruments.iter().map(|item| &item.manifest))?;
        owner
            .opening_order_report(cmd, &self.instruments, self.max_operation_pages, max_age_ns)
            .await?
            .context("order not in verified opening history")
    }

    /// Verify and journal the sandbox opening inventory before the first local order.
    /// Uses the same broker reconciliation as cash client startup, without trading.
    ///
    /// # Errors
    /// Returns an error if the sandbox inventory is invalid, the journal is unavailable,
    /// local intents or active orders exist, or broker history and balances cannot be reconciled.
    pub async fn reconcile_opening_fills(
        &self,
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<FillReport>> {
        anyhow::ensure!(
            !self.instruments.is_empty()
                && self.instruments.iter().all(|item| matches!(
                    item.manifest.family,
                    InstrumentFamily::Share | InstrumentFamily::Fund
                )),
            "opening reconciliation requires verified sandbox shares or funds"
        );
        reconciliation_ids(self.instruments.iter().map(|item| &item.manifest))?;
        anyhow::ensure!(
            (1..=100).contains(&self.max_operation_pages)
                && (1..=120_000_000_000).contains(&max_age_ns),
            "invalid opening reconciliation budget"
        );
        let mut owner = SandboxOrderClient::reopen(
            &self.journal_path,
            &self.broker_account,
            self.token.clone(),
            self.timeout_secs,
        )?;
        let journal = owner.journal();
        journal.verify_private_recovery_inventory()?;
        anyhow::ensure!(
            journal.requests().is_empty(),
            "opening reconciliation requires a journal without local orders"
        );
        owner.verify_no_stops().await?;
        let inventory = owner.account_observation(&self.instruments).await?;
        owner
            .retain_rest_spot_baseline(
                &self.instruments,
                &inventory,
                self.max_operation_pages,
                max_age_ns,
            )
            .await?;
        let cmd = GenerateFillReports::new(
            UUID4::new(),
            get_atomic_clock_realtime().get_time_ns(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        owner
            .journal()
            .retained_fill_reports_with_opening(&cmd, &self.instruments)
    }
}

impl ClientConfig for TBankReconciliationConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

// Strategy-scoped cancel-all fans out into individual commands. Bound
// outstanding work by distinct targets, independently of status queries.
#[derive(Debug, Default)]
struct CashCancellations(RefCell<HashMap<ClientOrderId, Weak<()>>>);

impl CashCancellations {
    fn reserve(&self, commands: &[CancelOrder]) -> anyhow::Result<Arc<()>> {
        let mut active = self.0.borrow_mut();
        active.retain(|_, lease| lease.strong_count() > 0);
        anyhow::ensure!(
            !commands.is_empty()
                && active.len().saturating_add(commands.len())
                    <= crate::automatic_recovery::MAX_PENDING_ORDERS,
            "invalid cash cancellation group size"
        );
        let mut targets = HashSet::new();

        for cmd in commands {
            anyhow::ensure!(
                !active.contains_key(&cmd.client_order_id) && targets.insert(cmd.client_order_id),
                "cash cancellation already reserved for this order"
            );
        }
        let lease = Arc::new(());
        active.extend(targets.into_iter().map(|id| (id, Arc::downgrade(&lease))));
        Ok(lease)
    }
}

/// Native T-Bank client. The reconciliation factory only permits reads.
/// Execution factories additionally bind a trader, cache and verified instruments.
#[derive(Debug)]
pub struct TBankReconciliationClient {
    id: ClientId,
    account: AccountId,
    inner: Option<Arc<tokio::sync::Mutex<SandboxOrderClient>>>,
    tasks: Rc<TaskGroup>,
    submissions: RefCell<Vec<Weak<SubmitOrder>>>,
    active_list: crate::order_list::ActiveList,
    list_age_ns: Option<u64>,
    list_sync: CashListSync,
    dispatches: Dispatches,
    cancellations: CashCancellations,
    private_tasks: TaskGroup,
    private_health: Rc<RefCell<crate::private_supervisor::PrivateHealth>>,
    opening_account: Option<ExecutionStartupAccount>,
    instruments: Vec<VerifiedInstrument>,
    max_pages: usize,
    observation_budget_ns: u64,
    connected: bool,
    interrupted_releases: Rc<RefCell<crate::recovery::InterruptedReleases>>,
    sandbox: Option<SandboxMode>,
    production_order_scope: Option<HashSet<InstrumentId>>,
    recovery_timer: Option<String>,
    startup_verified: Arc<AtomicBool>,
    recovery_cash_cut: Arc<std::sync::Mutex<Option<crate::automatic_recovery::CashCut>>>,
}

// Until the broker acknowledges the request, the submission worker owns
// both admission and the initial status read. Share that outcome with probes.
// Its weak handle expires on every exit, including cancellation and errors.
pub(crate) fn submission_owns_order(
    pending: &Weak<SubmitOrder>,
    account: AccountId,
    cached: &OrderAny,
) -> bool {
    pending.upgrade().is_some_and(|submit| {
        cached.venue_order_id().is_none()
            && match cached.status() {
                OrderStatus::Initialized | OrderStatus::Released => cached.account_id().is_none(),
                OrderStatus::Submitted => cached.account_id() == Some(account),
                _ => false,
            }
            && cached.init_id() == submit.order_init.event_id
            && cached.client_order_id() == submit.client_order_id
            && cached.strategy_id() == submit.strategy_id
            && cached.instrument_id() == submit.instrument_id
            && cached.trader_id() == submit.trader_id
    })
}

pub(crate) fn submission_covers_query(
    pending: &Weak<SubmitOrder>,
    account: AccountId,
    query: &QueryOrder,
    cached: &OrderAny,
) -> bool {
    query.venue_order_id.is_none()
        && cached.client_order_id() == query.client_order_id
        && cached.strategy_id() == query.strategy_id
        && cached.instrument_id() == query.instrument_id
        && cached.trader_id() == query.trader_id
        && submission_owns_order(pending, account, cached)
}

pub(crate) fn cancel_all_targets(
    view: &CacheView,
    client: ClientId,
    account_id: AccountId,
    cmd: &CancelAllOrders,
) -> anyhow::Result<Vec<CancelOrder>> {
    let cache = view.try_borrow()?;
    let instrument = Some(&cmd.instrument_id);
    let strategy = Some(&cmd.strategy_id);
    let account = Some(&account_id);
    let mut commands = Vec::new();
    let mut seen = HashSet::new();
    let open = cache.orders_open(None, instrument, strategy, account, cmd.order_side);
    let inflight = cache.orders_inflight(None, instrument, strategy, account, cmd.order_side);

    for order in open.into_iter().chain(inflight) {
        let id = order.client_order_id();
        if cache.client_id(&id) != Some(&client)
            || order.trader_id() != cmd.trader_id
            || order.ts_init() > cmd.ts_init
            || !seen.insert(id)
        {
            continue;
        }
        commands.push(CancelOrder::new(
            cmd.trader_id,
            Some(client),
            cmd.strategy_id,
            cmd.instrument_id,
            id,
            order.venue_order_id(),
            UUID4::new(),
            cmd.ts_init,
            None,
            Some(cmd.command_id),
            None,
        ));
    }
    commands.sort_by_key(|cmd| cmd.client_order_id);
    Ok(commands)
}

pub(crate) fn validate_cancel_targets(
    view: &CacheView,
    client: ClientId,
    account: AccountId,
    trader: TraderId,
    instrument: InstrumentId,
    commands: &[CancelOrder],
) -> anyhow::Result<HashMap<ClientOrderId, OrderAny>> {
    let cache = view.try_borrow()?;
    let mut snapshots = HashMap::with_capacity(commands.len());

    for cmd in commands {
        anyhow::ensure!(
            cmd.trader_id == trader
                && cmd.client_id.is_none_or(|id| id == client)
                && cmd.instrument_id == instrument
                && cmd.params.is_none(),
            "unsupported cancel routing"
        );
        let order = cache.try_order_owned(&cmd.client_order_id)?;
        anyhow::ensure!(
            cache.client_id(&cmd.client_order_id) == Some(&client)
                && order.trader_id() == cmd.trader_id
                && order.strategy_id() == cmd.strategy_id
                && order.instrument_id() == cmd.instrument_id
                && order.account_id() == Some(account)
                && order.venue_order_id() == cmd.venue_order_id
                && !order.is_closed(),
            "cancel cache identity mismatch"
        );
        snapshots.insert(cmd.client_order_id, order);
    }
    Ok(snapshots)
}

pub(crate) fn validate_cancel_batch(
    cmd: &BatchCancelOrders,
    client: ClientId,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        !cmd.cancels.is_empty()
            && cmd.params.is_none()
            && cmd.client_id.is_none_or(|id| id == client),
        "invalid cancellation batch"
    );
    let mut ids = HashSet::new();
    let mut commands = HashSet::from([cmd.command_id]);
    let mut venues = HashSet::new();

    for child in &cmd.cancels {
        anyhow::ensure!(
            child.trader_id == cmd.trader_id
                && child.strategy_id == cmd.strategy_id
                && child.instrument_id == cmd.instrument_id
                && child.client_id.is_none_or(|id| id == client)
                && child.params.is_none()
                && ids.insert(child.client_order_id)
                && commands.insert(child.command_id)
                && child.venue_order_id.is_none_or(|id| venues.insert(id)),
            "mixed scope or duplicate cancellation target"
        );
    }
    Ok(())
}

impl TBankReconciliationClient {
    /// Construct without network calls, and exclusively lock the existing journal.
    pub fn new(id: ClientId, config: &TBankReconciliationConfig) -> anyhow::Result<Self> {
        let inner = SandboxOrderClient::reopen(
            &config.journal_path,
            &config.broker_account,
            config.token.clone(),
            config.timeout_secs,
        )?;
        Self::from_owner(id, config, inner)
    }

    fn from_owner(
        id: ClientId,
        config: &TBankReconciliationConfig,
        inner: SandboxOrderClient,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            (1..=100).contains(&config.max_operation_pages),
            "invalid operation page budget"
        );
        reconciliation_ids(config.instruments.iter().map(|v| &v.manifest))?;
        let account = inner.account_id()?;
        let production_order_scope = inner
            .journal()
            .production_instrument()
            .map(|instrument| HashSet::from([instrument]));
        Ok(Self {
            id,
            account,
            inner: Some(Arc::new(tokio::sync::Mutex::new(inner))),
            tasks: Rc::new(TaskGroup::new()),
            submissions: RefCell::default(),
            active_list: crate::order_list::ActiveList::default(),
            list_age_ns: None,
            list_sync: CashListSync::default(),
            dispatches: Dispatches::default(),
            cancellations: CashCancellations::default(),
            private_tasks: TaskGroup::new(),
            private_health: Rc::default(),
            opening_account: None,
            instruments: config.instruments.clone(),
            max_pages: config.max_operation_pages,
            observation_budget_ns: config.timeout_secs.saturating_mul(1_000_000_000),
            connected: false,
            interrupted_releases: Rc::default(),
            sandbox: None,
            production_order_scope,
            recovery_timer: None,
            startup_verified: Arc::default(),
            recovery_cash_cut: Arc::default(),
        })
    }
    fn owner(&self) -> anyhow::Result<&Arc<tokio::sync::Mutex<SandboxOrderClient>>> {
        self.inner
            .as_ref()
            .context("T-Bank reconciliation client disposed")
    }

    fn with_sandbox(
        mut self,
        config: &TBankSandboxExecutionConfig,
        trader: TraderId,
        cache: CacheView,
        clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            config.max_age_ns > 0 && config.max_age_ns <= 120_000_000_000,
            "invalid sandbox freshness budget"
        );
        anyhow::ensure!(
            !config.reconciliation.instruments.is_empty(),
            "explicit instrument manifests required"
        );
        self.sandbox = Some(SandboxMode {
            control: SocketControl::new(self.id, None, "tbank-private"),
            trader,
            cache,
            clock,
            book: Arc::new(TermsBook::new(config.terms.clone())?),
            max_age_ns: config.max_age_ns,
        });
        Ok(self)
    }

    fn close_private_streams(&self) {
        self.private_health.borrow().clear();

        if let Some(mode) = &self.sandbox {
            mode.control.deregister();
        }
    }

    fn cancel_recovery_timer(&mut self) {
        if let (Some(name), Some(mode)) = (self.recovery_timer.take(), &self.sandbox)
            && let Ok(mut clock) = mode.clock.try_borrow_mut()
        {
            clock.cancel_timer(&name);
        }
    }

    fn missing_spot_instruments(
        &self,
        mode: &SandboxMode,
        journal: &OrderJournal,
    ) -> anyhow::Result<Vec<InstrumentAny>> {
        use nautilus_model::{instruments::Instrument, types::Currency};

        let cache = mode.cache.try_borrow()?;

        if let Some(scope) = &self.production_order_scope {
            anyhow::ensure!(
                scope.union(journal.production_scope()).all(|id| self
                    .instruments
                    .iter()
                    .any(|item| item.manifest.mapping.instrument == *id)),
                "production order scope outside verified inventory"
            );
        }
        let mut missing = Vec::new();

        for verified in &self.instruments {
            let id = verified.manifest.mapping.instrument;

            if self.production_order_scope.as_ref().is_some_and(|scope| {
                !scope.contains(&id) && !journal.production_scope().contains(&id)
            }) {
                continue;
            }
            let definition = spot_instrument(verified, Currency::RUB(), Some(&mode.book))?;
            if let Some(native) = cache.instrument(&id) {
                anyhow::ensure!(
                    std::mem::discriminant(native) == std::mem::discriminant(&definition)
                        && native.quote_currency() == definition.quote_currency()
                        && native.price_increment() == definition.price_increment()
                        && native.price_precision() == definition.price_precision()
                        && native.size_precision() == definition.size_precision()
                        && native.lot_size() == definition.lot_size(),
                    "cached spot instrument {id} conflicts with the broker definition"
                );
            } else {
                missing.push(definition);
            }
        }
        Ok(missing)
    }

    fn publish_missing_spot_instruments(
        &self,
        mode: &SandboxMode,
        journal: &OrderJournal,
    ) -> anyhow::Result<()> {
        use nautilus_common::{live::runner::try_get_data_event_sender, messages::DataEvent};
        use nautilus_model::data::Data;

        // Verify all restored definitions before publishing newly configured listings.
        let missing = self.missing_spot_instruments(mode, journal)?;
        if missing.is_empty() {
            return Ok(());
        }
        let sender = try_get_data_event_sender().context("instrument data sender unavailable")?;
        for definition in missing {
            sender
                .send(DataEvent::Data(Data::Instrument(Box::new(definition))))
                .map_err(|_| anyhow::anyhow!("instrument data receiver closed"))?;
        }
        Ok(())
    }

    fn stage_opening_account(
        &self,
        trader: TraderId,
        history: &crate::history_recovery::ReconciledSpotHistory,
        balance: AccountBalance,
        at: UnixNanos,
        observation: Option<(&crate::accounts::AccountObservation, u64)>,
    ) -> anyhow::Result<ExecutionStartupAccount> {
        use nautilus_model::{accounts::CashAccount, instruments::Instrument};

        let currency = balance.currency;
        let mut instruments = HashMap::new();
        let book = self.sandbox.as_ref().map(|mode| mode.book.as_ref());

        for verified in &self.instruments {
            let manifest = &verified.manifest;

            if !matches!(
                manifest.family,
                InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
            ) {
                continue;
            }
            let instrument = spot_instrument(verified, currency, book)?;
            instruments.insert(instrument.id(), instrument);
        }
        let positions = history.native_positions_for_account(self.account, trader, &instruments)?;
        let mut account = AccountState::new(
            self.account,
            AccountType::Cash,
            vec![balance],
            vec![],
            true,
            UUID4::new(),
            at,
            at,
            Some(currency),
        );

        history.attach_cash_postings(&mut account)?;
        if let Some((inventory, max_age)) = observation {
            history.attach_bond_values(&mut account, &self.instruments, inventory, max_age, &[])?;
        }
        let mut definitions: Vec<_> = instruments.into_iter().collect();
        definitions.sort_unstable_by_key(|(id, _)| *id);
        Ok(ExecutionStartupAccount {
            account: AccountAny::Cash(CashAccount::new(account, false, false)),
            instruments: definitions
                .into_iter()
                .map(|(_, instrument)| instrument)
                .collect(),
            positions,
        })
    }

    pub(crate) fn cancel_plan(
        owner: &SandboxOrderClient,
        commands: Vec<CancelOrder>,
    ) -> anyhow::Result<Vec<(UUID4, UUID4)>> {
        // Resolve the complete set before the first mutation. A missing or
        // conflicting journal identity must not cancel a prefix of the batch.
        let mut command_ids = HashSet::new();
        let mut targets = HashSet::new();
        let mut plan = Vec::with_capacity(commands.len());

        for cmd in commands {
            let id = owner.retained_request(Some(cmd.client_order_id), cmd.venue_order_id)?;
            let order = owner
                .journal()
                .order(id)
                .context("unknown cancellation target")?;
            anyhow::ensure!(
                order.instrument() == cmd.instrument_id
                    && order.client_order_id() == cmd.client_order_id
                    && command_ids.insert(cmd.command_id)
                    && targets.insert(id),
                "duplicate or mismatched journal target"
            );
            owner
                .journal()
                .validate_cancel_identity(cmd.command_id, id)?;
            plan.push((cmd.command_id, id));
        }
        Ok(plan)
    }

    fn command_scope(&self) -> anyhow::Result<CommandScope<'_>> {
        let mode = self
            .sandbox
            .as_ref()
            .context("read-only reconciliation mode")?;
        Ok(CommandScope {
            client: self.id,
            account: self.account,
            trader: mode.trader,
            cache: &mode.cache,
            owner: self.owner()?,
            tasks: &self.tasks,
            dispatches: &self.dispatches,
        })
    }

    fn cancel_commands(&self, commands: &[CancelOrder]) -> anyhow::Result<()> {
        let scope = self.command_scope()?;
        scope.run(commands.iter().map(Request::from), |dispatch| {
            if let [cmd] = commands {
                let cache = scope.cache.try_borrow()?;
                if self.active_list.interrupt_local(&cache, self.id, cmd)? {
                    return Ok(());
                }
            }
            self.schedule_cancels(commands.to_vec(), dispatch)
        })
    }

    fn schedule_cancels(
        &self,
        commands: Vec<CancelOrder>,
        dispatch: Dispatch,
    ) -> anyhow::Result<()> {
        self.ready()?;
        let mode = self
            .sandbox
            .as_ref()
            .context("read-only reconciliation mode")?;
        let first = commands.first().context("empty cancellation batch")?;
        let verified = self
            .instruments
            .iter()
            .find(|v| v.manifest.mapping.instrument == first.instrument_id)
            .context("missing cancel instrument")?
            .clone();

        let snapshots = validate_cancel_targets(
            &mode.cache,
            self.id,
            self.account,
            mode.trader,
            first.instrument_id,
            &commands,
        )?;
        let trader = mode.trader;
        let health = self.private_health.borrow().clone();
        let source = health.financial_source().ok();
        let list = {
            let cache = mode.cache.try_borrow()?;
            self.active_list.matching(&cache, &commands)
        };
        let reservation = self.cancellations.reserve(&commands)?;
        let sender = try_get_exec_event_sender().context("execution event sender unavailable")?;
        let inner = Arc::clone(self.owner()?);
        let account = self.account;
        let source_client = self.id;
        let pages = self.max_pages;
        let cancel = self.tasks.cancellation_token();

        self.tasks.spawn(async move {
            let _reservation = reservation;
            let work = async {
                let targets = {
                    let mut owner = inner.lock().await;
                    dispatch
                        .cancel_orders(&mut owner, commands, &sender)
                        .await?
                };

                // Queued single-order cancellations get a turn before expensive
                // operation and fee lookups. Recheck ownership after each wait.
                for id in targets {
                    let result = async {
                        let mut owner = inner.lock().await;
                        let journal = owner.journal();
                        let order = journal.order(id).context("missing cancellation target")?;
                        anyhow::ensure!(
                            journal.current_query_request(order.client_order_id(), None)? == id,
                            "cancellation target superseded during reconciliation"
                        );
                        // A timeout or lost acknowledgement is not proof of cancellation.
                        let obs = owner.recover(id).await?;
                        let order = owner
                            .journal()
                            .order(id)
                            .context("missing cancellation target")?;
                        let report = crate::reports::order_report(account, order, &obs)?;
                        if obs.lots_executed > 0 && !obs.status.is_terminal() {
                            let facts = owner.active_spot_facts(id, &verified, pages).await?;
                            return publish_partial(
                                report,
                                ExecutionFactBatch {
                                    client_id: source_client,
                                    facts,
                                },
                                false,
                                &sender,
                            );
                        }

                        let cached = snapshots
                            .get(&order.client_order_id())
                            .context("missing cancellation snapshot")?;

                        if publish_cancel_facts_before_fee(
                            &owner,
                            id,
                            &verified,
                            source_client,
                            Some((cached, trader)),
                            &sender,
                        )? {
                            return Ok(());
                        }
                        let fills = CashFillRecovery {
                            client_id: source_client,
                            sender: &sender,
                            health: &health,
                            source,
                            cached: Some((cached, trader)),
                        }
                        .reconcile(&mut owner, &obs, &report, &verified, pages)
                        .await?;

                        if obs.lots_executed > 0 {
                            publish_execution_facts(&owner, id, &verified, source_client, &sender)?;
                        }
                        sender
                            .send(ExecutionEvent::Report(ExecutionReport::OrderWithFills(
                                Box::new(report),
                                fills,
                            )))
                            .map_err(|_| anyhow::anyhow!("execution receiver closed"))
                    }
                    .await;

                    if let Err(e) = result {
                        log::warn!("T-Bank cancellation target {id} needs recovery: {e:#}");
                    }
                }
                Ok::<(), anyhow::Error>(())
            };
            tokio::select! {
                biased;
                () = cancel.cancelled() => {},
                result = work => {
                    if let Err(e) = result {
                        log::warn!("T-Bank cancellation admission stopped: {e:#}");
                    }
                }
            }
        })?;

        if let Some(list) = list {
            list.interrupt();
        }
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    fn bond_economics(
        &self,
        trader_id: TraderId,
        client_id: Option<ClientId>,
        instrument_id: InstrumentId,
        ts_init: UnixNanos,
        side: OrderSide,
        quantity: Quantity,
        price: Option<Price>,
    ) -> anyhow::Result<BondOrderEconomics> {
        use nautilus_model::financial::{ExactMoney, QuantityUnit};

        self.ready()?;
        anyhow::ensure!(
            self.reported_bond_instruments().contains(&instrument_id)
                && client_id.is_none_or(|id| id == self.id)
                && self.startup_verified.load(Ordering::Acquire),
            "bond order is outside verified production scope"
        );
        let mode = self
            .sandbox
            .as_ref()
            .context("missing production bond terms")?;
        anyhow::ensure!(trader_id == mode.trader, "production bond trader mismatch");
        let at = get_atomic_clock_realtime().get_time_ns();
        let verified = self
            .owner()?
            .try_lock()
            .context("another reconciliation in progress")?
            .bond_reference(instrument_id, at, Some(ts_init))?;
        let terms = mode.book.resolve(instrument_id, at, at)?;
        let quantity = quantity.as_decimal();
        anyhow::ensure!(
            quantity > Decimal::ZERO && quantity.fract().is_zero() && terms.id == verified.terms_id,
            "production bond orders require whole securities and current terms"
        );
        let price = price
            .context("production bond limit required")?
            .as_decimal();
        let consideration = terms.money.bond_consideration(
            price,
            quantity,
            QuantityUnit::Native,
            verified.bond_accrued()?,
        )?;
        let dirty = consideration.dirty()?;
        // The asynchronous admission step also requires the exact broker fee quote.
        let (cash_required, title_required) = if side == OrderSide::Buy {
            (dirty, Decimal::ZERO)
        } else {
            (
                ExactMoney {
                    currency: dirty.currency,
                    amount_nanos: 0,
                },
                quantity,
            )
        };
        Ok(BondOrderEconomics {
            consideration,
            cash_required,
            title_required,
        })
    }

    fn ready(&self) -> anyhow::Result<()> {
        anyhow::ensure!(self.connected, "sandbox reconciliation client disconnected");
        Ok(())
    }
    async fn refresh_execution_evidence(
        &self,
        inner: &mut SandboxOrderClient,
    ) -> anyhow::Result<(Vec<OrderStatusReport>, Vec<ExecutionFillFact>)> {
        inner
            .refresh_execution_evidence(self.account, &self.instruments, self.max_pages)
            .await
    }

    async fn bulk_fills(
        &self,
        owner: &mut SandboxOrderClient,
        cmd: &GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        let max_age_ns = self
            .sandbox
            .as_ref()
            .map_or(self.observation_budget_ns, |mode| mode.max_age_ns);
        anyhow::ensure!(
            owner.journal().rest_spot_baseline().is_some(),
            "verified opening history missing"
        );
        let (_, mut facts) = self.refresh_execution_evidence(owner).await?;
        let history = owner
            .reconcile_spot_history(&self.instruments, self.max_pages, max_age_ns)
            .await?;
        let baseline = owner
            .journal()
            .rest_spot_baseline()
            .context("verified opening history missing")?;
        baseline.verify_retained_extension(
            &history,
            &facts,
            &owner.journal().active_execution_venues()?,
        )?;
        let mut opening = baseline.opening_execution_facts(self.account, &self.instruments)?;
        owner.journal().preserve_opening_time(&mut opening);
        facts.extend(opening);
        crate::reports::selected_fills(cmd, self.account, facts)
    }

    async fn verified_active_cash(
        &self,
        owner: &mut SandboxOrderClient,
        mode: &SandboxMode,
        financial_source: FinancialSource,
        facts: &[ExecutionFillFact],
    ) -> anyhow::Result<ActiveCashSnapshot> {
        let snapshot = owner
            .active_cash_snapshot(
                &self.instruments,
                financial_source,
                mode.max_age_ns,
                self.max_pages,
                facts,
            )
            .await?;
        {
            let cache = mode.cache.try_borrow()?;
            crate::recovery::verify_native_active_recovery(
                owner,
                &cache,
                self.account,
                mode.trader,
                self.id,
                &self.instruments,
                &snapshot.inventory,
            )?;
        }
        anyhow::ensure!(
            self.private_health.borrow().is_current(financial_source),
            "private generation changed during active recovery"
        );
        Ok(snapshot)
    }
}

fn blocked() -> anyhow::Result<()> {
    anyhow::bail!("read-only T-Bank reconciliation client; execution admission unavailable")
}
#[async_trait(?Send)]
impl ExecutionClient for TBankReconciliationClient {
    fn is_connected(&self) -> bool {
        self.connected && (self.sandbox.is_none() || self.private_health.borrow().is_active())
    }
    fn client_id(&self) -> ClientId {
        self.id
    }
    fn account_id(&self) -> AccountId {
        self.account
    }
    fn venue(&self) -> Venue {
        Venue::from("MOEX")
    }
    fn oms_type(&self) -> OmsType {
        OmsType::Netting
    }
    fn get_account(&self) -> Option<AccountAny> {
        let mode = self.sandbox.as_ref()?;
        let cache = mode.cache.try_borrow().ok()?;
        cache.account(&self.account).map(|account| account.cloned())
    }
    fn requires_netting_reduction_target(&self) -> bool {
        self.sandbox.is_some()
    }

    fn execution_stream_check(&self) -> Option<ExecutionStreamCheck> {
        self.sandbox.as_ref()?;
        // Registration precedes connect. Follow replacement generations without
        // extending the lifetime of the client or its stream supervisor.
        let health = Rc::downgrade(&self.private_health);
        let startup = Arc::downgrade(&self.startup_verified);
        Some(Box::new(move || {
            startup
                .upgrade()
                .is_some_and(|verified| verified.load(Ordering::Acquire))
                && health.upgrade().is_some_and(|current| {
                    current
                        .try_borrow()
                        .is_ok_and(|streams| streams.is_healthy())
                })
        }))
    }

    fn order_release_check(&self) -> Option<OrderReleaseCheck> {
        let trader = self.sandbox.as_ref()?.trader;
        let bonds = self.reported_bond_instruments();

        let client = self.id;
        let account = self.account;
        let health = Rc::clone(&self.private_health);
        let startup = Arc::clone(&self.startup_verified);
        let cash = Arc::clone(&self.recovery_cash_cut);
        let tasks = Rc::downgrade(&self.tasks);
        let inner = self.inner.as_ref().map_or_default(Arc::downgrade);

        // The engine registers this callback before connect captures
        // accountless releases. Consult the current generation on every trigger.
        let interrupted = Rc::clone(&self.interrupted_releases);
        Some(Box::new(move |cache, order| {
            if !interrupted
                .try_borrow()
                .is_ok_and(|prior| prior.require_clear(cache, account).is_ok())
            {
                return false;
            }
            // Keep the original stop and its sibling in the emulator while a
            // private stream is reconciling or another command owns the client.
            // Submission checks the generation again after release.
            if !startup.load(Ordering::Acquire)
                || !health.borrow().is_healthy()
                || !tasks
                    .upgrade()
                    .is_some_and(|group| group.is_open() && group.is_empty())
            {
                return false;
            }
            let Some(inner) = inner.upgrade() else {
                return false;
            };
            let Ok(owner) = inner.try_lock() else {
                return false;
            };

            if bonds.contains(&order.instrument_id())
                && owner
                    .bond_reference(
                        order.instrument_id(),
                        get_atomic_clock_realtime().get_time_ns(),
                        None,
                    )
                    .is_err()
            {
                return false;
            }
            let Ok(cash) = cash.try_lock() else {
                return false;
            };
            cash.as_ref().is_some_and(|cut| {
                cut.allows_release(
                    owner.journal(),
                    cache,
                    account,
                    trader,
                    client,
                    order.parent_order_id(),
                )
            })
        }))
    }

    fn is_order_command_active(&self, order: &OrderAny) -> bool {
        self.submissions
            .borrow()
            .iter()
            .any(|cmd| submission_owns_order(cmd, self.account, order))
            || self.dispatches.covers_query(self.account, order)
    }

    fn retain_unresolved_submissions(&self) -> bool {
        true
    }
    fn requires_authoritative_fills(&self) -> bool {
        true
    }
    fn requires_durable_execution_facts(&self) -> bool {
        true
    }
    fn supports_order_status_query(&self, instrument: InstrumentId) -> bool {
        self.instruments
            .iter()
            .any(|item| item.manifest.mapping.instrument == instrument)
    }
    fn provides_bulk_position_coverage(&self, instrument: InstrumentId) -> bool {
        self.supports_order_status_query(instrument)
            && self
                .instruments
                .iter()
                .all(|item| item.manifest.family != InstrumentFamily::Currency)
    }
    fn generate_account_state(
        &self,
        _: Vec<AccountBalance>,
        _: Vec<MarginBalance>,
        _: bool,
        _: UnixNanos,
        _: Option<Params>,
    ) -> anyhow::Result<()> {
        blocked()
    }
    fn start(&mut self) -> anyhow::Result<()> {
        self.owner()?;
        Ok(())
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        self.cancel_recovery_timer();
        self.startup_verified.store(false, Ordering::Release);
        self.close_private_streams();
        self.opening_account = None;
        self.private_tasks.abort();
        self.tasks.abort();
        Ok(())
    }
    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()
    }
    fn dispose(&mut self) -> anyhow::Result<()> {
        if self.inner.is_none() {
            return Ok(());
        }
        self.stop()?;
        // A worker still draining a broker response keeps its own reference
        // until it exits. Never unlock the journal underneath that worker.
        self.inner.take();
        Ok(())
    }
    async fn connect(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.connected,
            "disconnect before opening a new private generation"
        );
        let lane = Arc::clone(self.owner()?);
        self.startup_verified.store(false, Ordering::Release);
        self.close_private_streams();

        if !self.tasks.is_open() {
            self.tasks
                .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
                .await?;
            self.tasks.start_generation()?;
        }
        let access = lane.lock().await.account_access().await?;
        if let Some(mode) = &self.sandbox {
            anyhow::ensure!(access.full_access, "sandbox account lacks full access");
            *self.interrupted_releases.try_borrow_mut()? = {
                let cache = mode.cache.try_borrow()?;
                crate::recovery::InterruptedReleases::capture(&cache, self.id, mode.trader, |id| {
                    self.instruments
                        .iter()
                        .any(|v| v.manifest.mapping.instrument == id)
                })
            };
            {
                let mut owner = lane.lock().await;
                let recheck = owner
                    .verify_delayed_order_acknowledgement(&self.instruments, self.max_pages)
                    .await;
                // Resolve eligible delayed acknowledgements first. A remaining
                // sandbox conflict cannot be repaired by reopening private streams.
                if owner.environment() == crate::tbank::Environment::Sandbox
                    && owner.journal().execution_conflict().is_some()
                {
                    log::warn!(
                        "T-Bank sandbox execution conflict remains after startup recheck, inspect the stopped journal before restarting"
                    );
                }
                recheck?;

                if owner.environment() == crate::tbank::Environment::Sandbox {
                    owner.journal().require_consistent_executions()?;
                }
            }

            if !self.private_tasks.is_open() {
                self.private_tasks
                    .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
                    .await?;
                self.private_tasks.start_generation()?;
            }
            anyhow::ensure!(
                self.private_tasks.is_empty(),
                "previous private generation still active"
            );
            let production_scope = self.production_order_scope.is_some();
            let lane_ref = &lane;
            let (trades, orders, positions, portfolio, snapshots) =
                private_handshake(|require_pair| {
                    Box::pin(async move {
                        let (mut trades, mut orders, mut positions, mut portfolio) = {
                            let owner = lane_ref.lock().await;
                            tokio::try_join!(
                                open_reader(PrivateStreamStage::OpenTrades, owner.private_stream()),
                                open_reader(
                                    PrivateStreamStage::OpenOrders,
                                    owner.private_order_stream()
                                ),
                                open_reader(
                                    PrivateStreamStage::OpenPositions,
                                    owner.financial_stream(true)
                                ),
                                open_reader(
                                    PrivateStreamStage::OpenPortfolio,
                                    owner.financial_stream(false)
                                )
                            )?
                        };
                        open_reader(PrivateStreamStage::ConfirmOrders, orders.acknowledge())
                            .await?;
                        open_reader(
                            PrivateStreamStage::ConfirmTrades,
                            trades.acknowledge(&orders),
                        )
                        .await?;
                        let (left, right) = tokio::try_join!(
                            initial_snapshot(
                                PrivateStreamStage::InitialPositions,
                                positions.next_observation()
                            ),
                            initial_snapshot(
                                PrivateStreamStage::InitialPortfolio,
                                portfolio.next_observation()
                            ),
                        )?;
                        let snapshots =
                            initial_financial(left, right, production_scope, require_pair)?;
                        Ok((trades, orders, positions, portfolio, snapshots))
                    })
                })
                .await?;
            let (financial_source, financial_streams, production_positions) = match snapshots {
                InitialFinancial::Pair(initial_positions, initial_portfolio) => {
                    let mut owner = lane.lock().await;
                    owner.retain_financial(initial_positions)?;
                    owner.retain_financial(initial_portfolio)?;
                    (
                        FinancialSource::Private(positions.session(), portfolio.session()),
                        Some((positions, portfolio)),
                        None,
                    )
                }
                InitialFinancial::Rest(initial_positions) => {
                    if initial_positions.is_none() {
                        log::warn!(
                            "T-Bank financial streams sent no initial snapshots, reconciling REST inventory"
                        );
                    }
                    (
                        FinancialSource::Rest(orders.session()),
                        None,
                        initial_positions,
                    )
                }
            };
            // Do not reuse health across generations: a delayed old task drop
            // must never clear a new generation.
            *self.private_health.borrow_mut() = crate::private_supervisor::PrivateHealth::bind(
                &mode.control,
                self.startup_verified.clone(),
            );
            let recovery = crate::private_supervisor::PrivateRecovery {
                owner: Arc::clone(&lane),
                health: self.private_health.borrow().clone(),
                cancel: self.private_tasks.cancellation_token(),
                account: self.account,
                instruments: self.instruments.clone(),
                max_age: mode.max_age_ns,
                max_pages: self.max_pages,
            };
            let spawned = self.private_tasks.spawn_named(
                "tbank-private-supervisor",
                recovery.run(trades, orders, financial_streams),
            );

            if let Err(e) = spawned {
                self.close_private_streams();
                return Err(e.into());
            }
            let reconciled = async {
                let mut owner = lane.lock().await;

                if self.production_order_scope.is_some() {
                    owner.start_bond_references(
                        &self.instruments,
                        Arc::clone(&mode.book),
                        mode.max_age_ns,
                        &self.private_tasks,
                    )?;
                }
                let broker = owner.account_observation(&self.instruments).await?;

                if let Some(initial) = &production_positions {
                    anyhow::ensure!(
                        initial.account == owner.journal().account(),
                        "production private account mismatch"
                    );
                    let inventory =
                        crate::financial_inventory::PositionInventory::initial(&initial.payload)?;

                    if owner.journal().pending().is_empty() {
                        inventory.verify_positions(&broker)?;
                    } else {
                        inventory.verify_recovery_positions(&broker)?;
                    }
                }

                if matches!(financial_source, FinancialSource::Private(..)) {
                    financial_source.verify_inventory(owner.journal(), &broker, true)?;
                }
                let history = if owner.journal().requests().is_empty() {
                    Some(
                        owner
                            .retain_rest_spot_baseline(
                                &self.instruments,
                                &broker,
                                self.max_pages,
                                mode.max_age_ns,
                            )
                            .await?,
                    )
                } else {
                    if matches!(financial_source, FinancialSource::Rest(_)) {
                        owner.collect_orders(self.account, false).await?;
                        let next = owner.account_observation(&self.instruments).await?;
                        broker.verify_convergence(
                            &next,
                            get_atomic_clock_realtime().get_time_ns(),
                            mode.max_age_ns,
                            mode.max_age_ns,
                        )?;
                    }
                    None
                };
                financial_source.verify_membership(owner.journal())?;
                let has_account = {
                    let cache = mode.cache.try_borrow()?;
                    match cache.account(&self.account) {
                        Some(account) => {
                            anyhow::ensure!(
                                matches!(&*account, AccountAny::Cash(_)),
                                "native sandbox account must be cash"
                            );
                            true
                        }
                        None => {
                            anyhow::ensure!(
                                cache
                                    .positions(None, None, None, Some(&self.account), None)
                                    .is_empty(),
                                "existing native positions require explicit recovery"
                            );
                            false
                        }
                    }
                };
                let opening_account = if has_account {
                    self.publish_missing_spot_instruments(mode, owner.journal())?;
                    // The engine must replay retained fills before comparing
                    // quantities which may have changed during the outage.
                    if history.is_some() {
                        broker.verify_positions(&crate::recovery::sandbox_position_quantities(
                            owner.journal(),
                            &*mode.cache.try_borrow()?,
                            self.account,
                            mode.trader,
                        )?)?;
                    }
                    None
                } else {
                    let history = history
                        .context("opening recovery requires a journal without native orders")?;
                    let (balance, at) = if history.executions.is_empty() {
                        owner
                            .bootstrap_cash(&self.instruments, mode.max_age_ns)
                            .await?
                    } else {
                        owner
                            .refresh_cash(
                                &self.instruments,
                                financial_source,
                                &history.positions,
                                mode.max_age_ns,
                            )
                            .await?
                    };
                    let cash = Decimal::try_from_i128_with_scale(history.cash_nanos, 9)?;
                    anyhow::ensure!(
                        balance.total.as_decimal() == cash,
                        "opening cash differs from confirmed history"
                    );
                    Some(self.stage_opening_account(
                        mode.trader,
                        &history,
                        balance,
                        at,
                        Some((&broker, mode.max_age_ns)),
                    )?)
                };
                drop(owner);
                anyhow::ensure!(
                    self.private_health.borrow().is_current(financial_source),
                    "private streams changed during sandbox startup reconciliation"
                );
                Ok::<_, anyhow::Error>(opening_account)
            }
            .await;
            let opening_account = match reconciled {
                Ok(opening_account) => opening_account,
                Err(e) => {
                    self.close_private_streams();
                    self.private_tasks.abort();
                    log::warn!("T-Bank startup reconciliation failed");
                    return Err(e);
                }
            };
            self.opening_account = opening_account;
            let install = (|| -> anyhow::Result<String> {
                let name = format!("tbank-recovery-{}", self.id);
                crate::automatic_recovery::AutoRecovery {
                    owner: Arc::downgrade(&lane),
                    cache: mode.cache.clone(),
                    account: self.account,
                    trader: mode.trader,
                    client_id: self.id,
                    health: self.private_health.borrow().clone(),
                    startup_verified: self.startup_verified.clone(),
                    production: self.production_order_scope.is_some(),
                    list_sync: self.list_sync.clone(),
                    cash_cut: self.recovery_cash_cut.clone(),
                    instruments: self.instruments.clone(),
                    max_age: mode.max_age_ns,
                    max_pages: self.max_pages,
                    sender: try_get_exec_event_sender()
                        .context("execution event sender unavailable")?,
                    spawner: self.tasks.spawner()?,
                }
                .install(&mode.clock, &name)?;
                Ok(name)
            })();

            match install {
                Ok(name) => self.recovery_timer = Some(name),
                Err(e) => {
                    self.close_private_streams();
                    self.private_tasks.abort();
                    self.tasks.abort();
                    return Err(e);
                }
            }
        }
        self.connected = true;
        Ok(())
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        self.cancel_recovery_timer();
        self.startup_verified.store(false, Ordering::Release);
        self.close_private_streams();
        self.opening_account = None;
        self.private_tasks.begin_shutdown();
        self.tasks.begin_shutdown();
        self.private_tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
            .await?;
        self.tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
            .await?;
        Ok(())
    }
    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        self.dispatch_cash(vec![cmd], false)
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        self.ready()
            .context("T-Bank direct order list requires a connected client")?;
        let mode = self
            .sandbox
            .as_ref()
            .context("read-only reconciliation mode")?;
        anyhow::ensure!(
            self.production_order_scope
                .as_ref()
                .is_none_or(|scope| scope.contains(&cmd.instrument_id))
                && self
                    .instruments
                    .iter()
                    .any(
                        |verified| verified.manifest.mapping.instrument == cmd.instrument_id
                            && matches!(
                                verified.manifest.family,
                                InstrumentFamily::Share | InstrumentFamily::Fund
                            )
                    ),
            "cash lists require a verified share or fund in scope"
        );
        let commands = {
            let cache = mode.cache.try_borrow()?;
            let owner = self.owner()?.try_lock()?;
            let commands =
                crate::order_list::cash_commands(&cache, &owner, self.id, mode.trader, &cmd)?;
            anyhow::ensure!(
                commands.iter().all(|leg| owner
                    .journal()
                    .request_for_client(leg.client_order_id)
                    .is_none()
                    && owner.journal().proves_not_dispatched(leg.command_id)),
                "cash list contains a retained request"
            );
            commands
        };
        self.dispatch_cash(commands, true)
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.command_scope()?
            .run([Request::from(&cmd)], |dispatch| {
                self.schedule_modifications(vec![cmd], dispatch)
            })
    }

    fn batch_modify_orders(&self, cmd: BatchModifyOrders) -> anyhow::Result<()> {
        self.command_scope()?
            .run(cmd.modifies.iter().map(Request::from), |dispatch| {
                validate_modify_batch(&cmd)?;
                self.schedule_modifications(cmd.modifies.clone(), dispatch)
            })
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        self.cancel_commands(&[cmd])
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        self.ready()?;
        let mode = self
            .sandbox
            .as_ref()
            .context("read-only reconciliation mode")?;
        anyhow::ensure!(
            cmd.trader_id == mode.trader
                && cmd.client_id.is_none_or(|id| id == self.id)
                && cmd.params.is_none()
                && self
                    .instruments
                    .iter()
                    .any(|v| v.manifest.mapping.instrument == cmd.instrument_id),
            "unsupported cancel-all routing"
        );
        let commands = cancel_all_targets(&mode.cache, self.id, self.account, &cmd)?;
        {
            let cache = mode.cache.try_borrow()?;
            self.active_list.interrupt_all(&cache, self.id, &cmd)?;
        }

        if commands.is_empty() {
            return Ok(());
        }
        self.cancel_commands(&commands)
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        self.command_scope()?
            .run(cmd.cancels.iter().map(Request::from), |dispatch| {
                validate_cancel_batch(&cmd, self.id)?;
                self.schedule_cancels(cmd.cancels.clone(), dispatch)
            })
    }

    fn query_account(&self, cmd: QueryAccount) -> anyhow::Result<()> {
        self.ready()?;
        let mode = self
            .sandbox
            .as_ref()
            .context("read-only reconciliation mode")?;
        anyhow::ensure!(
            cmd.trader_id == mode.trader
                && cmd.account_id == self.account
                && cmd.client_id.is_none_or(|id| id == self.id)
                && cmd.params.is_none(),
            "account query scope mismatch"
        );
        anyhow::ensure!(
            self.tasks.is_empty() && self.private_health.borrow().is_healthy(),
            "account refresh unavailable"
        );
        let financial_source = self.private_health.borrow().financial_source()?;
        let (native, positions, orders, evidence, active, cut) = {
            let owner = self
                .owner()?
                .try_lock()
                .context("another reconciliation in progress")?;
            let cache = mode.cache.try_borrow()?;
            let native = cache
                .account(&self.account)
                .context("native account not initialized")?
                .cloned();
            let balance = crate::recovery::reported_rub_balance(&native)?;
            let positions = crate::recovery::sandbox_position_quantities(
                owner.journal(),
                &cache,
                self.account,
                mode.trader,
            )?;
            let orders = crate::recovery::capture_retained_orders(
                owner.journal(),
                &cache,
                self.account,
                mode.trader,
                self.id,
                None,
            )?;
            let evidence =
                crate::recovery::RecoveryFeeEvidence::capture(&cache, self.account, &orders)?;
            let active = evidence.verify_cash_query(
                &owner,
                self.account,
                mode.trader,
                &orders,
                &self.instruments,
            )?;
            financial_source.verify_membership(owner.journal())?;
            let cut = crate::automatic_recovery::CashCut::capture(owner.journal(), balance);
            (native, positions, orders, evidence, active, cut)
        };
        let production = self.production_order_scope.is_some();
        let pages = self.max_pages;
        let cash = Arc::clone(&self.recovery_cash_cut);
        let inner = Arc::clone(self.owner()?);
        let health = self.private_health.borrow().clone();
        let trader = mode.trader;
        let account = self.account;
        let max_age = mode.max_age_ns;
        let instruments = self.instruments.clone();
        let sender = try_get_exec_event_sender().context("execution event sender unavailable")?;
        let cancel = self.tasks.cancellation_token();
        self.tasks.spawn(async move{
            let result=tokio::select!{
                biased;
                ()=cancel.cancelled()=>return,
                result=async{
                    let mut owner=inner.lock().await;
                    let native_balance = crate::recovery::reported_rub_balance(&native)?;
                    let verify = |owner: &SandboxOrderClient| -> anyhow::Result<()> {
                        anyhow::ensure!(health.is_current(financial_source) && cut.current(owner.journal(), &native_balance)
                            && evidence.verify_cash_query(owner, account, trader, &orders, &instruments)? == active,
                            "private stream or order inventory changed during account query");
                        Ok(())
                    };
                    verify(&owner)?;
                    let (balance,event) = if active {
                        owner.refresh_active_cash(&instruments, financial_source, &positions,
                            &native, max_age, pages).await?
                    } else {
                        let (balance,at) = owner.refresh_cash(&instruments,financial_source,&positions,max_age).await?;
                        let event = if production {
                            Some(owner.production_cash_history_event(
                                &native, &instruments, &positions, balance, max_age, pages,
                            ).await?)
                        } else {
                            crate::recovery::cash_refresh_event(&native,balance,at)?
                        };
                        (balance,event)
                    };
                    verify(&owner)?;
                    if let Some(event) = event {
                        sender.send(ExecutionEvent::Account(event))
                            .map_err(|_|anyhow::anyhow!("account state receiver closed"))?;
                    }
                    if active {
                        *cash.lock().map_err(|_| anyhow::anyhow!("cash cut lock poisoned"))? =
                            Some(crate::automatic_recovery::CashCut::capture(owner.journal(), balance));
                    }
                    Ok::<(),anyhow::Error>(())
                }=>result,
            };

            if let Err(e)=result{log::warn!("T-Bank cash refresh withheld: {e:#}");}
        })?;
        Ok(())
    }
    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        self.ready()?;
        anyhow::ensure!(
            cmd.params.is_none() && cmd.client_id.is_none_or(|id| id == self.id),
            "unsupported query parameters or client identity"
        );
        let cached = if let Some(mode) = &self.sandbox {
            let cache = mode.cache.try_borrow()?;
            let order = cache.try_order_owned(&cmd.client_order_id)?;
            anyhow::ensure!(
                mode.trader == cmd.trader_id
                    && order.trader_id() == mode.trader
                    && order.strategy_id() == cmd.strategy_id
                    && order.instrument_id() == cmd.instrument_id
                    && cache.client_id(&cmd.client_order_id) == Some(&self.id),
                "query cache identity mismatch"
            );

            if self
                .submissions
                .borrow()
                .iter()
                .any(|pending| submission_covers_query(pending, self.account, &cmd, &order))
            {
                log::debug!(
                    "T-Bank query joined pending submission for {}",
                    cmd.client_order_id
                );
                return Ok(());
            }
            anyhow::ensure!(
                order.account_id() == Some(self.account),
                "query account mismatch"
            );

            if cmd.venue_order_id == order.venue_order_id()
                && self.dispatches.covers_query(self.account, &order)
            {
                log::debug!(
                    "T-Bank query joined pending command for {}",
                    cmd.client_order_id
                );
                return Ok(());
            }
            Some(order)
        } else {
            None
        };
        anyhow::ensure!(self.tasks.len() < 4, "execution query capacity exhausted");
        // Validate scope on the core thread before starting an owned worker.
        let inner = self
            .owner()?
            .try_lock()
            .context("another reconciliation is in progress")?;
        let id = inner.retained_request(Some(cmd.client_order_id), cmd.venue_order_id)?;
        let order = inner
            .journal()
            .order(id)
            .context("missing original request")?;
        anyhow::ensure!(
            order.instrument() == cmd.instrument_id,
            "query instrument mismatch"
        );
        let verified = self
            .instruments
            .iter()
            .find(|v| v.manifest.mapping.instrument == cmd.instrument_id)
            .context("missing verified instrument")?
            .clone();
        drop(inner);
        let sender = try_get_exec_event_sender().context("execution event sender unavailable")?;
        let inner = Arc::clone(self.owner()?);
        let account = self.account;
        let source_client = self.id;
        let pages = self.max_pages;
        let health = self.private_health.borrow().clone();
        let source = cached.as_ref().and_then(|_| health.financial_source().ok());
        let cancel = self.tasks.cancellation_token();
        self.tasks.spawn(async move {
            let result = tokio::select! {
                biased;
                ()=cancel.cancelled()=>return,
                result=async{
                    let mut owner=inner.lock().await;
                    anyhow::ensure!(
                        owner.retained_request(Some(cmd.client_order_id),cmd.venue_order_id)? == id,
                        "order query superseded during reconciliation"
                    );
                    let obs=owner.recover(id).await?;
                    let order=owner.journal().order(id).context("missing retained request")?;
                    let report=crate::reports::order_report(account,order,&obs)?;
                    if obs.lots_executed>0 && !obs.status.is_terminal(){
                        let facts=owner.active_spot_facts(id,&verified, pages).await?;
                        if let Some(order) = &cached {
                            crate::recovery::verify_active_fact_prefix(order,cmd.trader_id,&report,&facts)?;
                        }
                        let accept=cached.as_ref().is_some_and(|order| order.status()==OrderStatus::Submitted);
                        publish_partial(report,ExecutionFactBatch{client_id:source_client,facts},accept,&sender)?;
                        return Ok::<_,anyhow::Error>(None);
                    }
                    if publish_cancel_facts_before_fee(&owner,id,&verified,source_client,cached.as_ref().map(|order| (order,cmd.trader_id)),&sender)? {
                        return Ok(None);
                    }
                    let fills=CashFillRecovery {
                        client_id:source_client,sender:&sender,health:&health,source,
                        cached:cached.as_ref().map(|order|(order,cmd.trader_id)),
                    }.reconcile(&mut owner,&obs,&report,&verified,pages).await?;
                    if obs.lots_executed>0{
                        publish_execution_facts(&owner,id,&verified,source_client,&sender)?;
                    }
                    Ok::<_,anyhow::Error>(Some((report,fills)))
                }=>result,
            };

            match result {
                Ok(Some((report, fills))) if !cancel.is_cancelled() => {
                    let event = ExecutionEvent::Report(ExecutionReport::OrderWithFills(
                        Box::new(report),
                        fills,
                    ));

                    if sender.send(event).is_err() {
                        log::error!("execution report receiver closed");
                    }
                }
                Err(e) => log::warn!("T-Bank order reconciliation withheld: {e:#}"),
                _ => {}
            }
        })?;
        Ok(())
    }
    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        self.ready()?;
        anyhow::ensure!(cmd.params.is_none(), "unsupported query parameters");
        let mut inner = self.owner()?.lock().await;
        let max_age_ns = self
            .sandbox
            .as_ref()
            .map_or(self.observation_budget_ns, |mode| mode.max_age_ns);

        if let Some(report) = inner
            .opening_order_report(cmd, &self.instruments, self.max_pages, max_age_ns)
            .await?
        {
            return Ok(Some(report));
        }
        let id = inner.retained_request(cmd.client_order_id, cmd.venue_order_id)?;
        let order = inner
            .journal()
            .order(id)
            .context("missing original request")?;
        anyhow::ensure!(
            cmd.instrument_id.is_none_or(|v| v == order.instrument()),
            "query instrument mismatch"
        );
        Ok(Some(inner.recover_report(self.account, id).await?))
    }
    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.ready()?;
        anyhow::ensure!(
            self.instruments.is_empty()
                || cmd
                    .instrument_id
                    .is_none_or(|id| self.supports_order_status_query(id)),
            "order request outside configured instrument scope"
        );
        let mut inner = self.owner()?.lock().await;
        let Some(params) = &cmd.params else {
            return inner.query_order_status_reports(self.account, cmd).await;
        };
        anyhow::ensure!(
            params.len() == 1 && params.get_bool("include_opening").is_some(),
            "invalid retained order query"
        );
        let mut local = cmd.clone();
        local.params = None;
        let mut reports = if params.get_bool("include_opening") == Some(true) {
            let max_age_ns = self
                .sandbox
                .as_ref()
                .map_or(self.observation_budget_ns, |mode| mode.max_age_ns);
            inner
                .opening_order_reports(&local, &self.instruments, self.max_pages, max_age_ns)
                .await?
        } else {
            Vec::new()
        };
        reports.extend(
            inner
                .query_order_status_reports(self.account, &local)
                .await?,
        );
        Ok(reports)
    }
    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        self.ready()?;
        crate::reports::validate_fill_query(&cmd, &self.instruments)?;
        let mut inner = self.owner()?.lock().await;
        let Some(venue) = cmd.venue_order_id else {
            return self.bulk_fills(&mut inner, &cmd).await;
        };

        if inner.journal().opening_fill_query(&cmd)? {
            return self.bulk_fills(&mut inner, &cmd).await;
        }
        let id = inner.retained_request(None, Some(venue))?;
        let order = inner
            .journal()
            .order(id)
            .context("missing original request")?;
        let instrument = order.instrument();
        anyhow::ensure!(
            cmd.instrument_id.is_none_or(|v| v == instrument),
            "fill instrument mismatch"
        );
        let verified = self
            .instruments
            .iter()
            .find(|v| v.manifest.mapping.instrument == instrument)
            .context("missing verified fill instrument")?;
        let rows = inner
            .recover_fills(self.account, id, verified, self.max_pages)
            .await?;
        Ok(rows
            .into_iter()
            .filter(|r| {
                cmd.start.is_none_or(|t| r.ts_event >= t) && cmd.end.is_none_or(|t| r.ts_event <= t)
            })
            .collect())
    }
    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        self.ready()?;
        crate::reports::validate_position_query(cmd, &self.instruments)?;
        let owner = self.owner()?.lock().await;
        let budget = self
            .sandbox
            .as_ref()
            .map_or(self.observation_budget_ns, |mode| mode.max_age_ns);
        owner
            .position_snapshot(&self.instruments, cmd.instrument_id, budget)
            .await
    }
    async fn refresh_retained_execution_fee_correction(
        &self,
    ) -> anyhow::Result<Option<ExecutionFeeCorrectionDraft>> {
        // Explicit recovery is permitted with the locked journal even when
        // normal startup is blocked. No trading command or event is dispatched.
        let mut owner = self.owner()?.lock().await;
        let Some(review) = owner.journal().execution_conflict_review()? else {
            return Ok(None);
        };
        let verified = self
            .instruments
            .iter()
            .find(|v| review.original_order.matches_listing(v))
            .context("missing verified correction instrument")?;
        let proof = owner
            .refresh_verified_fee_correction(verified, self.max_pages)
            .await?;
        let draft = proof.native_draft(self.id)?;
        anyhow::ensure!(
            draft.account_id == self.account,
            "correction journal account mismatch"
        );
        Ok(Some(draft))
    }
    async fn generate_retained_execution_facts(
        &self,
    ) -> anyhow::Result<Option<Vec<ExecutionFillFact>>> {
        Ok(self
            .generate_retained_execution_recovery()
            .await?
            .map(|recovery| recovery.facts))
    }
    async fn generate_retained_execution_recovery(
        &self,
    ) -> anyhow::Result<Option<RetainedExecutionRecovery>> {
        self.ready()?;
        let mut inner = self.owner()?.lock().await;
        let (orders, mut facts) = self.refresh_execution_evidence(&mut inner).await?;

        if let Some(mode) = &self.sandbox {
            let cache = mode.cache.try_borrow()?;
            inner.journal().verify_recovery_batch(
                &cache,
                self.id,
                mode.trader,
                &self.instruments,
                &orders,
            )?;

            for report in &orders {
                let order_id = report
                    .client_order_id
                    .context("missing retained cash order identity")?;
                let id = inner
                    .journal()
                    .request_for_client(order_id)
                    .context("missing retained cash request")?;
                let intent = inner.journal().submission_intent(id)?;
                if intent.direct_submission().is_some()
                    || intent.release_submission().is_some()
                    || intent.bracket_submission.is_some()
                    || intent.list_submission().is_some()
                {
                    let order = cache.try_order_owned(&order_id)?;
                    crate::recovery::verify_retained_cash_submission(
                        inner.journal(),
                        id,
                        &order,
                        &cache,
                        mode.trader,
                        self.id,
                        self.account,
                    )?;
                }

                if inner.journal().replacement_target(id).is_none() {
                    continue;
                }
                anyhow::ensure!(
                    cache.client_id(&order_id) == Some(&self.id),
                    "replacement recovery routing mismatch"
                );
                let mut cached = cache.try_order_owned(&order_id)?;
                anyhow::ensure!(
                    cached.trader_id() == mode.trader && report.account_id == self.account,
                    "replacement recovery account mismatch"
                );
                project_replacement(inner.journal(), id, &mut cached, report)?;
            }
        }
        facts.sort_by_cached_key(|fact| {
            (
                fact.ts_event,
                fact.instrument_id.to_string(),
                fact.trade_id.to_string(),
            )
        });
        Ok(Some(RetainedExecutionRecovery {
            orders: Some(orders),
            facts,
            option_deliveries: Vec::new(),
        }))
    }
    fn retained_original_acceptance(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderAccepted>> {
        crate::recovery::original_acceptance(self.owner()?.try_lock()?.journal(), order, report)
    }

    fn retained_order_updates(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Vec<OrderUpdated>> {
        let mode = self
            .sandbox
            .as_ref()
            .context("missing native replacement scope")?;
        confirmed_updates(
            self.owner()?.try_lock()?.journal(),
            order,
            report,
            mode.trader,
        )
    }

    fn retained_modify_undispatched(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
        command_id: UUID4,
    ) -> anyhow::Result<bool> {
        let Some(mode) = &self.sandbox else {
            return Ok(false);
        };
        let owner = self.owner()?.try_lock()?;
        Ok(order.trader_id() == mode.trader
            && report.account_id == self.account
            && owner.account_id()? == self.account
            && owner.journal().modify_undispatched(
                order.client_order_id(),
                report.venue_order_id,
                command_id,
            ))
    }

    fn retained_cancel_undispatched(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
        command_id: UUID4,
    ) -> anyhow::Result<bool> {
        let Some(mode) = &self.sandbox else {
            return Ok(false);
        };
        let owner = self.owner()?.try_lock()?;
        Ok(order.trader_id() == mode.trader
            && report.account_id == self.account
            && owner.account_id()? == self.account
            && owner.journal().cancel_undispatched(
                order.client_order_id(),
                report.venue_order_id,
                command_id,
            ))
    }

    fn retained_direct_submission(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        let owner = self.owner()?.try_lock()?;
        anyhow::ensure!(
            report.account_id == self.account
                && owner.account_id()? == self.account
                && order.order_list_id().is_none(),
            "expected standalone cash order"
        );
        crate::recovery::retained_submission(owner.journal(), order, report)
    }

    fn retained_list_submission(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        let owner = self.owner()?.try_lock()?;
        anyhow::ensure!(
            order.order_list_id().is_some()
                && order.contingency_type().is_none()
                && report.account_id == self.account,
            "expected independent cash limit for this account"
        );
        crate::recovery::retained_submission(owner.journal(), order, report)
    }

    fn retained_undispatched_orders(&self) -> anyhow::Result<Vec<(ClientOrderId, UUID4)>> {
        let owner = self.owner()?.try_lock()?;
        let receipts = owner.journal().undispatched_queue()?;
        if receipts.is_empty() {
            return Ok(Vec::new());
        }
        anyhow::ensure!(
            !self.startup_verified.load(Ordering::Acquire) && self.tasks.is_empty(),
            "standalone order recovery requires startup"
        );
        let mode = self
            .sandbox
            .as_ref()
            .context("original execution cache required")?;
        let cache = mode.cache.try_borrow()?;
        let mut orders = Vec::with_capacity(receipts.len());

        for row in receipts {
            row.verify_native(&cache, self.id, mode.trader, &self.instruments)?;
            orders.push((row.id, row.init));
        }
        Ok(orders)
    }

    fn retained_undispatched_lists(&self) -> anyhow::Result<Vec<UndispatchedOrderList>> {
        let owner = self.owner()?.try_lock()?;
        if !owner.journal().has_pending_list_members()? {
            return Ok(Vec::new());
        }
        anyhow::ensure!(
            !self.startup_verified.load(Ordering::Acquire) && self.tasks.is_empty(),
            "list recovery requires startup"
        );
        let mode = self
            .sandbox
            .as_ref()
            .context("original execution cache required")?;
        owner.journal().undispatched_lists(
            &*mode.cache.try_borrow()?,
            self.id,
            mode.trader,
            &self.instruments,
        )
    }

    fn confirms_mixed_list_member(
        &self,
        head: &OrderAny,
        member: &OrderAny,
    ) -> anyhow::Result<bool> {
        self.owner()?
            .try_lock()?
            .journal()
            .confirms_mixed_list_member(head, member)
    }

    fn retained_undispatched_list_members(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Vec<(ClientOrderId, UUID4)>> {
        crate::order_list::undispatched_members(self.owner()?.try_lock()?.journal(), order, report)
    }

    fn retained_oto_submission(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        let owner = self.owner()?.try_lock()?;
        let mode = self
            .sandbox
            .as_ref()
            .context("missing native bracket scope")?;
        anyhow::ensure!(
            owner.environment() == crate::tbank::Environment::Sandbox
                && report.account_id == self.account
                && owner.account_id()? == self.account,
            "expected sandbox cash bracket"
        );
        let journal = owner.journal();
        let request = journal
            .request_for_client(order.client_order_id())
            .context("missing retained bracket request")?;
        let intent = journal.submission_intent(request)?;
        anyhow::ensure!(
            intent.bracket_submission.is_some(),
            "missing bracket submission"
        );
        let cache = mode.cache.try_borrow()?;
        crate::recovery::verify_retained_cash_submission(
            journal,
            request,
            order,
            &cache,
            mode.trader,
            self.id,
            self.account,
        )?;
        crate::recovery::retained_submission(journal, order, report)
    }

    fn retained_release_submission(
        &self,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        self.owner()?
            .try_lock()?
            .retained_release_submission(report)
    }

    fn order_clock_lag_tolerance_ns(&self) -> u64 {
        crate::orders::MAX_BROKER_CLOCK_LAG_NS
    }

    fn startup_account(&self) -> Option<ExecutionStartupAccount> {
        self.opening_account.clone()
    }

    fn reported_bond_instrument(&self) -> Option<InstrumentId> {
        match self.reported_bond_instruments().as_slice() {
            [instrument] => Some(*instrument),
            _ => None,
        }
    }

    fn reported_bond_instruments(&self) -> Vec<InstrumentId> {
        let Some(scope) = &self.production_order_scope else {
            return Vec::new();
        };
        self.instruments
            .iter()
            .filter(|row| {
                row.manifest.family == InstrumentFamily::Bond
                    && scope.contains(&row.manifest.mapping.instrument)
                    && row.production_bond_nominal().is_ok()
            })
            .map(|row| row.manifest.mapping.instrument)
            .collect()
    }

    fn reports_bond_settlement(&self, instrument: InstrumentId) -> bool {
        self.production_order_scope.is_some()
            && self.instruments.iter().any(|row| {
                row.manifest.family == InstrumentFamily::Bond
                    && row.manifest.mapping.instrument == instrument
            })
    }

    fn reported_bond_order_economics(
        &self,
        command: &SubmitOrder,
    ) -> anyhow::Result<BondOrderEconomics> {
        let mode = self
            .sandbox
            .as_ref()
            .context("missing production bond terms")?;
        let order = mode
            .cache
            .try_borrow()?
            .try_order_owned(&command.client_order_id)?;
        let command_at = crate::orders::bond_admission_time(command, &order)?;
        self.bond_economics(
            command.trader_id,
            command.client_id,
            command.instrument_id,
            command_at,
            command.order_init.order_side,
            command.order_init.quantity,
            command.order_init.price,
        )
    }

    fn reported_bond_modify_economics(
        &self,
        command: &ModifyOrder,
        order: &OrderAny,
    ) -> anyhow::Result<BondOrderEconomics> {
        self.bond_economics(
            command.trader_id,
            command.client_id,
            command.instrument_id,
            command.ts_init,
            order.order_side(),
            command.quantity.unwrap_or(order.quantity()),
            command.price.or(order.price()),
        )
    }

    async fn generate_startup_cash_state(&self) -> anyhow::Result<Option<AccountState>> {
        self.ready()?;
        let Some(mode) = &self.sandbox else {
            return Ok(None);
        };
        let mut owner = self.owner()?.lock().await;
        let requests = owner.journal().requests();
        let production = self.production_order_scope.is_some();

        if requests.is_empty() && !production {
            return Ok(None);
        }
        let financial_source = self.private_health.borrow().financial_source()?;

        if !owner.journal().pending().is_empty() {
            let mut facts = Vec::new();

            for request in &requests {
                let retained = owner
                    .journal()
                    .order(*request)
                    .context("missing retained order")?;
                let verified = self
                    .instruments
                    .iter()
                    .find(|instrument| {
                        instrument.manifest.mapping.instrument == retained.instrument()
                    })
                    .context("missing verified instrument for retained cash")?;
                facts.extend(owner.retained_execution_facts(*request, verified)?);
            }
            let ActiveCashSnapshot {
                history,
                balance,
                inventory,
            } = self
                .verified_active_cash(&mut owner, mode, financial_source, &facts)
                .await?;
            let cache = mode.cache.try_borrow()?;
            let account = cache
                .account(&self.account)
                .context("native cash account unavailable")?;
            let mut event = crate::recovery::reported_cash_event(
                &account,
                balance,
                inventory.portfolio_window.received_at,
                production,
            )?;

            if production && let Some(state) = event.as_mut() {
                history.attach_cash_postings(state)?;
                history.attach_bond_values(
                    state,
                    &self.instruments,
                    &inventory,
                    mode.max_age_ns,
                    &facts,
                )?;
                owner.retain_spot_income(&history)?;
            }
            return Ok(event);
        }

        let native = {
            let cache = mode.cache.try_borrow()?;
            crate::recovery::native_recovery_inventory(
                owner.journal(),
                &cache,
                self.account,
                mode.trader,
                self.id,
            )?
        };
        let (cash, _) = owner
            .refresh_cash(
                &self.instruments,
                financial_source,
                &native.positions,
                mode.max_age_ns,
            )
            .await?;

        if native.cash == cash && !production {
            return Ok(None);
        }

        let mut facts = Vec::new();

        for request in requests {
            let retained = owner
                .journal()
                .order(request)
                .context("missing retained order")?;
            let verified = self
                .instruments
                .iter()
                .find(|instrument| instrument.manifest.mapping.instrument == retained.instrument())
                .context("missing verified instrument for retained cash")?;
            facts.extend(owner.retained_execution_facts(request, verified)?);
        }
        let (history, inventory) = owner
            .reconcile_spot_snapshot(&self.instruments, self.max_pages, mode.max_age_ns)
            .await?;
        owner
            .journal()
            .rest_spot_baseline()
            .context("missing confirmed opening cash")?
            .verify_retained_extension(&history, &facts, &HashSet::new())?;
        anyhow::ensure!(
            history.positions == native.positions
                && Decimal::try_from_i128_with_scale(history.cash_nanos, 9)?
                    == cash.total.as_decimal(),
            "confirmed history diverges from recovered native holdings or brokerage cash"
        );
        anyhow::ensure!(
            self.private_health.borrow().is_current(financial_source),
            "private streams changed during cash reconciliation"
        );

        let cache = mode.cache.try_borrow()?;
        anyhow::ensure!(
            crate::recovery::native_recovery_inventory(
                owner.journal(),
                &cache,
                self.account,
                mode.trader,
                self.id
            )? == native,
            "native cash changed during startup reconciliation"
        );
        let account = cache
            .account(&self.account)
            .context("native cash account unavailable")?;

        if production {
            let mut event = crate::recovery::reported_cash_event(
                &account,
                cash,
                inventory.portfolio_window.received_at,
                true,
            )?
            .context("missing startup bond event")?;
            history.attach_cash_postings(&mut event)?;
            history.attach_bond_values(
                &mut event,
                &self.instruments,
                &inventory,
                mode.max_age_ns,
                &facts,
            )?;
            owner.retain_spot_income(&history)?;
            return Ok(Some(event));
        }
        crate::recovery::cash_refresh_event(&account, cash, history.as_of)
    }

    async fn verify_retained_financial_state(&self) -> anyhow::Result<bool> {
        self.ready()?;
        let Some(mode) = &self.sandbox else {
            return Ok(false);
        };
        anyhow::ensure!(
            self.tasks.is_empty() && self.private_health.borrow().is_healthy(),
            "private recovery generation or command lane unavailable"
        );
        let financial_source = self.private_health.borrow().financial_source()?;
        let owner = self.owner()?.lock().await;
        if !owner.journal().pending().is_empty() {
            // The final mass-status pass checks the restored wallet against
            // complete history and a second verified active-order cut.
            return Ok(false);
        }
        let before = {
            let cache = mode.cache.try_borrow()?;
            crate::recovery::native_recovery_inventory(
                owner.journal(),
                &cache,
                self.account,
                mode.trader,
                self.id,
            )?
        };
        let (broker, _) = owner
            .refresh_cash(
                &self.instruments,
                financial_source,
                &before.positions,
                mode.max_age_ns,
            )
            .await?;
        let after = {
            let cache = mode.cache.try_borrow()?;
            crate::recovery::native_recovery_inventory(
                owner.journal(),
                &cache,
                self.account,
                mode.trader,
                self.id,
            )?
        };
        anyhow::ensure!(
            self.private_health.borrow().is_current(financial_source),
            "private generation changed during financial recovery"
        );
        crate::recovery::verify_native_cash_cut(&before, &after, &broker)?;
        Ok(true)
    }
    async fn generate_mass_status(
        &self,
        _: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        self.ready()?;
        let Some(mode) = &self.sandbox else {
            anyhow::bail!("complete account and execution history authority unavailable");
        };
        let financial_source = self.private_health.borrow().financial_source()?;
        let retained = self
            .generate_retained_execution_recovery()
            .await?
            .context("broker recovery reports unavailable")?;
        let mut owner = self.owner()?.lock().await;
        let active = !owner.journal().pending().is_empty();
        let (history, cash) = if active {
            let snapshot = self
                .verified_active_cash(&mut owner, mode, financial_source, &retained.facts)
                .await?;
            (snapshot.history, snapshot.balance)
        } else {
            let history = owner
                .reconcile_spot_history(&self.instruments, self.max_pages, mode.max_age_ns)
                .await?;
            let baseline = owner
                .journal()
                .rest_spot_baseline()
                .context("verified opening history missing")?;
            baseline.verify_retained_extension(
                &history,
                &retained.facts,
                &owner.journal().active_execution_venues()?,
            )?;
            let local_positions = crate::recovery::sandbox_position_quantities(
                owner.journal(),
                &*mode.cache.try_borrow()?,
                self.account,
                mode.trader,
            )?;
            let (cash, _) = owner
                .refresh_cash(
                    &self.instruments,
                    financial_source,
                    &local_positions,
                    mode.max_age_ns,
                )
                .await?;
            owner.journal().verify_private_inventory()?;
            (history, cash)
        };
        let baseline_at = owner
            .journal()
            .rest_spot_baseline()
            .context("verified opening history missing")?
            .as_of;
        {
            let cache = mode.cache.try_borrow()?;
            let account = cache
                .account(&self.account)
                .context("native opening account missing")?;
            anyhow::ensure!(
                account.balance(Some(cash.currency)) == Some(&cash),
                "native opening cash differs from brokerage cash"
            );

            anyhow::ensure!(
                self.missing_spot_instruments(mode, owner.journal())?
                    .is_empty(),
                "order instruments were not registered before reconciliation"
            );
        }
        anyhow::ensure!(
            cash.total.as_decimal() == Decimal::try_from_i128_with_scale(history.cash_nanos, 9)?,
            "broker balance changed after history reconciliation"
        );
        anyhow::ensure!(
            self.private_health.borrow().is_current(financial_source),
            "private streams changed during mass status"
        );

        if let Some(scope) = &self.production_order_scope {
            owner.extend_production_scope(scope)?;
        }

        let mut status =
            ExecutionMassStatus::new(self.id, self.account, self.venue(), history.as_of, None);
        // Earlier executions are already represented by the journal-backed opening positions
        status.set_report_window(Some(baseline_at), true);
        let mut positions = Vec::new();

        for verified in &self.instruments {
            let mapping = &verified.manifest.mapping;
            let units = history
                .positions
                .get(&mapping.instrument)
                .copied()
                .unwrap_or_default();
            positions.push(crate::reports::position_report(
                self.account,
                mapping.instrument,
                mapping.size_precision,
                units,
                history.as_of,
            )?);
        }
        status.add_position_reports(positions);
        status.set_execution_facts(retained.facts);
        status.add_order_reports(
            retained
                .orders
                .context("broker order recovery unavailable")?,
        );
        *self
            .recovery_cash_cut
            .lock()
            .map_err(|_| anyhow::anyhow!("cash cut lock poisoned"))? = Some(
            crate::automatic_recovery::CashCut::capture(owner.journal(), cash),
        );
        self.startup_verified.store(true, Ordering::Release);
        Ok(Some(status))
    }
}

/// Opt-in registry entry. It must not be used as a trading client.
#[derive(Clone, Copy, Debug, Default)]
pub struct TBankReconciliationFactory;
impl ExecutionClientFactory for TBankReconciliationFactory {
    fn create(
        &self,
        _: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        _: CacheView,
        _: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let config = config
            .as_any()
            .downcast_ref::<TBankReconciliationConfig>()
            .context("expected TBankReconciliationConfig")?;
        Ok(Box::new(TBankReconciliationClient::new(
            ClientId::from(name),
            config,
        )?))
    }
    fn name(&self) -> &'static str {
        "TBANK_SANDBOX_RECONCILE"
    }
    fn config_type(&self) -> &'static str {
        "TBankReconciliationConfig"
    }
    fn requires_order_retention_on_command_timeout(&self) -> bool {
        true
    }
}

/// Explicit experimental sandbox command routing. The native account must
/// already be initialized and the supplied terms must be independently sourced.
#[derive(Clone, Debug)]
pub struct TBankSandboxExecutionConfig {
    pub reconciliation: TBankReconciliationConfig,
    pub terms: Vec<DatedTerms>,
    pub max_age_ns: u64,
}

impl TBankSandboxExecutionConfig {
    /// Derive fixed-grid market data from the verified broker instrument mappings.
    ///
    /// # Errors
    /// Returns an error if the requested bars are unsupported, repeated or outside the inventory.
    pub fn market_data_config(
        &self,
        bars: &[BarType],
    ) -> anyhow::Result<crate::data::TBankDataConfig> {
        self.reconciliation
            .market_data_config(crate::tbank::Environment::Sandbox, bars)
    }

    /// Derive market data with all published terms for the requested instruments.
    ///
    /// # Errors
    /// Returns an error if bars are invalid or terms conflict with the broker observation.
    pub fn dated_market_data_config(
        &self,
        bars: &[BarType],
    ) -> anyhow::Result<crate::data::TBankDatedDataConfig> {
        self.reconciliation.dated_market_data_config(
            crate::tbank::Environment::Sandbox,
            bars,
            &self.terms,
        )
    }

    /// Shares and funds in order scope. Admission still requires all risk checks.
    #[must_use]
    pub fn equity_order_scope(&self) -> Vec<InstrumentId> {
        self.reconciliation.sandbox_equity_order_scope()
    }
}

impl ClientConfig for TBankSandboxExecutionConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DerivativeMode {
    Standard,
    Ioc,
    Day,
    DayAndIoc,
    CancelOnly,
}

impl DerivativeMode {
    pub(crate) fn allows_day(self) -> bool {
        matches!(self, Self::Day | Self::DayAndIoc)
    }
}

/// Optional order controls for the sandbox execution factory.
#[derive(Clone, Debug)]
pub struct TBankSandboxOrderConfig {
    base: TBankSandboxExecutionConfig,
    derivative_mode: DerivativeMode,
    derivative_risk: Option<crate::production_risk::ProductionDerivativeRisk>,
    pub(crate) max_short_lots: Option<i64>,
    require_exchange_session: bool,
    max_reprice_book_age_ns: Option<u64>,
}

/// Sandbox order controls with an explicit futures short limit.
pub type TBankSandboxFuturesConfig = TBankSandboxOrderConfig;

impl TBankSandboxOrderConfig {
    /// Derive market data with all published terms for the requested instruments.
    ///
    /// # Errors
    /// Returns an error if bars are invalid or terms conflict with the broker observation.
    pub fn dated_market_data_config(
        &self,
        bars: &[BarType],
    ) -> anyhow::Result<crate::data::TBankDatedDataConfig> {
        self.base.dated_market_data_config(bars)
    }

    /// Enable standalone IOC limits across sandbox contracts under the bound risk profile.
    ///
    /// # Errors
    /// Returns an error if multiple contracts or the derivative profile are missing.
    pub fn with_derivative_ioc(mut self) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.derivative_risk.is_some() && self.base.reconciliation.instruments.len() > 1,
            "sandbox IOC requires multiple contracts and a derivative profile"
        );
        anyhow::ensure!(
            matches!(
                self.derivative_mode,
                DerivativeMode::Standard | DerivativeMode::Ioc
            ),
            "incompatible sandbox cancellation policy or DAY mode"
        );
        self.derivative_mode = DerivativeMode::Ioc;
        Ok(self)
    }

    /// Enable DAY purchases, amendments and cancellation across sandbox contracts.
    /// A native order list must contain independent buys of one contract.
    ///
    /// # Errors
    /// Returns an error if the multi-contract profile is missing or another mode is active.
    pub fn with_derivative_day(mut self) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.derivative_risk.is_some()
                && self.base.reconciliation.instruments.len() > 1
                && matches!(
                    self.derivative_mode,
                    DerivativeMode::Standard | DerivativeMode::Day
                ),
            "sandbox DAY requires multiple contracts, a derivative profile and no other mode"
        );
        self.derivative_mode = DerivativeMode::Day;
        Ok(self)
    }

    /// Enable DAY buys, single-contract lists, amendments, cancellations and standalone IOC limits.
    /// IOC execution requires no working orders. A queue can switch from IOC to DAY
    /// only after the preceding IOC is terminal.
    ///
    /// # Errors
    /// Returns an error if the multi-contract profile is missing or another mode is active.
    pub fn with_derivative_day_and_ioc(mut self) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.derivative_risk.is_some()
                && self.base.reconciliation.instruments.len() > 1
                && matches!(
                    self.derivative_mode,
                    DerivativeMode::Standard | DerivativeMode::DayAndIoc
                ),
            "sandbox DAY and IOC require multiple contracts, a derivative profile and no other mode"
        );
        self.derivative_mode = DerivativeMode::DayAndIoc;
        Ok(self)
    }

    /// Allow only cancellation of the profiled strategy's retained DAY orders.
    ///
    /// # Errors
    /// Returns an error if IOC is enabled or the multi-contract profile is missing.
    pub fn with_derivative_cancellation(mut self) -> anyhow::Result<Self> {
        self.derivative_risk
            .as_ref()
            .context("missing sandbox derivative profile")?;
        anyhow::ensure!(
            self.base.reconciliation.instruments.len() > 1
                && matches!(
                    self.derivative_mode,
                    DerivativeMode::Standard | DerivativeMode::CancelOnly
                ),
            "sandbox cancellation requires multiple contracts without IOC or DAY mode"
        );
        self.derivative_mode = DerivativeMode::CancelOnly;
        Ok(self)
    }

    /// Estimate a single limit using the bound strategy profile and sandbox reserves.
    /// Requires a stopped node, a reconciled journal and no outstanding orders.
    /// May record verified settlements but never sends an order.
    ///
    /// # Errors
    /// Returns an error if the profile is missing, observations conflict or the limit is denied.
    pub async fn preview_derivative_order(
        &self,
        strategy: StrategyId,
        request: &crate::production_cash::ProductionOrderPreviewRequest,
    ) -> anyhow::Result<crate::provider::DerivativeOrderPreview> {
        self.preview_derivative_orders(strategy, std::slice::from_ref(request))
            .await?
            .pop()
            .context("missing derivative estimate")
    }

    /// Estimate distinct sandbox limits in order against one reconciled wallet.
    /// Requires a stopped node. No orders are sent and no funds are reserved.
    ///
    /// # Errors
    /// Returns an error if the batch, profile, account evidence or aggregate budget is invalid.
    pub async fn preview_derivative_orders(
        &self,
        strategy: StrategyId,
        requests: &[crate::production_cash::ProductionOrderPreviewRequest],
    ) -> anyhow::Result<Vec<crate::provider::DerivativeOrderPreview>> {
        let risk = self
            .derivative_risk
            .as_ref()
            .context("missing sandbox derivative profile")?;
        self.base
            .preview_profiled_derivatives(
                strategy,
                false,
                &crate::provider::DerivativeBatch::limits(requests),
                risk,
            )
            .await
    }

    /// Estimate independent native IOC limits using the bound sandbox profile.
    /// Reduce-only estimates check the broker holding. Submission also requires the native target.
    /// Requires a stopped node. No order is sent and no capital is reserved.
    ///
    /// # Errors
    /// Returns an error if native limits are invalid, the profile is absent or broker evidence conflicts.
    pub async fn preview_derivative_ioc(
        &self,
        orders: &[OrderInitialized],
    ) -> anyhow::Result<Vec<crate::provider::DerivativeOrderPreview>> {
        self.preview_native_derivatives(crate::orders::OrderInstruction::LimitIoc, orders)
            .await
    }

    /// Estimate independent DAY limits or one native DAY purchase list using the bound profile.
    /// Requires a stopped node. No order is sent and no capital is reserved.
    ///
    /// # Errors
    /// Returns an error if native limits are invalid, the profile is absent or broker evidence conflicts.
    pub async fn preview_derivative_day(
        &self,
        orders: &[OrderInitialized],
    ) -> anyhow::Result<Vec<crate::provider::DerivativeOrderPreview>> {
        self.preview_native_derivatives(crate::orders::OrderInstruction::LimitDay, orders)
            .await
    }

    pub(crate) async fn preview_native_derivatives(
        &self,
        instruction: crate::orders::OrderInstruction,
        orders: &[OrderInitialized],
    ) -> anyhow::Result<Vec<crate::provider::DerivativeOrderPreview>> {
        let risk = self
            .derivative_risk
            .as_ref()
            .context("missing sandbox derivative profile")?;
        let (strategy, batch) = crate::provider::DerivativeBatch::native_limits(
            instruction,
            orders,
            &self.base.reconciliation.instruments,
        )?;
        let day_purchases = self.derivative_mode.allows_day()
            && instruction == crate::orders::OrderInstruction::LimitDay;
        anyhow::ensure!(
            !day_purchases
                || orders
                    .iter()
                    .all(|order| order.order_side == OrderSide::Buy),
            "sandbox DAY admission only supports opening purchases"
        );
        self.base
            .preview_profiled_derivatives(strategy, day_purchases, &batch, risk)
            .await
    }

    /// Require exchange trading and broker permission for every submission and replacement.
    #[must_use]
    pub fn with_exchange_session(mut self) -> Self {
        self.require_exchange_session = true;
        self
    }
}

impl TBankSandboxExecutionConfig {
    /// Apply production exchange phase and order permission checks in the sandbox.
    #[must_use]
    pub fn with_exchange_session(self) -> TBankSandboxOrderConfig {
        TBankSandboxOrderConfig {
            base: self,
            derivative_mode: DerivativeMode::Standard,
            derivative_risk: None,
            max_short_lots: None,
            require_exchange_session: true,
            max_reprice_book_age_ns: None,
        }
    }

    /// Allow unfilled share or fund limits, including a single bracket entry,
    /// to move toward the market within the same side of a fresh book.
    /// Also require exchange trading.
    ///
    /// # Errors
    /// Returns an error if the scope includes other instruments or the window is invalid.
    pub fn with_passive_repricing(
        self,
        max_book_age_ns: u64,
    ) -> anyhow::Result<TBankSandboxOrderConfig> {
        validate_reprice_window(&self.reconciliation, self.max_age_ns, max_book_age_ns)?;
        let mut policy = self.with_exchange_session();
        policy.max_reprice_book_age_ns = Some(max_book_age_ns);
        Ok(policy)
    }

    /// Apply daily limits to derivative previews and single-contract sandbox trading.
    /// Requires exchange trading. Expired profiles still permit recovery and cancellation.
    ///
    /// # Errors
    /// Returns an error if the profile or instrument scope is inconsistent.
    pub fn with_derivative_risk(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<TBankSandboxOrderConfig> {
        let config = &self.reconciliation;
        let item = crate::class_recovery::ClassScope::validate_sandbox_scope(&config.instruments)?;
        anyhow::ensure!(
            config.instruments.iter().all(|v| matches!(
                v.manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            )),
            "expected sandbox derivative inventory"
        );
        risk.validate_scope(
            &config.broker_account,
            risk.profile.strategy_id,
            &config.instruments,
        )?;
        let limit = risk.short_lots(item);
        let mut policy = self.with_exchange_session();
        policy.max_short_lots = limit.filter(|_| policy.base.reconciliation.instruments.len() == 1);
        policy.derivative_risk = Some(risk);
        Ok(policy)
    }

    /// Cap the combined held and outstanding short exposure in broker lots.
    ///
    /// # Errors
    /// Returns an error if the limit is nonpositive or the scope is not a single future.
    pub fn with_futures_short_limit(
        self,
        max_short_lots: i64,
    ) -> anyhow::Result<TBankSandboxFuturesConfig> {
        validate_short_limit(&self.reconciliation, max_short_lots)?;
        Ok(TBankSandboxOrderConfig {
            base: self,
            derivative_mode: DerivativeMode::Standard,
            derivative_risk: None,
            max_short_lots: Some(max_short_lots),
            require_exchange_session: false,
            max_reprice_book_age_ns: None,
        })
    }
}

pub(crate) fn validate_reprice_window(
    config: &TBankReconciliationConfig,
    max_age_ns: u64,
    window: u64,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..=max_age_ns).contains(&window) && !config.sandbox_equity_order_scope().is_empty(),
        "passive repricing requires shares or funds and a positive book age within max_age_ns"
    );
    Ok(())
}

pub(crate) fn validate_short_limit(
    config: &TBankReconciliationConfig,
    limit: i64,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        limit > 0
            && matches!(config.instruments.as_slice(), [item] if item.manifest.family == InstrumentFamily::Future),
        "max_short_lots requires a positive limit and one sandbox future"
    );
    Ok(())
}

impl ClientConfig for TBankSandboxOrderConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Read-only sandbox settlement for a derivative retained in the native cache.
/// Pass this configuration to the normal sandbox execution factory.
#[derive(Clone, Debug)]
pub struct TBankSandboxDerivativeRecoveryConfig(pub(crate) TBankSandboxExecutionConfig);

impl TBankSandboxDerivativeRecoveryConfig {
    /// Bind one archived `OptionBy` or `FutureBy` instrument object to its original dated terms.
    /// Supply an empty instrument list in the account configuration.
    ///
    /// # Errors
    /// Returns an error if terms are ambiguous, evidence is missing or contract data conflicts.
    pub fn new(
        mut account: TBankReconciliationConfig,
        manifest: &InstrumentManifest,
        terms: Vec<DatedTerms>,
        source: &[u8],
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            account.instruments.is_empty(),
            "unexpected recovery instruments"
        );
        let verified = manifest.retained_derivative(&terms, source)?;
        account.instruments.push(verified);
        Ok(Self(TBankSandboxExecutionConfig {
            reconciliation: account,
            terms,
            max_age_ns,
        }))
    }
}

impl ClientConfig for TBankSandboxDerivativeRecoveryConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Debug)]
struct SandboxMode {
    control: SocketControl,
    trader: TraderId,
    cache: CacheView,
    clock: Rc<RefCell<dyn Clock>>,
    book: Arc<TermsBook>,
    max_age_ns: u64,
}

#[derive(Debug)]
struct ListAgeConfig {
    base: Box<dyn ClientConfig>,
    age_ns: u64,
}

impl ClientConfig for ListAgeConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

pub(crate) fn validate_list_age(age_ns: u64) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..=120_000_000_000).contains(&age_ns),
        "invalid T-Bank list command age"
    );
    Ok(())
}

/// Set a single dispatch deadline for a native DAY order list, measured
/// from its creation. This leaves observation freshness and single-order
/// deadlines unchanged. Omit this override to use the observation age.
///
/// # Errors
/// Returns an error if the duration is zero or exceeds 120 seconds,
/// the configuration is read-only or the profile lacks list permission.
pub fn with_order_list_age(
    config: Box<dyn ClientConfig>,
    age_ns: u64,
) -> anyhow::Result<Box<dyn ClientConfig>> {
    validate_list_age(age_ns)?;
    let base = config.as_any();
    anyhow::ensure!(
        base.is::<TBankSandboxExecutionConfig>()
            || base
                .downcast_ref::<TBankSandboxOrderConfig>()
                .is_some_and(|policy| policy.derivative_mode == DerivativeMode::Standard
                    || policy.derivative_mode.allows_day())
            || base
                .downcast_ref::<ProfiledProductionConfig>()
                .is_some_and(|p| p.risk.allow_order_lists),
        "list deadline requires an execution config with order lists enabled"
    );
    Ok(Box::new(ListAgeConfig {
        base: config,
        age_ns,
    }))
}

/// Bound the submitted limit value of each cash buy or sale, including accrued
/// interest and excluding fees. This does not cap price improvement on a sale.
///
/// # Errors
/// Returns an error if the cap is invalid, the route lacks a profile or the cap is looser.
pub fn with_cash_order_value_limit(
    config: &dyn ClientConfig,
    max_order_value_rub_nanos: i128,
) -> anyhow::Result<Box<dyn ClientConfig>> {
    let (base, age) = list_age_config(config);
    let mut policy = base
        .as_any()
        .downcast_ref::<ProfiledProductionConfig>()
        .context("order value limit requires a production cash profile")?
        .clone();
    anyhow::ensure!(
        max_order_value_rub_nanos > 0
            && policy
                .risk
                .max_order_value_rub_nanos
                .is_none_or(|cap| max_order_value_rub_nanos <= cap),
        "invalid or increased cash order value limit"
    );
    policy.risk.max_order_value_rub_nanos = Some(max_order_value_rub_nanos);
    match age {
        Some(ns) => with_order_list_age(Box::new(policy), ns),
        None => Ok(Box::new(policy)),
    }
}

/// Enable lists of distinct shares and funds on a production cash list profile.
/// The returned configuration preserves all limits and the original list deadline.
///
/// # Errors
/// Returns an error if list permission is missing or fewer than two equities have limits.
pub fn with_mixed_cash_lists(config: &dyn ClientConfig) -> anyhow::Result<Box<dyn ClientConfig>> {
    configure_mixed_cash_lists(config, false)
}

/// Enable mixed cash lists and cap all working orders at one per instrument.
/// The returned configuration preserves the account limit and list deadline.
///
/// # Errors
/// Returns an error if list permission is missing or fewer than two equities have limits.
pub fn with_distinct_cash_lists(
    config: &dyn ClientConfig,
) -> anyhow::Result<Box<dyn ClientConfig>> {
    configure_mixed_cash_lists(config, true)
}

fn configure_mixed_cash_lists(
    config: &dyn ClientConfig,
    distinct_only: bool,
) -> anyhow::Result<Box<dyn ClientConfig>> {
    let (base, age) = list_age_config(config);
    let mut policy = base
        .as_any()
        .downcast_ref::<ProfiledProductionConfig>()
        .context("mixed lists require a production cash profile")?
        .clone();
    anyhow::ensure!(
        policy.risk.allow_order_lists && policy.risk.exposure.is_some(),
        "mixed lists require explicit production cash list permission"
    );
    let mut count = 0;

    for id in policy.execution.equity_order_scope() {
        if policy.risk.profile.limits.contains_key(&id)
            && TBankProductionExecutionFactory::cash_order_limits(base, id)?.is_some()
        {
            count += 1;
            if count == 2 {
                break;
            }
        }
    }
    anyhow::ensure!(
        count == 2,
        "mixed lists require two profiled shares or funds"
    );
    policy.risk.allow_mixed_cash_lists = true;
    if distinct_only {
        policy.risk.max_working_orders_per_instrument = 1;
    }
    policy.risk.validate_list_policy()?;
    match age {
        Some(ns) => with_order_list_age(Box::new(policy), ns),
        None => Ok(Box::new(policy)),
    }
}

fn list_age_config(config: &dyn ClientConfig) -> (&dyn ClientConfig, Option<u64>) {
    if let Some(policy) = config.as_any().downcast_ref::<ListAgeConfig>() {
        (policy.base.as_ref(), Some(policy.age_ns))
    } else {
        (config, None)
    }
}

/// Separate opt-in factory; the existing reconciliation factory remains read-only.
#[derive(Clone, Copy, Debug, Default)]
pub struct TBankSandboxExecutionFactory;
impl ExecutionClientFactory for TBankSandboxExecutionFactory {
    fn create(
        &self,
        trader: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let (config, list_age_ns) = list_age_config(config);
        let recovery = config
            .as_any()
            .downcast_ref::<TBankSandboxDerivativeRecoveryConfig>();
        let policy = config.as_any().downcast_ref::<TBankSandboxOrderConfig>();
        let require_exchange_session = policy.is_some_and(|p| p.require_exchange_session);
        let config = recovery
            .map(|c| &c.0)
            .or_else(|| policy.map(|c| &c.base))
            .or_else(|| {
                config
                    .as_any()
                    .downcast_ref::<TBankSandboxExecutionConfig>()
            })
            .context("expected sandbox execution or derivative recovery config")?;

        if config.reconciliation.instruments.iter().any(|instrument| {
            !matches!(
                instrument.manifest.family,
                InstrumentFamily::Share | InstrumentFamily::Fund
            )
        }) {
            let client = crate::class_execution::ClassExecutionClient::new(
                ClientId::from(name),
                trader,
                cache,
                clock,
                if recovery.is_some() {
                    crate::class_execution::ClassMode::DerivativeRecovery(config)
                } else {
                    crate::class_execution::ClassMode::Sandbox(config)
                },
            )?;
            return Ok(Box::new(client.with_order_policy(
                policy.and_then(|p| p.max_short_lots),
                policy.and_then(|p| p.derivative_risk.clone()),
                policy.map_or(DerivativeMode::Standard, |p| p.derivative_mode),
                require_exchange_session,
                list_age_ns,
            )?));
        }
        let mut client =
            TBankReconciliationClient::new(ClientId::from(name), &config.reconciliation)?
                .with_sandbox(config, trader, cache, clock)?;
        client.list_age_ns = list_age_ns;
        {
            let mut owner = client.owner()?.try_lock()?;
            owner.require_exchange_session = require_exchange_session;
            owner.max_reprice_book_age_ns = policy.and_then(|p| p.max_reprice_book_age_ns);
        }
        Ok(Box::new(client))
    }
    fn name(&self) -> &'static str {
        "TBANK_SANDBOX_EXECUTION"
    }
    fn config_type(&self) -> &'static str {
        "TBankSandboxExecutionConfig"
    }
    fn requires_order_retention_on_command_timeout(&self) -> bool {
        true
    }
}

pub(crate) fn reconciliation_ids<'a>(
    inventory: impl IntoIterator<Item = &'a InstrumentManifest>,
) -> anyhow::Result<HashSet<InstrumentId>> {
    let mut ids = HashSet::new();
    let mut uids = HashSet::new();
    let mut positions = HashSet::new();

    for manifest in inventory {
        anyhow::ensure!(
            ids.insert(manifest.mapping.instrument) && uids.insert(&manifest.mapping.uid),
            "duplicate reconciliation instrument"
        );
        anyhow::ensure!(
            positions.insert(&manifest.position_uid),
            "ambiguous position UID in account inventory, select one listing per broker position"
        );
    }
    Ok(ids)
}

fn derivative_inventory(inventory: &[InstrumentManifest]) -> bool {
    inventory.first().is_some_and(|first| {
        inventory.iter().any(|item| {
            matches!(
                item.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            )
        }) && inventory.iter().all(|item| {
            item.family != InstrumentFamily::Currency
                && item.mapping.instrument.venue == first.mapping.instrument.venue
        })
    })
}

/// Validate explicit production order scope before fetching any broker data.
///
/// # Errors
/// Returns an error if it encounters conflicting identities, unsupported families or invalid limits.
pub fn validate_production_scope(
    inventory: &[InstrumentManifest],
    account: &str,
    scope: &[InstrumentId],
    risk: Option<&ProductionCashRisk>,
) -> anyhow::Result<()> {
    crate::common::segment(account)?;
    let ids = reconciliation_ids(inventory)?;
    let allowed = scope.iter().copied().collect::<HashSet<_>>();
    let derivative = risk.is_none()
        && allowed == ids
        && derivative_inventory(inventory)
        && inventory.iter().any(|item| {
            Some(&item.mapping.instrument) == scope.first()
                && matches!(
                    item.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                )
        });
    let delivery = risk.is_none()
        && allowed == ids
        && inventory
            .iter()
            .all(|m| m.family == InstrumentFamily::Currency);
    anyhow::ensure!(
        !allowed.is_empty()
            && allowed.len() == scope.len()
            && allowed.is_subset(&ids)
            && (derivative
                || delivery
                || inventory.iter().all(|m| matches!(
                    m.family,
                    InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
                ))),
        "invalid production cash inventory or order scope"
    );

    if let Some(risk) = risk {
        validate_cash_profile(account, &allowed, risk)?;
    }
    Ok(())
}

fn validate_cash_profile(
    account: &str,
    allowed: &HashSet<InstrumentId>,
    risk: &ProductionCashRisk,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        risk.valid_scope(account)
            && risk.limits.iter().all(|(id, limit)| allowed.contains(id)
                && limit.max_order_units > 0
                && limit.max_position_units > 0),
        "invalid production cash risk scope"
    );
    Ok(())
}

pub(crate) fn validate_delivery_limit_scope(
    inventory: &[InstrumentManifest],
    account: &str,
    scope: &[InstrumentId],
    profile: &ProductionCashRisk,
    exposure: crate::production_risk::CashExposureLimits,
) -> anyhow::Result<()> {
    validate_production_scope(inventory, account, scope, None)?;
    anyhow::ensure!(
        inventory
            .iter()
            .all(|m| m.family == InstrumentFamily::Currency)
            && !profile.strategy_id.is_external(),
        "delivery limits require a strategy and only currency or metal listings"
    );
    exposure.validate()?;
    validate_cash_profile(account, &scope.iter().copied().collect(), profile)
}

pub(crate) fn validate_production_equity_scope<'a>(
    inventory: impl IntoIterator<Item = &'a InstrumentManifest>,
    scope: &[InstrumentId],
    profile: &ProductionCashRisk,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        inventory.into_iter().any(|item| matches!(
            item.family,
            InstrumentFamily::Share | InstrumentFamily::Fund
        ) && scope.contains(&item.mapping.instrument)
            && profile.limits.contains_key(&item.mapping.instrument)),
        "order policy requires a profiled share or fund"
    );
    Ok(())
}

/// Production cash execution or observation of futures and options.
/// The reconciliation inventory must include every holding on the broker account.
#[derive(Clone, Debug)]
pub struct TBankProductionExecutionConfig {
    pub reconciliation: TBankReconciliationConfig,
    pub terms: Vec<DatedTerms>,
    /// Instrument recorded in the journal header.
    pub instrument: InstrumentId,
    /// Explicit additional production instruments. The journal extends after account reconciliation.
    pub additional_instruments: Vec<InstrumentId>,
    pub max_age_ns: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DeliveryPolicy {
    pub fok: bool,
    pub ioc: bool,
}

impl DeliveryPolicy {
    pub(crate) fn permits(self, instruction: crate::orders::OrderInstruction) -> bool {
        use crate::orders::OrderInstruction;
        match instruction {
            OrderInstruction::LimitFok => self.fok,
            OrderInstruction::LimitIoc => self.ioc,
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ContractTriggers {
    None,
    Purchase,
    Exit,
    Both,
}

impl ContractTriggers {
    pub(crate) fn requires(self, side: OrderSide) -> bool {
        match self {
            Self::None => false,
            Self::Purchase => side == OrderSide::Buy,
            Self::Exit => side == OrderSide::Sell,
            Self::Both => true,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ContractPolicy {
    CancelOnly,
    OpeningPurchase,
    TriggerPurchase,
    TriggerExit,
    TriggerLongOnly,
    LongOnly,
    Cycles(u32),
    DayGroup(u32),
    DayGroupLongOnly(u32),
}

#[derive(Debug)]
struct ContractOrderConfig {
    policy: ContractPolicy,
    execution: TBankProductionExecutionConfig,
    risk: crate::production_risk::ProductionDerivativeRisk,
}

impl ClientConfig for ContractOrderConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Debug)]
struct ProfiledProductionConfig {
    delivery: DeliveryPolicy,
    max_reprice_book_age_ns: Option<u64>,
    execution: TBankProductionExecutionConfig,
    risk: crate::production_risk::ProductionAdmissionRisk,
}

impl ClientConfig for ProfiledProductionConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl TBankProductionExecutionConfig {
    /// Derive fixed-grid market data from the verified broker instrument mappings.
    ///
    /// # Errors
    /// Returns an error if the requested bars are unsupported, repeated or outside the inventory.
    pub fn market_data_config(
        &self,
        bars: &[BarType],
    ) -> anyhow::Result<crate::data::TBankDataConfig> {
        self.reconciliation
            .market_data_config(crate::tbank::Environment::Production, bars)
    }

    /// Derive market data with all published terms for the requested instruments.
    ///
    /// # Errors
    /// Returns an error if bars are invalid or terms conflict with the broker observation.
    pub fn dated_market_data_config(
        &self,
        bars: &[BarType],
    ) -> anyhow::Result<crate::data::TBankDatedDataConfig> {
        self.reconciliation.dated_market_data_config(
            crate::tbank::Environment::Production,
            bars,
            &self.terms,
        )
    }

    fn observes_derivatives(&self) -> bool {
        self.reconciliation.instruments.iter().any(|item| {
            matches!(
                item.manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            )
        })
    }

    /// Shares and funds in order scope. Admission still requires all risk checks.
    #[must_use]
    pub fn equity_order_scope(&self) -> Vec<InstrumentId> {
        if self.observes_derivatives() {
            return Vec::new();
        }
        self.reconciliation
            .equity_instruments()
            .filter(|id| *id == self.instrument || self.additional_instruments.contains(id))
            .collect()
    }

    fn spot_opening_owner(&self) -> anyhow::Result<SandboxOrderClient> {
        let config = &self.reconciliation;
        let inventory: Vec<_> = config
            .instruments
            .iter()
            .map(|item| item.manifest.clone())
            .collect();
        let scope: Vec<_> = std::iter::once(self.instrument)
            .chain(self.additional_instruments.iter().copied())
            .collect();
        validate_production_scope(&inventory, &config.broker_account, &scope, None)?;
        anyhow::ensure!(
            (1..=100).contains(&config.max_operation_pages)
                && (1..=120_000_000_000).contains(&self.max_age_ns),
            "invalid opening reconciliation budget"
        );
        let owner = SandboxOrderClient::reopen_production(
            &config.journal_path,
            &config.broker_account,
            config.token.clone(),
            config.timeout_secs,
            self.instrument,
            None,
        )?;
        let journal = owner.journal();
        journal.verify_private_recovery_inventory()?;
        anyhow::ensure!(
            journal
                .production_scope()
                .iter()
                .all(|id| inventory.iter().any(|m| m.mapping.instrument == *id))
                && journal.requests().is_empty()
                && journal.undispatched_queue()?.is_empty()
                && !journal.has_pending_list_members()?
                && journal
                    .rest_spot_baseline()
                    .is_none_or(|history| history.contract_postings.is_none()),
            "opening reconciliation requires a matching journal without local orders"
        );
        Ok(owner)
    }

    /// Establish or verify the production opening before any local submission.
    /// Use a quiet account and the stopped node's journal. Securities, delivery
    /// wallets and derivative observers follow their respective live recovery paths.
    ///
    /// # Errors
    /// Returns an error if scope, broker history, order identity or balances disagree.
    pub async fn reconcile_opening_fills(&self) -> anyhow::Result<Vec<FillReport>> {
        if self.observes_derivatives() {
            return self.reconcile_contract_opening().await;
        }
        let config = &self.reconciliation;
        let book = Arc::new(TermsBook::new(self.terms.clone())?);
        let mut owner = self.spot_opening_owner()?;
        let (client, _) = owner.private_transport();
        tokio::time::timeout(
            Duration::from_nanos(self.max_age_ns),
            Box::pin(async {
                let (history, instruments) = if config
                    .instruments
                    .iter()
                    .all(|item| item.manifest.family == InstrumentFamily::Currency)
                {
                    let cut = owner
                        .verified_delivery_history(
                            &config.instruments,
                            book,
                            self.max_age_ns,
                            config.max_operation_pages,
                        )
                        .await?;
                    (cut.history, cut.instruments)
                } else {
                    let mut instruments = Vec::with_capacity(config.instruments.len());
                    for original in &config.instruments {
                        let current = original.refreshed(&client, &book).await?;
                        if current.manifest.family == InstrumentFamily::Bond {
                            current.production_bond_history_nominal()?;
                        }
                        instruments.push(current);
                    }
                    owner.verify_no_stops().await?;
                    anyhow::ensure!(
                        owner.active_requests().await?.is_empty(),
                        "active orders prevent opening reconciliation"
                    );
                    let history = owner
                        .reconcile_spot_history(
                            &instruments,
                            config.max_operation_pages,
                            self.max_age_ns,
                        )
                        .await?;
                    owner.verify_no_stops().await?;
                    anyhow::ensure!(
                        owner.active_requests().await?.is_empty(),
                        "active orders prevent opening reconciliation"
                    );
                    (history, instruments)
                };
                let mut facts =
                    history.opening_execution_facts(owner.account_id()?, &instruments)?;
                owner.journal().preserve_opening_time(&mut facts);
                let fills = facts
                    .into_iter()
                    .map(ExecutionFillFact::into_final_report)
                    .collect::<anyhow::Result<Vec<_>>>()?;
                owner.retain_observer_opening(history)?;
                Ok(fills)
            }),
        )
        .await
        .context("production opening reconciliation timed out")?
    }

    /// Refresh one executed order from this production journal's opening history.
    ///
    /// # Errors
    /// Returns an error if the identity, execution evidence or order terms cannot be verified.
    pub async fn opening_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<OrderStatusReport> {
        if self.observes_derivatives() {
            return self
                .observer_order_reports(crate::class_execution::ObserverOrderQuery::Single(cmd))
                .await?
                .pop()
                .context("missing opening order report");
        }
        let config = &self.reconciliation;
        let owner = SandboxOrderClient::reopen_production(
            &config.journal_path,
            &config.broker_account,
            config.token.clone(),
            config.timeout_secs,
            self.instrument,
            None,
        )?;
        config
            .query_opening_order(&owner, cmd, self.max_age_ns)
            .await
    }

    /// Refresh executed opening orders for the scoped production account.
    ///
    /// # Errors
    /// Returns an error if the journal, broker evidence or query cannot be verified.
    pub async fn opening_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        if self.observes_derivatives() {
            return self
                .observer_order_reports(crate::class_execution::ObserverOrderQuery::Batch(cmd))
                .await;
        }
        let config = &self.reconciliation;
        let owner = SandboxOrderClient::reopen_production(
            &config.journal_path,
            &config.broker_account,
            config.token.clone(),
            config.timeout_secs,
            self.instrument,
            None,
        )?;
        owner
            .opening_order_reports(
                cmd,
                &config.instruments,
                config.max_operation_pages,
                self.max_age_ns,
            )
            .await
    }

    /// Authorize standalone, fully funded FOK limits on a delivery-only account.
    /// Requires a quiet account and the original cache and journal after the first order.
    ///
    /// # Errors
    /// Returns an error if the inventory, account, profile or exposure limits are invalid.
    pub fn with_delivery_fok(
        self,
        profile: ProductionCashRisk,
        exposure: crate::production_risk::CashExposureLimits,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        self.with_delivery_limits(profile, exposure, true, false)
    }

    /// Authorize standalone currency and metal limits by time in force.
    /// IOC can execute partially. Only final executions with confirmed fees are published.
    ///
    /// # Errors
    /// Returns an error if no instruction is enabled or the inventory or risk limits are invalid.
    pub fn with_delivery_limits(
        self,
        profile: ProductionCashRisk,
        exposure: crate::production_risk::CashExposureLimits,
        allow_fok: bool,
        allow_ioc: bool,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        anyhow::ensure!(allow_fok || allow_ioc, "empty delivery limit policy");
        let scope = std::iter::once(self.instrument)
            .chain(self.additional_instruments.iter().copied())
            .collect::<Vec<_>>();
        let inventory = self
            .reconciliation
            .instruments
            .iter()
            .map(|item| item.manifest.clone())
            .collect::<Vec<_>>();
        validate_delivery_limit_scope(
            &inventory,
            &self.reconciliation.broker_account,
            &scope,
            &profile,
            exposure,
        )?;
        let mut config = self.profiled_orders(profile, Some(exposure), 1, 1, false);
        config.delivery = DeliveryPolicy {
            fok: allow_fok,
            ioc: allow_ioc,
        };
        config.risk.allow_immediate_limits = true;
        Ok(Box::new(config))
    }

    /// Authorize cancellation of locally admitted production DAY contracts.
    /// The original derivative limits and trading day must match at dispatch.
    /// This does not enable submission or replacement.
    ///
    /// # Errors
    /// Returns an error if the account, instrument scope or derivative profile is invalid.
    pub fn with_derivative_cancellation(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        self.with_contract_policy(ContractPolicy::CancelOnly, risk)
    }

    /// Permit a single opening purchase released by the native emulator.
    /// Only standalone DAY and IOC limits on the anchor contract are eligible.
    /// Direct orders are disabled. Reopening the journal never renews authority.
    ///
    /// # Errors
    /// Returns an error if inventory is invalid or contract limits are missing.
    pub fn with_derivative_trigger_purchase(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        self.with_contract_policy(ContractPolicy::TriggerPurchase, risk)
    }

    /// Permit one opening DAY or IOC limit purchase of the anchor future or option.
    /// Requires a reconciled flat account and the original journal. Once a submission
    /// is retained, the same configuration permits recovery and DAY cancellation only.
    ///
    /// # Errors
    /// Returns an error if inventory or limits are invalid or the anchor has no limits.
    pub fn with_derivative_purchase(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        self.with_contract_policy(ContractPolicy::OpeningPurchase, risk)
    }

    /// Permit one emulated DAY or IOC purchase followed by emulated reduce-only
    /// IOC limit sales of the settled position. Both sides require local triggers.
    ///
    /// # Errors
    /// Returns an error if inventory is invalid or contract limits are missing.
    pub fn with_derivative_trigger_long_only(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        self.with_contract_policy(ContractPolicy::TriggerLongOnly, risk)
    }

    /// Permit one direct DAY or IOC purchase and protective IOC limit sales
    /// released by `OrderEmulator` against the settled local long position.
    ///
    /// # Errors
    /// Returns an error if inventory is invalid or contract limits are missing.
    pub fn with_derivative_trigger_exit(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        self.with_contract_policy(ContractPolicy::TriggerExit, risk)
    }

    /// Permit one opening DAY or IOC purchase and targeted reduce-only IOC sales.
    /// Only settled long positions owned by this strategy in the original journal
    /// can be reduced. Rebooting does not renew the opening permission.
    ///
    /// # Errors
    /// Returns an error if inventory or limits are invalid or the anchor has no limits.
    pub fn with_derivative_long_only(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        self.with_contract_policy(ContractPolicy::LongOnly, risk)
    }

    /// Permit a bounded group of independent DAY purchases and their cancellation.
    /// The first purchase must use the anchor. Each additional order requires all
    /// prior purchases to remain accepted and unfilled under the original policy.
    ///
    /// # Errors
    /// Returns an error if the profile or scope is invalid or the order count is outside 2 to 128.
    pub fn with_derivative_day_orders(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
        max_orders: u32,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        self.with_contract_policy(ContractPolicy::DayGroup(max_orders), risk)
    }

    /// Permit a group of DAY purchases followed by reduce-only IOC limit sales.
    /// Each additional purchase requires all earlier purchases to be working and
    /// unfilled. Sales require all orders to have settled and target the original
    /// strategy's net position. A sale never restores purchase capacity.
    ///
    /// # Errors
    /// Returns an error if the limit is outside 2..=128 or the inventory or risk profile is invalid.
    pub fn with_derivative_day_long_only(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
        max_orders: u32,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        self.with_contract_policy(ContractPolicy::DayGroupLongOnly(max_orders), risk)
    }

    /// Permit up to `max_entries` opening purchases in the original journal.
    /// Each new DAY or IOC purchase requires a confirmed flat account after
    /// settlement. Unfilled terminal purchases also consume an entry. Sales
    /// must reduce this strategy's settled long position using IOC.
    ///
    /// # Errors
    /// Returns an error if the limit is below two or the inventory or risk profile is invalid.
    pub fn with_derivative_cycles(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
        max_entries: u32,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        self.with_contract_policy(ContractPolicy::Cycles(max_entries), risk)
    }

    pub(crate) fn with_contract_policy(
        self,
        policy: ContractPolicy,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        if let ContractPolicy::DayGroup(limit) | ContractPolicy::DayGroupLongOnly(limit) = policy {
            crate::production_risk::DayGroup::check_limit(limit)?;
        }

        if let ContractPolicy::Cycles(limit) = policy {
            anyhow::ensure!(limit >= 2, "expected at least two contract entries");
        }
        let scope = self.derivative_scope()?;
        risk.validate_scope(
            &self.reconciliation.broker_account,
            risk.profile.strategy_id,
            scope.instruments(),
        )?;
        anyhow::ensure!(
            risk.profile
                .limits
                .keys()
                .all(|id| *id == self.instrument || self.additional_instruments.contains(id)),
            "profile outside production contract scope"
        );

        if matches!(
            policy,
            ContractPolicy::OpeningPurchase
                | ContractPolicy::TriggerPurchase
                | ContractPolicy::TriggerLongOnly
                | ContractPolicy::TriggerExit
                | ContractPolicy::LongOnly
                | ContractPolicy::Cycles(_)
                | ContractPolicy::DayGroup(_)
                | ContractPolicy::DayGroupLongOnly(_)
        ) {
            anyhow::ensure!(
                risk.profile.limits.contains_key(&self.instrument)
                    && scope.instruments().iter().all(|item| matches!(
                        item.manifest.family,
                        InstrumentFamily::Future | InstrumentFamily::Option
                    )),
                "opening purchase requires contract inventory and anchor limits"
            );
        }
        Ok(Box::new(ContractOrderConfig {
            policy,
            execution: self,
            risk,
        }))
    }

    /// Binds immutable operator limits. Plain configurations permit recovery and cancellation only.
    #[must_use]
    pub fn with_risk(
        self,
        risk: crate::production_risk::ProductionCashRisk,
    ) -> Box<dyn ClientConfig> {
        self.with_risk_and_exposure(risk, None)
    }

    /// Binds the daily profile and optional account-wide ruble limits.
    #[must_use]
    pub fn with_risk_and_exposure(
        self,
        profile: ProductionCashRisk,
        exposure: Option<crate::production_risk::CashExposureLimits>,
    ) -> Box<dyn ClientConfig> {
        self.with_order_limits(profile, exposure, 1)
    }

    /// Opt in to independent DAY orders on distinct instruments. Multiple working
    /// orders require explicit portfolio exposure limits and a daily profile.
    #[must_use]
    pub fn with_order_limits(
        self,
        profile: ProductionCashRisk,
        exposure: Option<crate::production_risk::CashExposureLimits>,
        max_working_orders: usize,
    ) -> Box<dyn ClientConfig> {
        self.with_instrument_order_limits(profile, exposure, max_working_orders, 1)
    }

    /// Bound both total working orders and independent same-side DAY limits
    /// per equity or fund. Limits above one require portfolio exposure limits.
    #[must_use]
    pub fn with_instrument_order_limits(
        self,
        profile: ProductionCashRisk,
        exposure: Option<crate::production_risk::CashExposureLimits>,
        max_working_orders: usize,
        max_working_orders_per_instrument: usize,
    ) -> Box<dyn ClientConfig> {
        Box::new(self.profiled_orders(
            profile,
            exposure,
            max_working_orders,
            max_working_orders_per_instrument,
            false,
        ))
    }

    /// Opt in to sequential production DAY limit lists for shares and funds.
    /// Both working order limits must allow at least two orders. Each dispatch
    /// checks the entire remaining list against the account and exposure limits.
    #[must_use]
    pub fn with_cash_order_lists(
        self,
        profile: ProductionCashRisk,
        exposure: crate::production_risk::CashExposureLimits,
        max_working_orders: usize,
        max_working_orders_per_instrument: usize,
    ) -> Box<dyn ClientConfig> {
        Box::new(self.profiled_orders(
            profile,
            Some(exposure),
            max_working_orders,
            max_working_orders_per_instrument,
            true,
        ))
    }

    /// Enable same-side price changes for independent unfilled share or fund DAY limits.
    /// The order count and list policy still govern all other submissions.
    ///
    /// # Errors
    /// Returns an error if the book window, exposure, order limits or equity scope are invalid.
    pub fn with_passive_repricing(
        self,
        profile: ProductionCashRisk,
        exposure: crate::production_risk::CashExposureLimits,
        max_working_orders: usize,
        max_working_orders_per_instrument: usize,
        allow_order_lists: bool,
        max_reprice_book_age_ns: u64,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        self.with_equity_order_policy(
            profile,
            exposure,
            max_working_orders,
            max_working_orders_per_instrument,
            allow_order_lists,
            Some(max_reprice_book_age_ns),
            false,
        )
    }

    /// Authorize individual share and fund IOC and FOK limits when no other
    /// order is working. DAY lists and passive repricing require separate opt-ins.
    ///
    /// # Errors
    /// Returns an error if the profile scope, capacity, budget or book window is invalid.
    #[expect(clippy::too_many_arguments)]
    pub fn with_equity_order_policy(
        self,
        profile: ProductionCashRisk,
        exposure: crate::production_risk::CashExposureLimits,
        max_working_orders: usize,
        max_working_orders_per_instrument: usize,
        allow_order_lists: bool,
        max_reprice_book_age_ns: Option<u64>,
        allow_immediate_limits: bool,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        use crate::production_risk::ProductionAdmissionRisk;

        ProductionAdmissionRisk::validate_capacity(
            max_working_orders,
            max_working_orders_per_instrument,
            Some(exposure),
        )?;
        ProductionAdmissionRisk::validate_lists(
            allow_order_lists,
            max_working_orders_per_instrument,
        )?;

        if let Some(window) = max_reprice_book_age_ns {
            ProductionAdmissionRisk::validate_repricing(window, self.max_age_ns, Some(exposure))?;
        }
        let scope = std::iter::once(self.instrument)
            .chain(self.additional_instruments.iter().copied())
            .collect::<Vec<_>>();
        validate_production_equity_scope(
            self.reconciliation
                .instruments
                .iter()
                .map(|item| &item.manifest),
            &scope,
            &profile,
        )?;
        let mut config = self.profiled_orders(
            profile,
            Some(exposure),
            max_working_orders,
            max_working_orders_per_instrument,
            allow_order_lists,
        );
        config.max_reprice_book_age_ns = max_reprice_book_age_ns;
        config.risk.allow_immediate_limits = allow_immediate_limits;
        Ok(Box::new(config))
    }

    fn profiled_orders(
        self,
        profile: ProductionCashRisk,
        exposure: Option<crate::production_risk::CashExposureLimits>,
        max_working_orders: usize,
        max_working_orders_per_instrument: usize,
        allow_order_lists: bool,
    ) -> ProfiledProductionConfig {
        ProfiledProductionConfig {
            delivery: DeliveryPolicy::default(),
            max_reprice_book_age_ns: None,
            execution: self,
            risk: crate::production_risk::ProductionAdmissionRisk {
                max_order_value_rub_nanos: None,
                allow_order_lists,
                allow_mixed_cash_lists: false,
                allow_immediate_limits: false,
                profile,
                exposure,
                max_working_orders,
                max_working_orders_per_instrument,
            },
        }
    }

    /// Creates a new journal bound to the production account and configured instrument.
    ///
    /// # Errors
    /// Returns an error if the journal path already exists or storage is unavailable.
    pub fn create_journal(&self) -> anyhow::Result<()> {
        crate::order_journal::OrderJournal::create_scoped(
            &self.reconciliation.journal_path,
            &self.reconciliation.broker_account,
            Some(self.instrument),
        )
        .map(drop)
    }
}

impl ClientConfig for TBankProductionExecutionConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Native production execution factory.
#[derive(Clone, Copy, Debug, Default)]
pub struct TBankProductionExecutionFactory;

impl ExecutionClientFactory for TBankProductionExecutionFactory {
    fn create(
        &self,
        trader: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let (config, list_age_ns) = list_age_config(config);
        let contracts = config.as_any().downcast_ref::<ContractOrderConfig>();
        let config: &dyn ClientConfig = match contracts {
            Some(policy) => &policy.execution,
            None => config,
        };
        let (config, risk, reprice, delivery) =
            if let Some(profiled) = config.as_any().downcast_ref::<ProfiledProductionConfig>() {
                (
                    &profiled.execution,
                    Some(profiled.risk.clone()),
                    profiled.max_reprice_book_age_ns,
                    profiled.delivery,
                )
            } else {
                (
                    config
                        .as_any()
                        .downcast_ref::<TBankProductionExecutionConfig>()
                        .context("expected TBankProductionExecutionConfig")?,
                    None,
                    None,
                    DeliveryPolicy::default(),
                )
            };
        let broker = &config.reconciliation;
        let scope = std::iter::once(config.instrument)
            .chain(config.additional_instruments.iter().copied())
            .collect::<Vec<_>>();
        let inventory = broker
            .instruments
            .iter()
            .map(|v| v.manifest.clone())
            .collect::<Vec<_>>();

        if derivative_inventory(&inventory) {
            anyhow::ensure!(
                risk.is_none()
                    && list_age_ns.is_none()
                    && reprice.is_none()
                    && !delivery.fok
                    && !delivery.ioc,
                "cash controls cannot authorize production derivatives"
            );
            validate_production_scope(&inventory, &broker.broker_account, &scope, None)?;
            let client = crate::class_execution::ClassExecutionClient::new(
                ClientId::from(name),
                trader,
                cache,
                clock,
                crate::class_execution::ClassMode::ProductionDerivative(config),
            )?;

            if let Some(config) = contracts {
                return Ok(Box::new(match config.policy {
                    ContractPolicy::CancelOnly => {
                        client.with_contract_cancellation(config.risk.clone())?
                    }
                    ContractPolicy::TriggerPurchase => {
                        client.with_contract_trigger_purchase(config.risk.clone())?
                    }
                    ContractPolicy::OpeningPurchase => {
                        client.with_contract_purchase(config.risk.clone())?
                    }
                    ContractPolicy::DayGroup(limit) => {
                        client.with_contract_day_group(config.risk.clone(), limit, false)?
                    }
                    ContractPolicy::DayGroupLongOnly(limit) => {
                        client.with_contract_day_group(config.risk.clone(), limit, true)?
                    }
                    ContractPolicy::Cycles(limit) => {
                        client.with_contract_cycles(config.risk.clone(), limit)?
                    }
                    ContractPolicy::TriggerLongOnly => {
                        client.with_contract_trigger_long_only(config.risk.clone())?
                    }
                    ContractPolicy::TriggerExit => {
                        client.with_contract_trigger_exit(config.risk.clone())?
                    }
                    ContractPolicy::LongOnly => {
                        client.with_contract_long_only(config.risk.clone())?
                    }
                }));
            }
            return Ok(Box::new(client));
        }

        anyhow::ensure!(
            contracts.is_none(),
            "expected production derivative inventory"
        );

        if inventory
            .iter()
            .all(|item| item.family == InstrumentFamily::Currency)
        {
            anyhow::ensure!(
                list_age_ns.is_none() && reprice.is_none(),
                "unsupported production delivery policy"
            );

            if let Some(policy) = risk.as_ref() {
                anyhow::ensure!(
                    (delivery.fok || delivery.ioc)
                        && policy.allow_immediate_limits
                        && !policy.allow_order_lists
                        && policy.max_working_orders == 1
                        && policy.max_working_orders_per_instrument == 1,
                    "explicit delivery limit policy required"
                );
                validate_delivery_limit_scope(
                    &inventory,
                    &broker.broker_account,
                    &scope,
                    &policy.profile,
                    policy
                        .exposure
                        .context("missing delivery exposure limits")?,
                )?;
            } else {
                validate_production_scope(&inventory, &broker.broker_account, &scope, None)?;
            }
            let client = crate::class_execution::ClassExecutionClient::new(
                ClientId::from(name),
                trader,
                cache,
                clock,
                crate::class_execution::ClassMode::ProductionDelivery(config),
            )?;
            return Ok(Box::new(client.with_delivery_policy(risk, delivery)?));
        }
        validate_production_scope(
            &inventory,
            &broker.broker_account,
            &scope,
            risk.as_ref().map(|r| &r.profile),
        )?;

        if let Some(risk) = &risk {
            crate::production_risk::ProductionAdmissionRisk::validate_capacity(
                risk.max_working_orders,
                risk.max_working_orders_per_instrument,
                risk.exposure,
            )?;
            risk.validate_list_policy()?;
        }
        let scope = scope.into_iter().collect::<HashSet<_>>();

        for bond in broker
            .instruments
            .iter()
            .filter(|row| row.manifest.family == InstrumentFamily::Bond)
        {
            if risk.is_some() && scope.contains(&bond.manifest.mapping.instrument) {
                bond.production_bond_nominal()?;
            } else {
                bond.production_bond_history_nominal()?;
            }
        }
        let mut owner = SandboxOrderClient::reopen_production(
            &broker.journal_path,
            &broker.broker_account,
            broker.token.clone(),
            broker.timeout_secs,
            config.instrument,
            risk,
        )?;
        owner.max_reprice_book_age_ns = reprice;
        anyhow::ensure!(
            owner.journal().production_scope().iter().all(|id| broker
                .instruments
                .iter()
                .any(|instrument| instrument.manifest.mapping.instrument == *id)),
            "production journal instrument is missing from reconciliation manifests"
        );
        let mut client =
            TBankReconciliationClient::from_owner(ClientId::from(name), broker, owner)?;
        client.production_order_scope = Some(scope);
        client.list_age_ns = list_age_ns;
        let terms = TBankSandboxExecutionConfig {
            reconciliation: broker.clone(),
            terms: config.terms.clone(),
            max_age_ns: config.max_age_ns,
        };
        Ok(Box::new(client.with_sandbox(&terms, trader, cache, clock)?))
    }

    fn name(&self) -> &'static str {
        "TBANK_PRODUCTION_EXECUTION"
    }

    fn config_type(&self) -> &'static str {
        "TBankProductionExecutionConfig"
    }

    fn requires_live_risk_checks(&self) -> bool {
        true
    }

    fn requires_order_retention_on_command_timeout(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "production-node")]
    use nautilus_common::enums::Environment;
    #[cfg(feature = "production-node")]
    use nautilus_live::{config::LiveRiskEngineConfig, node::LiveNode};
    use nautilus_model::{
        enums::{OrderSide, OrderType},
        identifiers::{ClientOrderId, StrategyId, VenueOrderId},
        instruments::Instrument,
        types::{Currency, Money},
    };
    use rstest::rstest;
    use serde_json::json;

    use super::*;
    use crate::{
        history_recovery::{
            HistoricalSpotExecution, HistoricalSpotOrder, HistoricalSpotTrade,
            ReconciledSpotHistory,
        },
        order_journal::OrderJournal,
        production_risk::CashPositionLimits,
        provider::tests::manifest,
    };

    #[rstest]
    #[case(tonic::Code::Unavailable, 2)]
    #[case(tonic::Code::PermissionDenied, 1)]
    #[case(tonic::Code::Unauthenticated, 1)]
    #[case(tonic::Code::Unknown, 1)]
    #[tokio::test]
    async fn private_handshake_bounds_retries_and_redacts_provider_errors(
        #[case] code: tonic::Code,
        #[case] expected: usize,
    ) {
        let mut attempts = 0;
        let error = private_handshake(|require_pair| {
            assert!(!require_pair);
            attempts += 1;
            open_reader(PrivateStreamStage::ConfirmOrders, async {
                let status = tonic::Status::new(code, "secret");
                Err::<(), _>(crate::grpc::stream_error(&status).context("secret"))
            })
        })
        .await
        .unwrap_err();
        assert_eq!(attempts, expected);
        let message = ClientConnectionIssue::describe_failure(ClientId::from("TEST"), &error);
        assert!(message.contains("confirming order subscription"));
        assert_eq!(message.contains("interrupted"), expected == 2);
        assert!(!message.contains("secret"));
    }

    #[rstest]
    #[tokio::test]
    async fn private_handshake_replaces_interrupted_group() {
        let mut attempts = 0;
        let group = private_handshake(|require_pair| {
            assert!(!require_pair);
            attempts += 1;
            let generation = attempts;
            async move {
                if generation == 1 {
                    return Err(private_failure(
                        PrivateStreamStage::OpenTrades,
                        anyhow::anyhow!("disconnected").context(crate::grpc::Interrupted),
                    ));
                }
                Ok(generation)
            }
        })
        .await
        .unwrap();
        assert_eq!(group, 2);
    }

    #[rstest]
    #[case(None, Some(1), false)]
    #[case(None, Some(1), true)]
    #[case(Some(1), None, false)]
    #[tokio::test]
    async fn private_handshake_replaces_incomplete_financial_group(
        #[case] positions: Option<u8>,
        #[case] portfolio: Option<u8>,
        #[case] production: bool,
    ) {
        let mut attempts = 0;
        let result = private_handshake(|require_pair| {
            attempts += 1;
            assert_eq!(require_pair, attempts == 2);
            let (left, right) = if attempts == 1 {
                (positions, portfolio)
            } else {
                (Some(2), Some(3))
            };
            std::future::ready(initial_financial(left, right, production, require_pair))
        })
        .await
        .unwrap();
        assert_eq!(attempts, 2);
        assert!(matches!(result, InitialFinancial::Pair(2, 3)));
    }

    #[rstest]
    #[case(None, None, PrivateStreamStage::InitialPositions)]
    #[case(None, Some(2), PrivateStreamStage::InitialPositions)]
    #[case(Some(2), None, PrivateStreamStage::InitialPortfolio)]
    #[tokio::test]
    async fn private_handshake_never_combines_generations_or_downgrades(
        #[case] positions: Option<u8>,
        #[case] portfolio: Option<u8>,
        #[case] missing: PrivateStreamStage,
        #[values(false, true)] production: bool,
    ) {
        let mut attempts = 0;
        let result = private_handshake(|require_pair| {
            attempts += 1;
            let (left, right) = if attempts == 1 {
                (None, Some(1))
            } else {
                (positions, portfolio)
            };
            std::future::ready(initial_financial(left, right, production, require_pair))
        })
        .await;
        assert_eq!(attempts, 2);
        let Err(e) = result else {
            panic!("accepted incomplete replacement snapshots");
        };
        assert_eq!(
            e.downcast_ref::<ClientConnectionIssue>(),
            Some(&ClientConnectionIssue::MissingPrivateSnapshot(missing))
        );
    }

    #[rstest]
    #[case(None, false)]
    #[case(None, true)]
    #[case(Some(1), true)]
    #[tokio::test]
    async fn private_handshake_preserves_permitted_rest_evidence(
        #[case] positions: Option<u8>,
        #[case] production: bool,
    ) {
        let mut attempts = 0;
        let result = private_handshake(|require_pair| {
            attempts += 1;
            std::future::ready(initial_financial(positions, None, production, require_pair))
        })
        .await
        .unwrap();
        assert_eq!(attempts, 1);
        assert!(matches!(result, InitialFinancial::Rest(value) if value == positions));
    }

    #[rstest]
    #[tokio::test]
    async fn private_handshake_shares_one_retry_across_open_and_snapshot() {
        let mut attempts = 0;
        let result = private_handshake(|require_pair| {
            attempts += 1;
            std::future::ready(if attempts == 1 {
                Err(private_failure(
                    PrivateStreamStage::OpenOrders,
                    anyhow::anyhow!("timeout").context(crate::grpc::Interrupted),
                ))
            } else {
                initial_financial(None, Some(1), false, require_pair)
            })
        })
        .await;
        assert!(result.is_err());
        assert_eq!(attempts, 2);
    }

    #[rstest]
    #[tokio::test]
    async fn private_handshake_does_not_retry_failed_snapshot_reads(
        #[values(
            PrivateStreamStage::InitialPositions,
            PrivateStreamStage::InitialPortfolio
        )]
        stage: PrivateStreamStage,
    ) {
        let mut attempts = 0;
        let error = private_handshake(|_| {
            attempts += 1;
            initial_snapshot(stage, async {
                Err::<(), _>(anyhow::anyhow!("timeout").context(crate::grpc::Interrupted))
            })
        })
        .await
        .unwrap_err();
        assert_eq!(attempts, 1);
        assert_eq!(
            error.downcast_ref::<ClientConnectionIssue>(),
            Some(&ClientConnectionIssue::PrivateStreamInterrupted(stage))
        );
    }

    #[rstest]
    #[tokio::test]
    async fn private_snapshot_failure_does_not_wait_for_idle_peer_or_allow_rest() {
        let failed = initial_snapshot(PrivateStreamStage::InitialPortfolio, async {
            Err::<(), _>(anyhow::anyhow!("timeout").context(crate::grpc::Interrupted))
        });
        let idle = initial_snapshot(
            PrivateStreamStage::InitialPositions,
            std::future::pending::<anyhow::Result<()>>(),
        );
        let error = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::try_join!(failed, idle)
        })
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            error.downcast_ref::<ClientConnectionIssue>(),
            Some(&ClientConnectionIssue::PrivateStreamInterrupted(
                PrivateStreamStage::InitialPortfolio
            ))
        );
        let absent = initial_snapshot(PrivateStreamStage::InitialPortfolio, async {
            Err::<(), _>(MissingInitialSnapshot.into())
        })
        .await
        .unwrap();
        assert!(absent.is_none());
    }

    #[rstest]
    fn private_snapshot_diagnostics_preserve_clock_errors() {
        let stage = PrivateStreamStage::InitialPositions;
        let clock = private_failure(stage, ClientConnectionIssue::ClockRegressed.into());
        assert_eq!(
            clock.downcast_ref::<ClientConnectionIssue>(),
            Some(&ClientConnectionIssue::ClockRegressed)
        );
        let missing = private_failure(stage, MissingInitialSnapshot.into());
        assert_eq!(
            missing.downcast_ref::<ClientConnectionIssue>(),
            Some(&ClientConnectionIssue::MissingPrivateSnapshot(stage))
        );
    }

    #[rstest]
    fn only_a_live_matching_submission_covers_an_inflight_query(
        #[values(false, true)] submitted: bool,
    ) {
        use nautilus_model::{
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::Quantity,
        };

        let mut order = OrderTestBuilder::new(OrderType::Market)
            .instrument_id(InstrumentId::from("TEST.MOEX"))
            .quantity(Quantity::from(1))
            .build();
        let submit = Arc::new(SubmitOrder::from_order(
            &order,
            order.trader_id(),
            None,
            None,
            UUID4::new(),
            1.into(),
        ));
        let pending = Arc::downgrade(&submit);
        let query = QueryOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            None,
            UUID4::new(),
            2.into(),
            None,
            None,
            None,
        );
        let account = AccountId::from("TBANK_SANDBOX-account");

        if submitted {
            order
                .apply(TestOrderEventStubs::submitted(&order, account))
                .unwrap();
            assert!(!submission_covers_query(
                &pending,
                AccountId::from("TBANK_SANDBOX-other"),
                &query,
                &order
            ));
        }
        assert!(submission_covers_query(&pending, account, &query, &order));
        let mut other = query.clone();
        other.strategy_id = StrategyId::from("OTHER-001");
        assert!(!submission_covers_query(&pending, account, &other, &order));
        let mut venue = query.clone();
        venue.venue_order_id = Some(VenueOrderId::from("V1"));
        assert!(!submission_covers_query(&pending, account, &venue, &order));
        let mut reused = (*submit).clone();
        reused.order_init.event_id = UUID4::new();
        let reused = Arc::new(reused);
        assert!(!submission_covers_query(
            &Arc::downgrade(&reused),
            account,
            &query,
            &order
        ));
        drop(submit);
        assert!(!submission_covers_query(&pending, account, &query, &order));
    }

    #[rstest]
    fn restored_spot_inventory_publishes_only_missing_in_scope_definitions(
        #[values(false, true)] production: bool,
    ) {
        use nautilus_common::{cache::Cache, clock::VirtualClock};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("restore.jsonl");
        let (share, terms) = crate::orders::tests::fixture();
        let first = share.manifest.mapping.instrument;
        let mut fund = share.clone();
        let second = InstrumentId::from("FUND.MOEX");
        fund.manifest.mapping.instrument = second;
        fund.manifest.mapping.uid = "fund".into();
        fund.manifest.position_uid = "fund-position".into();
        fund.manifest.family = InstrumentFamily::Fund;
        fund.manifest.ticker = "FUND".into();
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(spot_instrument(&share, Currency::RUB(), None).unwrap())
            .unwrap();
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![share, fund],
            },
            terms: vec![terms],
            max_age_ns: 100,
        };
        drop(OrderJournal::create_scoped(&path, "account", production.then_some(first)).unwrap());
        let client = ClientId::from("TBANK");
        let mut adapter = if production {
            let owner = SandboxOrderClient::reopen_production(
                &path,
                "account",
                config.reconciliation.token.clone(),
                1,
                first,
                None,
            )
            .unwrap();
            TBankReconciliationClient::from_owner(client, &config.reconciliation, owner).unwrap()
        } else {
            TBankReconciliationClient::new(client, &config.reconciliation).unwrap()
        }
        .with_sandbox(
            &config,
            TraderId::from("TESTER-001"),
            CacheView::new(cache.clone()),
            Rc::new(RefCell::new(VirtualClock::new())),
        )
        .unwrap();

        let owner = Arc::clone(adapter.owner().unwrap());
        let owner = owner.try_lock().unwrap();
        let pending = |adapter: &TBankReconciliationClient| {
            adapter.missing_spot_instruments(adapter.sandbox.as_ref().unwrap(), owner.journal())
        };

        if production {
            adapter.production_order_scope = Some(HashSet::from([first]));
            assert!(pending(&adapter).unwrap().is_empty());
            adapter.production_order_scope = Some(HashSet::from([second]));
        }
        let mut missing = pending(&adapter).unwrap();
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].id(), second);
        cache
            .borrow_mut()
            .add_instrument(missing.pop().unwrap())
            .unwrap();
        assert!(pending(&adapter).unwrap().is_empty());

        // The journal anchor is still required when production order scope moves.
        adapter.instruments[0].manifest.mapping.lot_size += 1;
        assert!(pending(&adapter).is_err());
    }

    #[rstest]
    fn dated_broker_bars_bind_selected_history_to_execution_evidence() {
        let manifest = crate::provider::tests::manifest();
        let instrument = manifest.mapping.instrument;
        let (_, other) = crate::orders::tests::fixture();
        let mut current = other.clone();
        current.id = "current".into();
        current.instrument = instrument;
        current.effective_from = 5_u64.into();
        current.available_at = 5_u64.into();
        let mut old = other.clone();
        old.id = "previous".into();
        old.instrument = instrument;
        old.effective_to = Some(5_u64.into());
        old.money.lot_size = Decimal::ONE;
        old.money.price_increment = Decimal::new(5, 3);
        let terms = vec![other, old, current];
        let verified = manifest
            .verify_reference(
                serde_json::json!({"instrument": crate::provider::tests::listing()}),
                &TermsBook::new(terms.clone()).unwrap(),
                10_u64.into(),
            )
            .unwrap();
        let mut sandbox = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: "unused".into(),
                timeout_secs: 12,
                max_operation_pages: 1,
                instruments: vec![verified],
            },
            terms,
            max_age_ns: 1,
        };
        let bars = [
            "SBER.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap(),
            "SBER.MOEX-1-HOUR-LAST-EXTERNAL".parse().unwrap(),
        ];
        let production = TBankProductionExecutionConfig {
            reconciliation: sandbox.reconciliation.clone(),
            terms: sandbox.terms.clone(),
            instrument,
            additional_instruments: vec![],
            max_age_ns: 1,
        };
        let data = sandbox.dated_market_data_config(&bars).unwrap();
        let live = production.dated_market_data_config(&bars).unwrap();
        assert_eq!(data.base.environment, crate::tbank::Environment::Sandbox);
        assert_eq!(live.base.environment, crate::tbank::Environment::Production);
        for config in [data, live] {
            assert_eq!(config.base.instruments.len(), 2);
            assert_eq!(config.terms.ordered_versions().len(), 2);
            let earlier = config
                .terms
                .resolve(instrument, 4_u64.into(), 4_u64.into())
                .unwrap();
            assert_eq!(earlier.money.lot_size, Decimal::ONE);
            assert_eq!(earlier.money.price_increment, Decimal::new(5, 3));
            let later = config
                .terms
                .resolve(instrument, 5_u64.into(), 5_u64.into())
                .unwrap();
            assert_eq!(later.money.lot_size, Decimal::TEN);
            assert_eq!(later.money.price_increment, Decimal::new(1, 2));
        }
        assert!(
            sandbox
                .dated_market_data_config(&[bars[0], bars[0]])
                .is_err()
        );
        let item = &mut sandbox.reconciliation.instruments[0];
        item.manifest.mapping.uid = "other".into();
        assert!(sandbox.dated_market_data_config(&bars).is_err());
        sandbox.reconciliation = production.reconciliation;
        sandbox.reconciliation.instruments[0].min_price_increment = Decimal::ONE;
        assert!(sandbox.dated_market_data_config(&bars).is_err());
        sandbox.reconciliation.instruments[0].min_price_increment = Decimal::new(1, 2);
        sandbox.terms[2].id = "unverified".into();
        assert!(sandbox.dated_market_data_config(&bars).is_err());
        sandbox.terms.pop();
        assert!(sandbox.dated_market_data_config(&bars).is_err());
    }

    #[rstest]
    fn broker_bars_use_verified_lots_and_preserve_order_scope() {
        let (verified, terms) = crate::orders::tests::fixture();
        let instrument = verified.manifest.mapping.instrument;
        let mut fund = verified.clone();
        let fund_id = InstrumentId::from("FUND.MOEX");
        fund.manifest.mapping.instrument = fund_id;
        fund.manifest.mapping.uid = "fund".into();
        fund.manifest.position_uid = "fund-position".into();
        fund.manifest.family = InstrumentFamily::Fund;
        let mut sandbox = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: "unused".into(),
                timeout_secs: 12,
                max_operation_pages: 1,
                instruments: vec![verified, fund],
            },
            terms: vec![terms],
            max_age_ns: 1,
        };
        let bar: BarType = "TEST.MOEX-1-HOUR-LAST-EXTERNAL".parse().unwrap();
        let other = "OTHER.MOEX-1-HOUR-LAST-EXTERNAL".parse().unwrap();
        assert!(sandbox.market_data_config(&[]).is_err());
        assert!(sandbox.market_data_config(&[bar, bar]).is_err());
        assert!(sandbox.market_data_config(&[other]).is_err());
        let data = sandbox.market_data_config(&[bar]).unwrap();
        assert_eq!(data.timeout_secs, 12);
        assert_eq!(data.environment, crate::tbank::Environment::Sandbox);
        let (mapping, uid) = &data.instruments[0];
        assert_eq!(uid, "uid");
        assert_eq!(mapping.bar_type, bar);
        assert_eq!(mapping.volume_multiplier, Decimal::TEN);
        assert_eq!(mapping.price_precision, 2);
        assert_eq!(mapping.size_precision, 0);
        assert_eq!(sandbox.equity_order_scope(), vec![instrument, fund_id]);
        assert!(sandbox.clone().with_passive_repricing(0).is_err());
        assert!(sandbox.clone().with_passive_repricing(2).is_err());
        let policy = sandbox.clone().with_passive_repricing(1).unwrap();
        assert!(policy.require_exchange_session);
        assert_eq!(policy.max_reprice_book_age_ns, Some(1));
        sandbox.reconciliation.instruments[1].manifest.family = InstrumentFamily::Bond;
        assert!(sandbox.equity_order_scope().is_empty());
        assert!(sandbox.clone().with_passive_repricing(1).is_err());
        sandbox.reconciliation.instruments[1].manifest.family = InstrumentFamily::Fund;
        sandbox.reconciliation.instruments[1].manifest.mapping.uid = "uid".into();
        assert!(sandbox.market_data_config(&[bar]).is_err());
        sandbox.reconciliation.instruments[1].manifest.mapping.uid = "fund".into();

        let mut production = TBankProductionExecutionConfig {
            reconciliation: sandbox.reconciliation,
            terms: sandbox.terms,
            instrument,
            additional_instruments: vec![],
            max_age_ns: 1,
        };
        let data = production.market_data_config(&[bar]).unwrap();
        assert_eq!(data.environment, crate::tbank::Environment::Production);
        assert_eq!(production.equity_order_scope(), vec![instrument]);
        production.additional_instruments.push(fund_id);
        assert_eq!(production.equity_order_scope(), vec![instrument, fund_id]);
    }

    #[rstest]
    fn list_age_is_independent_of_observation_freshness_and_permissions() {
        use crate::production_risk::{CashExposureLimits, tests::setup};
        let (verified, terms) = crate::orders::tests::fixture();
        let (risk, _, _) = setup();
        let sandbox = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: risk.broker_account.clone(),
                token: "test-token".to_owned().into(),
                journal_path: "unused".into(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified],
            },
            terms: vec![terms.clone()],
            max_age_ns: 10,
        };
        assert_eq!(list_age_config(&sandbox).1, None);
        for invalid in [0, 120_000_000_001, u64::MAX] {
            assert!(with_order_list_age(Box::new(sandbox.clone()), invalid).is_err());
        }
        let policy = sandbox.clone().with_passive_repricing(5).unwrap();
        let wrapped = with_order_list_age(Box::new(policy), 120_000_000_000).unwrap();
        let (inner, age) = list_age_config(wrapped.as_ref());
        assert_eq!(age, Some(120_000_000_000));
        let policy = inner
            .as_any()
            .downcast_ref::<TBankSandboxOrderConfig>()
            .unwrap();
        assert_eq!(policy.base.max_age_ns, 10);
        assert!(policy.require_exchange_session);
        assert_eq!(policy.max_reprice_book_age_ns, Some(5));
        assert!(with_order_list_age(wrapped, 1).is_err());
        let execution = TBankProductionExecutionConfig {
            reconciliation: sandbox.reconciliation,
            instrument: terms.instrument,
            terms: vec![terms],
            additional_instruments: vec![],
            max_age_ns: 10,
        };
        let exposure = CashExposureLimits {
            max_purchase_rub_nanos: 100,
            max_gross_exposure_rub_nanos: 200,
        };
        let base = execution
            .clone()
            .with_risk_and_exposure(risk.clone(), Some(exposure));
        assert!(with_order_list_age(base, 20).is_err());
        let profiled = execution.with_cash_order_lists(risk, exposure, 3, 2);
        let wrapped = with_order_list_age(profiled, 20).unwrap();
        let (inner, age) = list_age_config(wrapped.as_ref());
        assert_eq!(age, Some(20));
        let profile = inner
            .as_any()
            .downcast_ref::<ProfiledProductionConfig>()
            .unwrap();
        assert_eq!(profile.execution.max_age_ns, 10);
        assert!(profile.risk.allow_order_lists);
        assert_eq!(profile.risk.max_working_orders, 3);
    }

    #[tokio::test]
    async fn cash_disposal_keeps_exclusive_journal_until_the_last_worker_exits() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        drop(OrderJournal::create(&path, "account").unwrap());
        let original = std::fs::read(&path).unwrap();
        let config = TBankReconciliationConfig {
            broker_account: "account".into(),
            token: "test-token".into(),
            journal_path: path.clone(),
            timeout_secs: 1,
            max_operation_pages: 1,
            instruments: vec![crate::orders::tests::fixture().0],
        };
        let open = || TBankReconciliationClient::new(ClientId::from("TBANK"), &config);
        let mut client = open().unwrap();
        client.disconnect().await.unwrap();
        assert!(open().is_err());
        client.reset().unwrap();
        client.start().unwrap();
        assert!(open().is_err());
        let worker = Arc::clone(client.owner().unwrap());
        client.dispose().unwrap();
        assert!(open().is_err());
        drop(worker);
        let mut next = open().unwrap();
        assert!(client.start().is_err());
        assert!(client.connect().await.is_err());
        client.dispose().unwrap();
        assert!(open().is_err());
        next.dispose().unwrap();
        assert!(open().is_ok());
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    #[rstest]
    #[case::cash(false, false)]
    #[case::class(false, true)]
    #[case::production(true, false)]
    fn order_list_age_routes_to_the_original_factory(#[case] production: bool, #[case] bond: bool) {
        use nautilus_common::{cache::Cache, clock::VirtualClock};

        use crate::{
            orders::tests::{bond_fixture, fixture},
            production_risk::{CashExposureLimits, tests::setup},
            tbank::Environment as BrokerEnvironment,
        };

        let (verified, terms) = if bond { bond_fixture() } else { fixture() };
        let (risk, _, _) = setup();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("list.jsonl");
        let account = risk.broker_account.clone();
        let reconciliation = TBankReconciliationConfig {
            broker_account: account.clone(),
            token: "test-token".to_owned().into(),
            journal_path: path.clone(),
            timeout_secs: 1,
            max_operation_pages: 1,
            instruments: vec![verified],
        };
        let (config, environment): (Box<dyn ClientConfig>, _) = if production {
            let config = TBankProductionExecutionConfig {
                reconciliation,
                instrument: terms.instrument,
                terms: vec![terms],
                additional_instruments: vec![],
                max_age_ns: 10,
            };
            config.create_journal().unwrap();
            let exposure = CashExposureLimits {
                max_purchase_rub_nanos: 100,
                max_gross_exposure_rub_nanos: 200,
            };
            (
                config.with_cash_order_lists(risk, exposure, 3, 2),
                BrokerEnvironment::Production,
            )
        } else {
            drop(OrderJournal::create(&path, &account).unwrap());
            let config = TBankSandboxExecutionConfig {
                reconciliation,
                terms: vec![terms],
                max_age_ns: 10,
            };
            (
                Box::new(config.with_exchange_session()),
                BrokerEnvironment::Sandbox,
            )
        };
        let wrapped = with_order_list_age(config, 20).unwrap();
        let original = std::fs::read(&path).unwrap();
        let create = |factory: &dyn ExecutionClientFactory| {
            factory.create(
                TraderId::from("TRADER-001"),
                "TBANK",
                wrapped.as_ref(),
                CacheView::new(Rc::new(RefCell::new(Cache::default()))),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
        };

        let mut client = if production {
            assert!(create(&TBankSandboxExecutionFactory).is_err());
            create(&TBankProductionExecutionFactory).unwrap()
        } else {
            assert!(create(&TBankProductionExecutionFactory).is_err());
            create(&TBankSandboxExecutionFactory).unwrap()
        };
        assert_eq!(
            client.account_id(),
            environment.account_id(&account).unwrap()
        );
        let factory: &dyn ExecutionClientFactory = if production {
            &TBankProductionExecutionFactory
        } else {
            &TBankSandboxExecutionFactory
        };
        client.stop().unwrap();
        assert!(create(factory).is_err());
        client.dispose().unwrap();
        assert!(create(factory).is_ok());
        drop(client);
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    #[rstest]
    fn production_repricing_preserves_explicit_order_controls() {
        use crate::production_risk::{CashExposureLimits, tests::setup};

        let (verified, terms) = crate::orders::tests::fixture();
        let (risk, _, _) = setup();
        let mut execution = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: risk.broker_account.clone(),
                token: "test-token".to_owned().into(),
                journal_path: "unused".into(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified],
            },
            instrument: terms.instrument,
            terms: vec![terms],
            additional_instruments: vec![],
            max_age_ns: 10,
        };
        let exposure = CashExposureLimits {
            max_purchase_rub_nanos: 100,
            max_gross_exposure_rub_nanos: 200,
        };
        let base = execution
            .clone()
            .with_risk_and_exposure(risk.clone(), Some(exposure));
        assert!(
            base.as_any()
                .downcast_ref::<ProfiledProductionConfig>()
                .unwrap()
                .max_reprice_book_age_ns
                .is_none()
        );

        for (total, each, lists, window) in [
            (1, 1, false, 0),
            (1, 1, false, 11),
            (2, 1, true, 1),
            (1, 2, false, 1),
        ] {
            assert!(
                execution
                    .clone()
                    .with_passive_repricing(risk.clone(), exposure, total, each, lists, window)
                    .is_err()
            );
        }
        let config = execution
            .clone()
            .with_passive_repricing(risk.clone(), exposure, 3, 2, true, 10)
            .unwrap();
        let config = config
            .as_any()
            .downcast_ref::<ProfiledProductionConfig>()
            .unwrap();
        assert_eq!(config.max_reprice_book_age_ns, Some(10));
        assert!(config.risk.allow_order_lists);
        assert_eq!(config.risk.max_working_orders, 3);
        assert_eq!(config.risk.max_working_orders_per_instrument, 2);
        assert!(!config.risk.allow_immediate_limits);

        for window in [None, Some(10)] {
            let config = execution
                .clone()
                .with_equity_order_policy(risk.clone(), exposure, 1, 1, false, window, true)
                .unwrap();
            let config = config
                .as_any()
                .downcast_ref::<ProfiledProductionConfig>()
                .unwrap();
            assert!(config.risk.allow_immediate_limits);
            assert!(!config.risk.allow_order_lists);
            assert_eq!(config.max_reprice_book_age_ns, window);
        }
        execution.reconciliation.instruments[0].manifest.family = InstrumentFamily::Bond;
        assert!(
            execution
                .clone()
                .with_equity_order_policy(risk.clone(), exposure, 1, 1, false, None, true)
                .is_err()
        );
        assert!(
            execution
                .with_passive_repricing(risk, exposure, 1, 1, false, 1)
                .is_err()
        );
    }

    #[cfg(feature = "production-node")]
    #[rstest]
    fn production_factory_rejects_unsafe_node_before_client_creation() {
        for (environment, bypass, reconcile) in [
            (Environment::Sandbox, false, true),
            (Environment::Live, true, true),
            (Environment::Live, false, false),
        ] {
            let config = TBankReconciliationConfig {
                broker_account: "account".to_owned(),
                token: "test-token".to_owned().into(),
                journal_path: "unused".into(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![],
            };
            let result = LiveNode::builder(TraderId::from("TESTER-001"), environment)
                .unwrap()
                .add_exec_client(
                    None,
                    Box::new(TBankProductionExecutionFactory),
                    Box::new(config),
                )
                .unwrap()
                .with_risk_engine_config(LiveRiskEngineConfig {
                    bypass,
                    ..Default::default()
                })
                .with_reconciliation(reconcile)
                .build();
            assert!(
                result
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("requires live mode")
            );
        }
    }

    #[rstest]
    #[case::share(InstrumentFamily::Share)]
    #[case::fund(InstrumentFamily::Fund)]
    #[case::bond(InstrumentFamily::Bond)]
    fn recover_production_submission_in_its_original_scope(#[case] family: InstrumentFamily) {
        use nautilus_common::{cache::Cache, clock::VirtualClock};
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::{enums::TimeInForce, orders::OrderTestBuilder};

        use crate::{
            orders::{
                BrokerOrderObservation, BrokerOrderStatus, PreparedOrder,
                tests::{bond_fixture, fixture},
            },
            tbank::Environment as BrokerEnvironment,
        };

        let (mut verified, terms) = if family == InstrumentFamily::Bond {
            bond_fixture()
        } else {
            fixture()
        };
        verified.manifest.family = family;
        let instrument = terms.instrument;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("production.jsonl");
        let account = BrokerEnvironment::Production.account_id("account").unwrap();
        let client = ClientId::from("TBANK");
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(verified.manifest.mapping.lot_size))
            .price(Price::from("100.00"))
            .time_in_force(TimeInForce::Day)
            .build();
        let id = native.client_order_id();
        let mut cache = Cache::default();
        cache
            .add_order(native.clone(), None, Some(client), false)
            .unwrap();
        let mut command = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            10.into(),
        );
        let mut journal = OrderJournal::create_scoped(&path, "account", Some(instrument)).unwrap();
        crate::recovery::tests::retain_cash_baseline(&mut journal);
        let admission = crate::bracket::resolve_cash_order(
            &mut command,
            &native,
            &cache,
            client,
            account,
            BrokerEnvironment::Production,
            &journal,
        )
        .unwrap();
        let mut intent =
            PreparedOrder::from_command("account", &command, &verified, &terms, 11.into(), 5)
                .unwrap();

        if family == InstrumentFamily::Bond {
            intent = intent
                .with_production_bond_nominal(Decimal::from(1000))
                .unwrap();
        }
        let event = admission.submission_event(&mut intent, &command, account, 12.into());
        assert_eq!(event.causation_id, Some(native.init_id()));
        let mut sandbox =
            OrderJournal::create(&dir.path().join("sandbox.jsonl"), "account").unwrap();
        assert!(sandbox.admit_submit(intent.clone()).is_err());
        assert!(sandbox.requests().is_empty());
        journal.admit_submit(intent.clone()).unwrap();
        let observed = BrokerOrderObservation {
            request_id: intent.request_id(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 1,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 15.into(),
            order_date: Some(13.into()),
        };
        journal.observe(observed.clone()).unwrap();
        drop(journal);
        let before = std::fs::read(&path).unwrap();
        let config = TBankReconciliationConfig {
            broker_account: "account".into(),
            token: "test-token".to_owned().into(),
            journal_path: path.clone(),
            timeout_secs: 1,
            max_operation_pages: 1,
            instruments: vec![verified],
        };
        let observer = TBankProductionExecutionConfig {
            reconciliation: config.clone(),
            terms: vec![terms],
            max_age_ns: 30_000_000_000,
            instrument,
            additional_instruments: vec![],
        };
        assert!(observer.spot_opening_owner().is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let owner = SandboxOrderClient::reopen_production(
            &path,
            "account",
            config.token.clone(),
            1,
            instrument,
            None,
        )
        .unwrap();
        // A recovery-only configuration must still reject a new working order.
        assert!(
            owner
                .verify_working_scope(
                    &[intent.request_id()],
                    &[(intent.request_id(), native.clone())],
                    Some(instrument),
                )
                .is_err()
        );
        let adapter = TBankReconciliationClient::from_owner(client, &config, owner).unwrap();
        let cache = Rc::new(RefCell::new(cache));
        let mut engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            cache.clone(),
            None,
        );
        engine.register_client(Box::new(adapter)).unwrap();
        let report = crate::reports::order_report(account, &intent, &observed).unwrap();
        let mut conflict = report.clone();
        conflict.venue_order_id = VenueOrderId::from("other");
        assert!(
            engine
                .recover_retained_order_acceptance(client, &[conflict], &[])
                .is_err()
        );
        assert_eq!(cache.borrow().order(&id).unwrap().events_ref().len(), 1);

        for _ in 0..2 {
            engine
                .recover_retained_order_acceptance(client, std::slice::from_ref(&report), &[])
                .unwrap();
            let cache = cache.borrow();
            let order = cache.order(&id).unwrap();
            assert_eq!(order.status(), OrderStatus::Accepted);
            assert_eq!(order.events_ref().len(), 3);
            assert_eq!(order.events_ref()[1], OrderEventAny::Submitted(event));
            assert_eq!(order.account_id(), Some(account));
        }
        let query = GenerateOrderStatusReports::new(
            UUID4::new(),
            20.into(),
            true,
            Some(instrument),
            None,
            None,
            None,
            None,
            None,
        );
        let read =
            |anchor| OrderJournal::read_order_status_reports(&path, "account", anchor, &query);
        assert!(read(Some(instrument)).is_err());
        drop(engine);
        let permissions = std::fs::metadata(&path).unwrap().permissions();
        let mut read_only = permissions.clone();
        read_only.set_readonly(true);
        std::fs::set_permissions(&path, read_only).unwrap();
        assert!(read(None).is_err());
        assert!(read(Some(InstrumentId::from("OTHER.MOEX"))).is_err());
        let mut rows = read(Some(instrument)).unwrap();
        assert_eq!(rows.len(), 1);
        rows[0].report_id = report.report_id;
        assert_eq!(rows[0], report);
        std::fs::set_permissions(&path, permissions).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[rstest]
    #[case(InstrumentFamily::Share)]
    #[case(InstrumentFamily::Fund)]
    #[case(InstrumentFamily::Bond)]
    #[case(InstrumentFamily::Currency)]
    #[tokio::test]
    async fn production_spot_opening_validates_scope_and_ownership_before_io(
        #[case] family: InstrumentFamily,
    ) {
        let (mut verified, terms) = crate::orders::tests::fixture();
        verified.manifest.family = family;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opening.jsonl");
        let mut config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified],
            },
            instrument: terms.instrument,
            terms: vec![terms],
            additional_instruments: vec![],
            max_age_ns: 30_000_000_000,
        };
        config.create_journal().unwrap();
        let original = std::fs::read(&path).unwrap();
        let owner = config.spot_opening_owner().unwrap();
        assert_eq!(owner.environment(), crate::tbank::Environment::Production);
        let err = config.reconcile_opening_fills().await.unwrap_err();
        assert!(err.to_string().contains("journal already owned"));
        drop(owner);
        config.additional_instruments.push(config.instrument);
        let err = config.reconcile_opening_fills().await.unwrap_err();
        assert!(
            err.to_string()
                .contains("invalid production cash inventory")
        );
        config.additional_instruments.clear();
        config.reconciliation.max_operation_pages = 0;
        let err = config.reconcile_opening_fills().await.unwrap_err();
        assert!(
            err.to_string()
                .contains("invalid opening reconciliation budget")
        );
        assert_eq!(std::fs::read(path).unwrap(), original);
    }

    #[rstest]
    fn production_bond_routes_separate_order_scope_from_reconciliation_inventory() {
        let mut instruments = Vec::new();

        for symbol in ["FIRST.MOEX", "SECOND.MOEX", "RETAINED.MOEX", "SHARE.MOEX"] {
            let (mut verified, _) = if symbol == "SHARE.MOEX" {
                crate::orders::tests::fixture()
            } else {
                crate::orders::tests::bond_fixture()
            };
            verified.manifest.mapping.instrument = InstrumentId::from(symbol);
            verified.manifest.mapping.uid = symbol.into();
            verified.manifest.position_uid = format!("position-{symbol}");
            instruments.push(verified);
        }
        let inventory = instruments
            .iter()
            .map(|row| row.manifest.clone())
            .collect::<Vec<_>>();
        let first = inventory[0].mapping.instrument;
        let second = inventory[1].mapping.instrument;
        let retained = inventory[2].mapping.instrument;
        let share = inventory[3].mapping.instrument;
        let scope = [first, second, share];
        validate_production_scope(&inventory, "account", &scope, None).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bonds.jsonl");
        drop(OrderJournal::create_scoped(&path, "account", Some(first)).unwrap());
        let config = TBankReconciliationConfig {
            broker_account: "account".into(),
            token: "test-token".to_owned().into(),
            journal_path: path,
            timeout_secs: 1,
            max_operation_pages: 1,
            instruments,
        };
        let owner = SandboxOrderClient::reopen_production(
            &config.journal_path,
            "account",
            config.token.clone(),
            1,
            first,
            None,
        )
        .unwrap();
        let mut client =
            TBankReconciliationClient::from_owner(ClientId::from("BONDS"), &config, owner).unwrap();
        assert_eq!(client.reported_bond_instrument(), Some(first));
        client.production_order_scope = Some(HashSet::from(scope));
        assert_eq!(client.reported_bond_instruments(), vec![first, second]);
        assert_eq!(client.reported_bond_instrument(), None);
        assert!(client.reports_bond_settlement(second));
        assert!(client.reports_bond_settlement(retained));
        assert!(!client.reports_bond_settlement(share));
        client.instruments[1].source["instrument"]["floatingCouponFlag"] = serde_json::json!(true);
        client.instruments[1].source["instrument"]["indexedNominalFlag"] = serde_json::json!(false);
        assert_eq!(client.reported_bond_instruments(), vec![first]);
        assert!(client.reports_bond_settlement(second));
        let row = &mut client.instruments[1].source["instrument"];
        row["placementDate"] = serde_json::json!("2000-01-01T00:00:00Z");
        row["maturityDate"] = serde_json::json!("2100-01-01T00:00:00Z");
        assert_eq!(client.reported_bond_instruments(), vec![first, second]);
        client.instruments[1].source["instrument"]["indexedNominalFlag"] = serde_json::json!(true);
        assert_eq!(client.reported_bond_instruments(), vec![first]);
        assert!(!client.reports_bond_settlement(InstrumentId::from("UNKNOWN.MOEX")));
    }

    #[rstest]
    fn production_inventory_rejects_shared_position_even_outside_order_scope() {
        let listing = manifest();
        let scope = [listing.mapping.instrument];
        let mut other = listing.clone();
        other.class_code = "TQTF".into();
        other.mapping.instrument = InstrumentId::from("SBER-TQTF.MOEX");
        other.mapping.uid = "second".into();
        let mut inventory = [listing, other];
        let error = validate_production_scope(&inventory, "account", &scope, None).unwrap_err();
        assert!(error.to_string().contains("ambiguous position UID"));
        inventory[1].position_uid = "other-position".into();
        validate_production_scope(&inventory, "account", &scope, None).unwrap();
        inventory[1].mapping.uid = inventory[0].mapping.uid.clone();
        assert!(validate_production_scope(&inventory, "account", &scope, None).is_err());
    }

    #[rstest]
    fn production_scope_checks_account_inventory_and_profile_before_journal_access() {
        let listing = manifest();
        let id = listing.mapping.instrument;
        let inventory = [listing];
        let unknown = InstrumentId::from("OTHER.MOEX");
        validate_production_scope(&inventory, "account", &[id], None).unwrap();
        assert!(validate_production_scope(&inventory, "account", &[], None).is_err());
        assert!(validate_production_scope(&inventory, "account", &[id, id], None).is_err());
        assert!(validate_production_scope(&inventory, "account", &[unknown], None).is_err());
        let mut profile = ProductionCashRisk {
            broker_account: "account".to_owned(),
            strategy_id: StrategyId::from("TEST-001"),
            day_start_secs: 21 * 3600,
            opening_equity_rub_nanos: 1000,
            max_daily_loss_rub_nanos: 100,
            limits: [(
                id,
                CashPositionLimits {
                    max_order_units: 1,
                    max_position_units: 1,
                },
            )]
            .into(),
        };
        validate_production_scope(&inventory, "account", &[id], Some(&profile)).unwrap();
        for day in [
            0,
            75601,
            (u64::MAX / 1_000_000_000 / 86_400 + 1) * 86_400 + 75600,
        ] {
            let mut invalid = profile.clone();
            invalid.day_start_secs = day;
            assert!(
                validate_production_scope(&inventory, "account", &[id], Some(&invalid)).is_err()
            );
        }
        let mut external = profile.clone();
        external.strategy_id = StrategyId::from("EXTERNAL");
        assert!(validate_production_scope(&inventory, "account", &[id], Some(&external)).is_err());
        let mut delivery = inventory.clone();
        delivery[0].family = InstrumentFamily::Currency;
        validate_production_scope(&delivery, "account", &[id], None).unwrap();
        assert!(validate_production_scope(&delivery, "account", &[id], Some(&profile)).is_err());
        assert!(validate_production_scope(&inventory, "other", &[id], Some(&profile)).is_err());
        profile.limits.get_mut(&id).unwrap().max_order_units = 0;
        assert!(validate_production_scope(&inventory, "account", &[id], Some(&profile)).is_err());
    }

    fn cancellation_batch() -> BatchCancelOrders {
        let client = ClientId::from("TBANK");
        let strategy = StrategyId::from("TEST-001");
        let trader = TraderId::from("TRADER-001");
        let instrument = crate::orders::tests::prepared().instrument();
        let cancels = ["client", "second"].map(|id| {
            CancelOrder::new(
                trader,
                Some(client),
                strategy,
                instrument,
                ClientOrderId::from(id),
                None,
                UUID4::new(),
                20_u64.into(),
                None,
                None,
                None,
            )
        });
        BatchCancelOrders::new(
            trader,
            Some(client),
            strategy,
            instrument,
            cancels.to_vec(),
            UUID4::new(),
            20_u64.into(),
            None,
            None,
            None,
        )
    }

    #[rstest]
    fn disputed_sandbox_trade_publishes_only_status_and_unknown_fee_facts(
        #[values(false, true)] canceled: bool,
    ) {
        use nautilus_common::{
            cache::Cache,
            clock::VirtualClock,
            msgbus::{MessageBus, set_message_bus},
        };
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::{
            accounts::CashAccount,
            enums::{OrderType, TimeInForce},
            financial::ExactMoney,
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            reports::FillCommission,
            types::Money,
        };

        use crate::orders::{
            BrokerFillStage, BrokerOrderObservation, BrokerOrderStatus,
            tests::{fixture, prepared},
        };
        let intent = prepared();
        let (verified, _) = fixture();
        let account = AccountId::from("TBANK_SANDBOX-account");
        let lots = if canceled { 1 } else { 2 };
        let observation = BrokerOrderObservation {
            request_id: intent.request_id(),
            venue_order_id: "venue".into(),
            status: if canceled {
                BrokerOrderStatus::Cancelled
            } else {
                BrokerOrderStatus::Filled
            },
            lots_requested: 2,
            lots_executed: lots,
            actual_commission: Some(ExactMoney {
                currency: Currency::RUB(),
                amount_nanos: 7_830_500,
            }),
            stages: vec![BrokerFillStage {
                trade_id: "TRADE-1".into(),
                lots,
                price: ExactMoney {
                    currency: Currency::RUB(),
                    amount_nanos: 100_250_000_000,
                },
                execution_at: 14.into(),
            }],
            observed_at: 15.into(),
            order_date: Some(13.into()),
        };
        let report = crate::reports::order_report(account, &intent, &observation).unwrap();
        let batch = ExecutionFactBatch {
            client_id: ClientId::from("TBANK"),
            facts: crate::reports::execution_fill_facts(
                account,
                &intent,
                &observation,
                &observation.stages,
                &verified,
                None,
            )
            .unwrap(),
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        let mut bad = batch.clone();
        bad.facts[0].commission = FillCommission::Final(Money::zero(Currency::RUB()));
        assert!(publish_observed_trades(report.clone(), bad, true, &sender).is_err());
        assert!(rx.try_recv().is_err());
        publish_observed_trades(report, batch, true, &sender).unwrap();
        let ExecutionEvent::Report(ExecutionReport::Order(status)) = rx.try_recv().unwrap() else {
            panic!("expected broker order");
        };
        let ExecutionEvent::Report(ExecutionReport::Facts(received)) = rx.try_recv().unwrap()
        else {
            panic!("expected disputed trade facts");
        };
        assert_eq!(received.facts[0].commission, FillCommission::Unknown);
        assert!(rx.try_recv().is_err());

        set_message_bus(Rc::new(RefCell::new(MessageBus::default())));
        let mut cache = Cache::default();
        let currency = Currency::RUB();
        let cash = Money::from_decimal_exact(Decimal::from(10_000), currency).unwrap();
        let state = AccountState::new(
            account,
            AccountType::Cash,
            vec![AccountBalance::new(cash, Money::zero(currency), cash)],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(currency),
        );
        cache
            .add_account(CashAccount::new(state, false, false).into())
            .unwrap();
        cache
            .add_instrument(spot_instrument(&verified, currency, None).unwrap())
            .unwrap();
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(intent.instrument())
            .client_order_id(intent.client_order_id())
            .side(OrderSide::Buy)
            .time_in_force(TimeInForce::Day)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .build();
        cache
            .add_order(native.clone(), None, Some(received.client_id), false)
            .unwrap();
        cache
            .update_order(&TestOrderEventStubs::submitted(&native, account))
            .unwrap();
        let cache = Rc::new(RefCell::new(cache));
        let dir = tempfile::tempdir().unwrap();
        let config = TBankReconciliationConfig {
            broker_account: "account".into(),
            journal_path: dir.path().join("orders"),
            token: "test-token".to_owned().into(),
            timeout_secs: 1,
            max_operation_pages: 1,
            instruments: vec![verified],
        };
        let owner =
            SandboxOrderClient::create(&config.journal_path, "account", config.token.clone(), 1)
                .unwrap();
        let client =
            TBankReconciliationClient::from_owner(received.client_id, &config, owner).unwrap();
        let mut engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            cache.clone(),
            None,
        );
        engine.register_client(Box::new(client)).unwrap();
        engine.reconcile_order_status_report(&status);
        let current = || {
            cache
                .borrow()
                .try_order_owned(&intent.client_order_id())
                .unwrap()
        };
        assert_eq!(current().status(), OrderStatus::Accepted);

        for _ in 0..2 {
            engine.observe_execution_facts(&received).unwrap();
            let order = current();
            assert_eq!(
                order.status(),
                if canceled {
                    OrderStatus::PartiallyFilled
                } else {
                    OrderStatus::Filled
                }
            );
            assert_eq!(
                order.filled_qty(),
                Quantity::from(if canceled { 10 } else { 20 })
            );
            assert_eq!(order.trade_ids().len(), 1);
            let OrderEventAny::Filled(fill) = order.events_ref().last().unwrap() else {
                panic!("expected observed fill");
            };
            assert!(fill.commission.is_none());
        }
    }

    #[rstest]
    fn partial_report_requires_exact_prefix_before_acceptance_and_never_invents_fees() {
        use nautilus_model::{financial::ExactMoney, reports::FillCommission, types::Quantity};

        use crate::orders::{
            BrokerFillStage, BrokerOrderObservation, BrokerOrderStatus,
            tests::{fixture, prepared},
        };

        let intent = prepared();
        let account = AccountId::from("TBANK_SANDBOX-account");
        let (verified, _) = fixture();
        let observation = BrokerOrderObservation {
            request_id: intent.request_id(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: 2,
            lots_executed: 1,
            actual_commission: None,
            stages: vec![BrokerFillStage {
                trade_id: "TRADE-1".into(),
                lots: 1,
                price: ExactMoney {
                    currency: Currency::RUB(),
                    amount_nanos: 100_250_000_000,
                },
                execution_at: 14.into(),
            }],
            observed_at: 15.into(),
            order_date: Some(13.into()),
        };
        let report = crate::reports::order_report(account, &intent, &observation).unwrap();
        let facts = crate::reports::execution_fill_facts(
            account,
            &intent,
            &observation,
            &observation.stages,
            &verified,
            None,
        )
        .unwrap();
        let batch = ExecutionFactBatch {
            client_id: ClientId::from("TBANK"),
            facts,
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        let mut bad = batch.clone();
        bad.facts[0].last_qty = Quantity::from(1);
        assert!(publish_partial(report.clone(), bad, true, &sender).is_err());
        assert!(rx.try_recv().is_err());
        publish_partial(report.clone(), batch.clone(), true, &sender).unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Report(ExecutionReport::Order(_))
        ));
        let ExecutionEvent::Report(ExecutionReport::Facts(received)) = rx.try_recv().unwrap()
        else {
            panic!("expected broker fill facts");
        };
        assert_eq!(received.facts[0].commission, FillCommission::Unknown);
        publish_partial(report, batch, false, &sender).unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Report(ExecutionReport::Facts(_))
        ));
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    fn cancelled_partial_reports_only_verified_trades_until_fees_arrive(
        #[values(false, true)] production: bool,
        #[values(false, true)] sparse: bool,
    ) {
        use nautilus_model::{events::OrderFilled, financial::ExactMoney, reports::FillCommission};

        use crate::{
            orders::{BrokerFillStage, BrokerOrderStatus},
            recovery::tests::{reopen_working, working_journal, working_pair},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = working_journal(&path, production);
        let pair = working_pair(&mut journal, true);
        let (id, cached) = &pair.snapshots[0];
        let verified = &pair.instruments[0];
        let client = ClientId::from("TBANK");
        journal.admit_cancel(UUID4::new(), *id, 14.into()).unwrap();
        let mut obs = journal.latest(*id).unwrap().clone();
        obs.status = BrokerOrderStatus::Cancelled;
        obs.observed_at = 17.into();
        obs.lots_executed = 1;
        if !sparse {
            obs.stages.push(BrokerFillStage {
                trade_id: "TRADE-CANCEL".into(),
                lots: 1,
                price: ExactMoney {
                    currency: Currency::RUB(),
                    amount_nanos: 100_250_000_000,
                },
                execution_at: 15.into(),
            });
        }
        journal.observe(obs.clone()).unwrap();
        drop(journal);

        let owner = reopen_working(&path, production, cached.strategy_id(), 2);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        let publish = |order: Option<&OrderAny>| {
            publish_cancel_facts_before_fee(
                &owner,
                *id,
                verified,
                client,
                order.map(|native| (native, cached.trader_id())),
                &sender,
            )
        };
        assert!(publish(Some(&pair.snapshots[1].1)).is_err());
        assert!(rx.try_recv().is_err());

        for snapshot in [None, Some(cached)] {
            if sparse {
                assert!(publish(snapshot).is_err());
            } else {
                assert!(publish(snapshot).unwrap());
                let ExecutionEvent::Report(ExecutionReport::Facts(batch)) = rx.try_recv().unwrap()
                else {
                    panic!("expected only retained trade facts");
                };
                assert_eq!(batch.client_id, client);
                assert_eq!(batch.facts.len(), 1);
                let trade = &batch.facts[0];
                assert_eq!(trade.client_order_id, Some(cached.client_order_id()));
                assert_eq!(trade.trade_id.as_str(), "TRADE-CANCEL");
                assert_eq!(trade.last_qty, Quantity::from(10));
                assert_eq!(trade.last_px, Price::from("100.25"));
                assert_eq!(trade.commission, FillCommission::Unknown);

                let mut applied = cached.clone();
                let fill = OrderFilled::new(
                    cached.trader_id(),
                    cached.strategy_id(),
                    trade.instrument_id,
                    cached.client_order_id(),
                    trade.venue_order_id,
                    trade.account_id,
                    trade.trade_id,
                    trade.order_side,
                    cached.order_type(),
                    trade.last_qty,
                    trade.last_px,
                    Currency::RUB(),
                    trade.liquidity_side,
                    UUID4::new(),
                    trade.ts_event,
                    trade.ts_init,
                    true,
                    None,
                    None,
                    None,
                    None,
                );
                applied.apply(OrderEventAny::Filled(fill)).unwrap();
                assert!(publish(Some(&applied)).unwrap());
                assert!(
                    publish_cancel_facts_before_fee(
                        &owner,
                        *id,
                        verified,
                        client,
                        Some((cached, TraderId::from("OTHER-001"))),
                        &sender,
                    )
                    .is_err()
                );
            }
            assert!(rx.try_recv().is_err());
        }
        assert!(owner.journal().matched_costs(*id).is_none());
        drop(owner);

        // Even a reported zero must pass the normal terminal cost checks.
        let mut journal = OrderJournal::reopen_scoped(
            &path,
            "account",
            production.then_some(cached.instrument_id()),
        )
        .unwrap();
        obs.actual_commission = Some(ExactMoney {
            currency: Currency::RUB(),
            amount_nanos: 0,
        });
        obs.observed_at = 18.into();
        journal.observe(obs).unwrap();
        drop(journal);
        let owner = reopen_working(&path, production, cached.strategy_id(), 2);
        assert!(
            !publish_cancel_facts_before_fee(
                &owner,
                *id,
                verified,
                client,
                Some((cached, cached.trader_id())),
                &sender
            )
            .unwrap()
        );
        assert!(rx.try_recv().is_err());
    }

    #[rstest]
    fn cancel_all_only_selects_owned_account_strategy_client_and_side() {
        use nautilus_common::cache::Cache;
        use nautilus_model::{
            orders::{builder::OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Price, Quantity},
        };

        let client = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_SANDBOX-a");
        let trader = TraderId::from("TESTER-001");
        let strategy = StrategyId::from("TEST-001");
        let instrument = InstrumentId::from("SBER-TQBR.MOEX");
        let mut cache = Cache::default();

        for (id, route, owner, algo, side) in [
            ("B", client, account, strategy, OrderSide::Buy),
            ("A", client, account, strategy, OrderSide::Buy),
            (
                "C",
                ClientId::from("OTHER"),
                account,
                strategy,
                OrderSide::Buy,
            ),
            (
                "D",
                client,
                AccountId::from("TBANK_SANDBOX-b"),
                strategy,
                OrderSide::Buy,
            ),
            (
                "E",
                client,
                account,
                StrategyId::from("OTHER-001"),
                OrderSide::Buy,
            ),
            ("F", client, account, strategy, OrderSide::Sell),
        ] {
            let mut order = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(trader)
                .strategy_id(algo)
                .instrument_id(instrument)
                .client_order_id(ClientOrderId::from(id))
                .side(side)
                .quantity(Quantity::from(10))
                .price(Price::from("100.00"))
                .build();
            order
                .apply(TestOrderEventStubs::submitted(&order, owner))
                .unwrap();
            cache.add_order(order, None, Some(route), false).unwrap();
        }
        let view = CacheView::new(Rc::new(RefCell::new(cache)));
        let cmd = CancelAllOrders::new(
            trader,
            Some(client),
            strategy,
            instrument,
            Some(OrderSide::Buy),
            UUID4::new(),
            u64::MAX.into(),
            None,
            None,
            None,
        );
        let mut targets = cancel_all_targets(&view, client, account, &cmd).unwrap();
        assert_eq!(
            targets
                .iter()
                .map(|order| order.client_order_id.as_str())
                .collect::<Vec<_>>(),
            ["A", "B"]
        );
        validate_cancel_targets(&view, client, account, trader, instrument, &targets).unwrap();
        targets[1].venue_order_id = Some(VenueOrderId::from("wrong"));
        assert!(
            validate_cancel_targets(&view, client, account, trader, instrument, &targets).is_err()
        );
    }

    #[rstest]
    fn cash_cancel_reservations_are_bounded_and_atomic() {
        let slots = CashCancellations::default();
        let batch = cancellation_batch();
        let commands: Vec<_> = (0..=crate::automatic_recovery::MAX_PENDING_ORDERS)
            .map(|index| {
                let mut cmd = batch.cancels[0].clone();
                cmd.client_order_id = ClientOrderId::from(format!("C-{index}").as_str());
                cmd.command_id = UUID4::new();
                cmd
            })
            .collect();
        let first = slots.reserve(&commands[1..2]).unwrap();
        assert!(slots.reserve(&commands[..2]).is_err());
        let next = slots.reserve(&commands[..1]).unwrap();
        drop(first);
        let rest = slots.reserve(&commands[1..commands.len() - 1]).unwrap();
        assert!(slots.reserve(&commands[commands.len() - 1..]).is_err());
        drop(next);
        let last = slots.reserve(&commands[commands.len() - 1..]).unwrap();
        drop((rest, last));
        assert!(slots.reserve(&commands).is_err());
        assert!(
            slots
                .reserve(&[commands[0].clone(), commands[0].clone()])
                .is_err()
        );
        assert!(slots.reserve(&commands[..2]).is_ok());
    }

    #[tokio::test]
    async fn cash_cancel_all_accepts_distinct_commands_while_the_owner_is_busy() {
        use nautilus_common::{
            cache::Cache, clock::VirtualClock, live::runner::set_exec_event_sender,
        };
        use nautilus_model::{
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Price, Quantity},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        drop(OrderJournal::create(&path, "account").unwrap());
        let (verified, terms) = crate::orders::tests::fixture();
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".to_string(),
                token: "test-token".to_owned().into(),
                journal_path: path,
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified],
            },
            terms: vec![terms],
            max_age_ns: 100,
        };
        let batch = cancellation_batch();
        let client_id = batch.client_id.unwrap();
        let account = AccountId::from("TBANK_SANDBOX-account");
        let mut cache = Cache::default();
        let mut commands = Vec::new();

        for id in ["A", "B", "C", "D"] {
            let mut cmd = batch.cancels[0].clone();
            cmd.command_id = UUID4::new();
            cmd.client_order_id = ClientOrderId::from(id);
            let mut order = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(cmd.trader_id)
                .strategy_id(cmd.strategy_id)
                .instrument_id(cmd.instrument_id)
                .client_order_id(cmd.client_order_id)
                .side(OrderSide::Buy)
                .quantity(Quantity::from(20))
                .price(Price::from("100.25"))
                .build();
            order
                .apply(TestOrderEventStubs::submitted(&order, account))
                .unwrap();
            cache
                .add_order(order, None, Some(client_id), false)
                .unwrap();
            commands.push(cmd);
        }
        let mut client = TBankReconciliationClient::new(client_id, &config.reconciliation)
            .unwrap()
            .with_sandbox(
                &config,
                batch.trader_id,
                CacheView::new(Rc::new(RefCell::new(cache))),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .unwrap();
        client.connected = true;
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        set_exec_event_sender(tx);
        let guard = client.owner().unwrap().lock().await;
        for cmd in &commands {
            client.cancel_order(cmd.clone()).unwrap();
        }
        let mut duplicate = commands[0].clone();
        duplicate.command_id = UUID4::new();
        assert!(client.cancel_order(duplicate).is_err());
        assert_eq!(client.tasks.len(), commands.len());
        client.tasks.abort();
        drop(guard);
        client
            .tasks
            .finish_shutdown(Duration::from_secs(2), Duration::from_secs(2))
            .await
            .unwrap();
        assert!(client.cancellations.reserve(&commands).is_ok());
    }

    #[rstest]
    fn cancellation_batch_rejects_mixed_authority_and_duplicate_targets() {
        let mut batch = cancellation_batch();
        let client = batch.client_id.unwrap();
        validate_cancel_batch(&batch, client).unwrap();
        assert!(validate_cancel_batch(&batch, ClientId::from("OTHER")).is_err());
        let original = batch.cancels[1].clone();
        batch.cancels[1].strategy_id = "OTHER-002".into();
        assert!(validate_cancel_batch(&batch, client).is_err());
        batch.cancels[1] = original.clone();
        batch.cancels[1].instrument_id = "UNRELATED.MOEX".into();
        assert!(validate_cancel_batch(&batch, client).is_err());
        batch.cancels[1] = original.clone();
        batch.cancels[1].client_order_id = batch.cancels[0].client_order_id;
        assert!(validate_cancel_batch(&batch, client).is_err());
        batch.cancels[1] = original.clone();
        batch.cancels[1].command_id = batch.cancels[0].command_id;
        assert!(validate_cancel_batch(&batch, client).is_err());
        batch.cancels[1] = original;
        for child in &mut batch.cancels {
            child.venue_order_id = Some(VenueOrderId::from("same"));
        }
        assert!(validate_cancel_batch(&batch, client).is_err());
        batch.cancels.clear();
        assert!(validate_cancel_batch(&batch, client).is_err());
    }

    #[rstest]
    fn cancellation_batch_checks_retained_command_ids_before_dispatch() {
        use crate::orders::{
            BrokerOrderObservation, BrokerOrderStatus, OrderInstruction, PreparedOrder,
            tests::{fixture, prepared},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let mut batch = cancellation_batch();
        let first = prepared();
        let target = first.request_id();
        journal.admit_submit(first).unwrap();
        journal
            .observe(BrokerOrderObservation {
                request_id: target,
                venue_order_id: "V0".into(),
                status: BrokerOrderStatus::New,
                lots_requested: 2,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 13.into(),
                order_date: Some(12.into()),
            })
            .unwrap();
        let (verified, terms) = fixture();
        let second = UUID4::new();
        journal
            .admit_submit(
                PreparedOrder::prepare(
                    "account",
                    second,
                    batch.cancels[1].client_order_id,
                    &verified,
                    &terms,
                    OrderSide::Buy,
                    OrderInstruction::LimitDay,
                    Decimal::from(20),
                    Some(Decimal::new(10025, 2)),
                    11.into(),
                    5,
                )
                .unwrap(),
            )
            .unwrap();
        let retained = batch.cancels[0].command_id;
        journal.admit_cancel(retained, target, 20.into()).unwrap();
        drop(journal);

        let owner = SandboxOrderClient::reopen(&path, "account", "test-token".to_owned().into(), 1)
            .unwrap();
        let original = std::fs::read(&path).unwrap();
        let plan = TBankReconciliationClient::cancel_plan;
        assert_eq!(
            plan(&owner, batch.cancels.clone()).unwrap(),
            vec![(retained, target), (batch.cancels[1].command_id, second)]
        );
        batch.cancels[0].command_id = UUID4::new();
        batch.cancels[1].command_id = batch.cancels[0].command_id;
        assert!(plan(&owner, batch.cancels.clone()).is_err());
        for conflict in [target, second, retained] {
            batch.cancels[1].command_id = conflict;
            assert!(validate_cancel_batch(&batch, batch.client_id.unwrap()).is_ok());
            assert!(plan(&owner, batch.cancels.clone()).is_err());
        }
        // The first leg is fresh, but the second reuses a submission UUID.
        batch.cancels.swap(0, 1);
        batch.cancels[0].command_id = UUID4::new();
        batch.cancels[1].command_id = second;
        validate_cancel_batch(&batch, batch.client_id.unwrap()).unwrap();
        assert!(plan(&owner, batch.cancels).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    #[rstest]
    fn cancellation_requires_every_target_in_reopened_journal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let order = crate::orders::tests::prepared();
        let request = order.request_id();
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order).unwrap();
        drop(journal);
        let owner = SandboxOrderClient::reopen(&path, "account", "test-token".to_owned().into(), 1)
            .unwrap();
        let original = std::fs::read(&path).unwrap();
        let mut batch = cancellation_batch();
        assert!(TBankReconciliationClient::cancel_plan(&owner, batch.cancels.clone()).is_err());
        batch.cancels.pop();
        let command = batch.cancels[0].command_id;
        assert_eq!(
            TBankReconciliationClient::cancel_plan(&owner, batch.cancels.clone()).unwrap(),
            vec![(command, request)]
        );
        batch.cancels[0].venue_order_id = Some(VenueOrderId::from("unknown"));
        assert!(TBankReconciliationClient::cancel_plan(&owner, batch.cancels).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    fn verify_opening_order_windows(
        history: &ReconciledSpotHistory,
        expected: &FillReport,
        instruments: &[VerifiedInstrument],
        cmd: &GenerateFillReports,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opening-orders.jsonl");
        let mut journal = OrderJournal::create(&path, &history.account).unwrap();
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        let mut credited = history.clone();
        credited.as_of = (history.as_of.as_u64() + 10).into();
        credited.cash_nanos += 100_000_000;
        credited.bond_coupons.push(
            serde_json::from_value(json!({
                "operation_id":"coupon","instrument_id":"SU26238RMFS4-TQOB.MOEX",
                "at":credited.as_of,"amount_nanos":100_000_000
            }))
            .unwrap(),
        );
        journal.retain_rest_spot_baseline(credited.clone()).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, &history.account).unwrap();
        assert_eq!(journal.rest_spot_baseline().unwrap().as_of, credited.as_of);
        let reports = journal
            .retained_fill_reports_with_opening(cmd, instruments)
            .unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].ts_init, history.as_of);
        assert_eq!(reports[0].ts_event, expected.ts_event);
        let mut batch = GenerateOrderStatusReports::new(
            UUID4::new(),
            history.as_of,
            false,
            Some(expected.instrument_id),
            Some(history.as_of),
            Some(history.as_of),
            None,
            None,
            None,
        );
        let (at, selected) = journal.opening_order_scope(&batch).unwrap();
        assert_eq!(at, history.as_of);
        assert_eq!(selected, HashSet::from(["operation"]));
        batch.instrument_id = Some(InstrumentId::from("OTHER.MOEX"));
        assert!(journal.opening_order_scope(&batch).unwrap().1.is_empty());
        batch.instrument_id = None;
        batch.start = None;
        batch.end = Some((history.as_of.as_u64() - 1).into());
        assert!(journal.opening_order_scope(&batch).unwrap().1.is_empty());
        batch.end = None;
        batch.open_only = true;
        assert!(journal.opening_order_scope(&batch).is_err());
    }

    fn verify_opening_fill_queries(
        history: &ReconciledSpotHistory,
        instruments: &[VerifiedInstrument],
        cmd: &GenerateFillReports,
        expected: &FillReport,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let broker_account = &history.account;
        let offline = dir.path().join("opening.jsonl");
        let mut journal = OrderJournal::create(&offline, broker_account).unwrap();
        assert!(
            journal
                .retained_fill_reports_with_opening(cmd, instruments)
                .is_err()
        );
        let mut invalid_history = history.clone();
        let mut duplicate = history.executions[0].clone();
        duplicate.operation_id = "other".to_string();
        invalid_history.executions.push(duplicate);
        invalid_history
            .orders
            .insert("other".to_string(), history.orders["operation"].clone());
        assert!(
            journal
                .retain_rest_spot_baseline(invalid_history.clone())
                .is_err()
        );
        let other = invalid_history.orders.get_mut("other").unwrap();
        other.venue_order_id = VenueOrderId::from("other");
        other.request_id = "other-request".to_string();
        assert!(journal.retain_rest_spot_baseline(invalid_history).is_err());
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&offline, broker_account).unwrap();
        assert!(journal.retained_fill_reports(cmd).unwrap().is_empty());
        let read = |cmd: &GenerateFillReports| {
            journal.retained_fill_reports_with_opening(cmd, instruments)
        };
        let rows = read(cmd).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].trade_id, expected.trade_id);
        assert_eq!(rows[0].commission, expected.commission);
        assert_eq!(rows[0].client_order_id, expected.client_order_id);
        assert!(
            journal
                .retained_fill_reports_with_opening(cmd, &[])
                .is_err()
        );
        let mut order_query = GenerateOrderStatusReport::new(
            UUID4::new(),
            cmd.ts_init,
            Some(expected.instrument_id),
            expected.client_order_id,
            Some(expected.venue_order_id),
            None,
            None,
            None,
        );
        let (execution, order) = journal.opening_order(&order_query).unwrap().unwrap();
        assert_eq!(execution.instrument_id, expected.instrument_id);
        assert_eq!(order.venue_order_id, expected.venue_order_id);
        order_query.venue_order_id = None;
        assert!(journal.opening_order(&order_query).unwrap().is_some());
        order_query.venue_order_id = Some(VenueOrderId::from("unknown"));
        assert!(journal.opening_order(&order_query).is_err());
        order_query.client_order_id = None;
        assert!(journal.opening_order(&order_query).unwrap().is_none());
        order_query.venue_order_id = Some(expected.venue_order_id);
        order_query.instrument_id = Some(InstrumentId::from("OTHER.MOEX"));
        assert!(journal.opening_order(&order_query).is_err());

        let mut selected = cmd.clone();
        selected.start = Some(20.into());
        selected.end = Some(20.into());
        selected.venue_order_id = Some(VenueOrderId::from("order"));
        assert!(journal.opening_fill_query(&selected).unwrap());
        assert_eq!(read(&selected).unwrap().len(), 1);
        assert!(journal.retained_fill_reports(&selected).is_err());
        selected.start = Some(21.into());
        selected.end = None;
        assert!(read(&selected).unwrap().is_empty());
        selected.instrument_id = Some(InstrumentId::from("OTHER.MOEX"));
        assert!(journal.opening_fill_query(&selected).is_err());
        selected.instrument_id = None;
        selected.venue_order_id = Some(VenueOrderId::from("unknown"));
        assert!(read(&selected).is_err());

        let production = dir.path().join("production.jsonl");
        let anchor = Some(expected.instrument_id);
        let mut journal = OrderJournal::create_scoped(&production, broker_account, anchor).unwrap();
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        drop(journal);
        let read_production = |scope| {
            OrderJournal::read_fill_reports_with_opening(
                &production,
                broker_account,
                scope,
                cmd,
                instruments,
            )
        };
        assert!(read_production(None).is_err());
        let rows = read_production(anchor).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].account_id,
            AccountId::from("TBANK_PRODUCTION-test-account")
        );
        assert_eq!(rows[0].trade_id, expected.trade_id);
        assert_eq!(rows[0].commission, expected.commission);
    }

    #[rstest]
    #[case("share", "SBER-TQBR.MOEX", "SBER")]
    #[case("fund", "SBMX-TQBR.MOEX", "SBMX")]
    fn stages_spot_position_at_startup(
        #[case] family: &str,
        #[case] symbol: &str,
        #[case] ticker: &str,
    ) {
        let instrument_id = InstrumentId::from(symbol);
        let at = 30_u64.into();
        let broker_account = "test-account";
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        drop(OrderJournal::create(&path, broker_account).unwrap());
        let client = TBankReconciliationClient::new(
            ClientId::from("TBANK"),
            &TBankReconciliationConfig {
                broker_account: broker_account.to_owned(),
                token: "test-token".to_owned().into(),
                journal_path: path,
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![VerifiedInstrument {
                    manifest: serde_json::from_value(json!({
                        "mapping": {
                            "instrument": symbol, "uid": "uid",
                            "lot_size": 5, "price_precision": 2, "size_precision": 0
                        },
                        "family": family, "position_uid": "position",
                        "ticker": ticker, "class_code": "TQBR", "exchange": "MOEX"
                    }))
                    .unwrap(),
                    terms_id: "terms".to_owned(),
                    min_price_increment: Decimal::new(1, 2),
                    observed_at: at,
                    api_trade_available: true,
                    buy_available: true,
                    sell_available: true,
                    source: serde_json::Value::Null,
                }],
            },
        )
        .unwrap();
        let history = ReconciledSpotHistory {
            contract_postings: None,
            bond_principal: vec![],
            bond_coupons: vec![],
            dividends: vec![],
            transfers: None,
            account: broker_account.to_owned(),
            opened_at: 1_u64.into(),
            as_of: at,
            cash_nanos: 100_000_000_000,
            positions: HashMap::from([(instrument_id, Decimal::from(5))]),
            executions: vec![HistoricalSpotExecution {
                opening: None,
                contract: None,
                bond_cash: None,
                operation_id: "operation".to_owned(),
                instrument_id,
                side: OrderSide::Buy,
                commission_nanos: 125_000_000,
                trades: vec![HistoricalSpotTrade {
                    id: "trade".into(),
                    at: 20_u64.into(),
                    units: 5,
                    price_nanos: 10_000_000_000,
                }],
            }],
            orders: HashMap::from([(
                "operation".to_owned(),
                HistoricalSpotOrder {
                    venue_order_id: "order".into(),
                    request_id: "request".to_owned(),
                    order_type: OrderType::Limit,
                    placed_at: 10_u64.into(),
                },
            )]),
        };
        let currency = Currency::from("RUB");
        let total = Money::from_decimal_exact(Decimal::from(100), currency).unwrap();
        let locked = Money::from_decimal_exact(Decimal::ZERO, currency).unwrap();
        let balance = AccountBalance::new(total, locked, total);
        let startup = client
            .stage_opening_account(TraderId::from("TEST-001"), &history, balance, at, None)
            .unwrap();

        let opening = history
            .opening_execution_facts(client.account, &client.instruments)
            .unwrap();
        let cmd = GenerateFillReports::new(
            UUID4::new(),
            at,
            Some(instrument_id),
            None,
            None,
            Some(at),
            None,
            None,
            None,
        );
        let fills = crate::reports::selected_fills(&cmd, client.account, opening).unwrap();
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].trade_id.as_str(), "trade");
        assert_eq!(
            fills[0].last_qty.as_decimal(),
            startup.positions[0].signed_qty
        );
        assert_eq!(fills[0].commission, startup.positions[0].commissions()[0]);
        assert_eq!(fills[0].ts_event, UnixNanos::from(20_u64));
        assert!(
            history
                .opening_execution_facts(
                    AccountId::from("TBANK_SANDBOX-other"),
                    &client.instruments
                )
                .is_err()
        );
        verify_opening_order_windows(&history, &fills[0], &client.instruments, &cmd);
        verify_opening_fill_queries(&history, &client.instruments, &cmd, &fills[0]);
        let mut invalid = cmd;
        invalid.start = Some(31_u64.into());
        assert!(crate::reports::validate_fill_query(&invalid, &client.instruments).is_err());
        let mut positions = GeneratePositionStatusReports::new(
            UUID4::new(),
            at,
            Some(instrument_id),
            None,
            None,
            None,
            None,
            None,
        );
        crate::reports::validate_position_query(&positions, &client.instruments).unwrap();
        positions.end = Some(at);
        assert!(crate::reports::validate_position_query(&positions, &client.instruments).is_err());
        positions.end = None;
        positions.instrument_id = Some(InstrumentId::from("OTHER.MOEX"));
        assert!(crate::reports::validate_position_query(&positions, &client.instruments).is_err());
        assert_eq!(startup.instruments.len(), 1);
        assert_eq!(startup.instruments[0].id(), instrument_id);
        assert_eq!(
            startup.instruments[0].lot_size().unwrap().as_decimal(),
            Decimal::from(5)
        );
        assert_eq!(startup.positions.len(), 1);
        assert_eq!(startup.positions[0].signed_qty, Decimal::from(5));
        assert_eq!(
            startup.positions[0].commissions()[0].as_decimal(),
            Decimal::new(125, 3)
        );
    }
}

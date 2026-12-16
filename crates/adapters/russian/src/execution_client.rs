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
    cache::{CacheView, OrderReleaseCheck},
    clients::{ExecutionClient, ExecutionStartupAccount, RetainedExecutionRecovery},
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
    events::{AccountState, OrderDenied, OrderEventAny, OrderSubmitted, OrderUpdated},
    financial::{DatedTerms, TermsBook},
    identifiers::{AccountId, ClientId, InstrumentId, TraderId, Venue},
    instruments::bond::BondOrderEconomics,
    orders::{Order, OrderAny},
    reports::{
        ExecutionFeeCorrectionDraft, ExecutionFillFact, ExecutionMassStatus, FillReport,
        OrderStatusReport, PositionStatusReport,
    },
    types::{AccountBalance, MarginBalance, Price, Quantity},
};
use rust_decimal::Decimal;

use crate::{
    command_outcomes::{CommandScope, Dispatch, Dispatches, Request, modification_denial},
    execution::SandboxOrderClient,
    financial_stream::MissingInitialSnapshot,
    live_instruments::spot_instrument,
    order_journal::{FinancialSource, OrderJournal},
    production_risk::ProductionCashRisk,
    provider::{InstrumentFamily, InstrumentManifest, VerifiedInstrument},
    recovery::WorkingAction,
};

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
    let batch = ExecutionFactBatch { client_id, facts };
    batch.validate()?;
    sender
        .send(ExecutionEvent::Report(ExecutionReport::Facts(Box::new(
            batch,
        ))))
        .map_err(|_| anyhow::anyhow!("execution fact receiver closed"))?;
    Ok(())
}

// A fresh submission needs the broker's acceptance before the authoritative
// partial trades. Never move a pending cancellation back to an active state.
pub(crate) fn publish_partial(
    report: OrderStatusReport,
    batch: ExecutionFactBatch,
    needs_acceptance: bool,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<()> {
    batch.validate()?;
    anyhow::ensure!(
        report.order_status == OrderStatus::PartiallyFilled,
        "expected partial broker order"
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
        let event = OrderEventAny::Updated(OrderUpdated::new(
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
        ));
        projected.apply(event.clone())?;
        crate::recovery::verify_order_report_identity(&projected, cached.trader_id(), &next)?;
        updates.push(event);
    }
    Ok(updates)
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

pub(crate) fn single_modification(cmd: &BatchModifyOrders) -> anyhow::Result<&ModifyOrder> {
    let [change] = cmd.modifies.as_slice() else {
        anyhow::bail!("T-Bank replacement requires one working order");
    };
    anyhow::ensure!(
        cmd.trader_id == change.trader_id
            && cmd.strategy_id == change.strategy_id
            && cmd.instrument_id == change.instrument_id
            && cmd.client_id == change.client_id
            && cmd.command_id != change.command_id
            && cmd.ts_init == change.ts_init
            && cmd.params.is_none(),
        "invalid T-Bank replacement envelope"
    );
    Ok(change)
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

/// Native T-Bank client. The reconciliation factory only permits reads.
/// Execution factories additionally bind a trader, cache and verified instruments.
#[derive(Debug)]
pub struct TBankReconciliationClient {
    id: ClientId,
    account: AccountId,
    inner: Arc<tokio::sync::Mutex<SandboxOrderClient>>,
    tasks: Rc<TaskGroup>,
    submission: RefCell<Weak<SubmitOrder>>,
    dispatches: Dispatches,
    private_tasks: TaskGroup,
    private_health: Rc<RefCell<crate::private_supervisor::PrivateHealth>>,
    financial_source: Option<FinancialSource>,
    opening_account: Option<ExecutionStartupAccount>,
    instruments: Vec<VerifiedInstrument>,
    max_pages: usize,
    observation_budget_ns: u64,
    connected: bool,
    interrupted_releases: crate::recovery::InterruptedReleases,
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
) -> anyhow::Result<()> {
    let cache = view.try_borrow()?;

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
    }
    Ok(())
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
            inner: Arc::new(tokio::sync::Mutex::new(inner)),
            tasks: Rc::new(TaskGroup::new()),
            submission: RefCell::default(),
            dispatches: Dispatches::default(),
            private_tasks: TaskGroup::new(),
            private_health: Rc::default(),
            financial_source: None,
            opening_account: None,
            instruments: config.instruments.clone(),
            max_pages: config.max_operation_pages,
            observation_budget_ns: config.timeout_secs.saturating_mul(1_000_000_000),
            connected: false,
            interrupted_releases: crate::recovery::InterruptedReleases::default(),
            sandbox: None,
            production_order_scope,
            recovery_timer: None,
            startup_verified: Arc::default(),
            recovery_cash_cut: Arc::default(),
        })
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

    fn publish_production_instruments(
        &self,
        mode: &SandboxMode,
        journal: &crate::order_journal::OrderJournal,
    ) -> anyhow::Result<()> {
        use nautilus_common::{live::runner::try_get_data_event_sender, messages::DataEvent};
        use nautilus_model::{data::Data, instruments::Instrument, types::Currency};

        let Some(scope) = &self.production_order_scope else {
            return Ok(());
        };
        let cache = mode.cache.try_borrow()?;
        let sender = try_get_data_event_sender().context("instrument data sender unavailable")?;

        for verified in &self.instruments {
            let id = verified.manifest.mapping.instrument;
            if !scope.contains(&id) && !journal.production_scope().contains(&id) {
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
                    "cached production spot instrument {id} conflicts with the broker definition"
                );
            } else {
                sender
                    .send(DataEvent::Data(Data::Instrument(Box::new(definition))))
                    .map_err(|_| anyhow::anyhow!("instrument data receiver closed"))?;
            }
        }
        Ok(())
    }

    fn has_production_bonds(&self) -> bool {
        self.production_order_scope.is_some()
            && self
                .instruments
                .iter()
                .any(|issue| issue.manifest.family == InstrumentFamily::Bond)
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
                    && targets.insert(id),
                "duplicate or mismatched journal target"
            );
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
            owner: &self.inner,
            tasks: &self.tasks,
            dispatches: &self.dispatches,
        })
    }

    fn cancel_commands(&self, commands: &[CancelOrder]) -> anyhow::Result<()> {
        self.command_scope()?
            .run(commands.iter().map(Request::from), |dispatch| {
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
        anyhow::ensure!(self.tasks.len() < 2, "T-Bank command lane is full");
        let verified = self
            .instruments
            .iter()
            .find(|v| v.manifest.mapping.instrument == first.instrument_id)
            .context("missing cancel instrument")?
            .clone();
        validate_cancel_targets(
            &mode.cache,
            self.id,
            self.account,
            mode.trader,
            first.instrument_id,
            &commands,
        )?;
        let sender = try_get_exec_event_sender().context("execution event sender unavailable")?;
        let inner = Arc::clone(&self.inner);
        let account = self.account;
        let source_client = self.id;
        let pages = self.max_pages;
        let cancel = self.tasks.cancellation_token();

        self.tasks.spawn(async move {
            let work = async {
                let mut owner = inner.lock().await;
                let plan = dispatch.admit_cancels(&owner, commands, &sender).await?;

                for (command_id, id) in plan {
                    let result = async {
                        if let Err(e) = dispatch.cancel(&mut owner, command_id, id, &sender).await {
                            log::warn!("T-Bank cancellation needs reconciliation: {e:#}");
                        }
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
                        let fills = owner
                            .fills_for_observation(account, id, &obs, &verified, pages)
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
        Ok(())
    }

    fn schedule_modification(&self, cmd: ModifyOrder, dispatch: Dispatch) -> anyhow::Result<()> {
        self.ready()?;
        anyhow::ensure!(
            self.production_order_scope
                .as_ref()
                .is_none_or(|scope| scope.contains(&cmd.instrument_id)),
            "production replacement falls outside the configured instrument scope"
        );
        let mode = self
            .sandbox
            .as_ref()
            .context("read-only reconciliation mode")?;
        anyhow::ensure!(
            cmd.trader_id == mode.trader
                && cmd.client_id.is_none_or(|id| id == self.id)
                && cmd.trigger_price.is_none()
                && cmd.params.is_none(),
            "unsupported replacement routing"
        );
        anyhow::ensure!(
            self.startup_verified.load(Ordering::Acquire) && self.tasks.len() < 2,
            "replacement startup or command lane unavailable"
        );
        let (cached, positions, group) = {
            let cache = mode.cache.try_borrow()?;
            self.interrupted_releases
                .require_clear(&cache, self.account)?;
            let order = cache.try_order_owned(&cmd.client_order_id)?;
            anyhow::ensure!(
                order.trader_id() == cmd.trader_id
                    && order.strategy_id() == cmd.strategy_id
                    && order.instrument_id() == cmd.instrument_id
                    && order.account_id() == Some(self.account)
                    && cache.client_id(&cmd.client_order_id) == Some(&self.id)
                    && order.venue_order_id() == cmd.venue_order_id
                    && order.filled_qty().is_zero()
                    && matches!(
                        order.status(),
                        OrderStatus::Accepted | OrderStatus::PendingUpdate
                    ),
                "replacement scope differs from native order"
            );

            if order.contingency_type() == Some(ContingencyType::Oto) {
                let owner = self
                    .inner
                    .try_lock()
                    .context("bracket recovery in progress")?;
                crate::bracket::verify_bracket_amendment(
                    owner.journal(),
                    &order,
                    &cache,
                    self.id,
                    self.account,
                )?;
            }

            if order.is_sell()
                && let Some(quantity) = cmd.quantity
                && quantity > order.quantity()
                && let Some(position_id) = cache.position_id(&cmd.client_order_id)
            {
                let position = cache
                    .position(position_id)
                    .context("missing replacement position")?;
                anyhow::ensure!(
                    position.trader_id == cmd.trader_id
                        && position.strategy_id == cmd.strategy_id
                        && position.instrument_id == cmd.instrument_id
                        && position.account_id == self.account
                        && position.signed_qty >= quantity.as_decimal(),
                    "replacement exceeds targeted native holding"
                );
            }
            let positions = cache
                .positions(None, None, None, Some(&self.account), None)
                .into_iter()
                .map(|position| crate::recovery::SpotPosition::from(&*position))
                .collect::<Vec<_>>();
            let group = if cache
                .orders_open_refs(None, None, None, Some(&self.account), None)
                .iter()
                .any(|other| other.client_order_id() != cmd.client_order_id)
            {
                let owner = self
                    .inner
                    .try_lock()
                    .context("another reconciliation in progress")?;
                let native = cache
                    .account(&self.account)
                    .context("missing native cash account")?;
                let balance = crate::recovery::reported_rub_balance(&native)?;
                let snapshots = crate::recovery::capture_retained_orders(
                    owner.journal(),
                    &cache,
                    self.account,
                    mode.trader,
                    self.id,
                    None,
                )?;
                let fees = crate::recovery::RecoveryFeeEvidence::capture(
                    &cache,
                    self.account,
                    &snapshots,
                )?;
                let cut = self
                    .recovery_cash_cut
                    .lock()
                    .map_err(|_| anyhow::anyhow!("cash cut lock poisoned"))?
                    .clone()
                    .context("working order cash not yet synchronized")?;
                Some((snapshots, fees, balance, cut))
            } else {
                None
            };
            (order, positions, group)
        };
        let manifest = self
            .instruments
            .iter()
            .find(|i| i.manifest.mapping.instrument == cmd.instrument_id)
            .context("missing replacement instrument")?
            .manifest
            .clone();
        let financial_source = self
            .financial_source
            .context("financial source unavailable")?;
        let inner = Arc::clone(&self.inner);
        let health = self.private_health.borrow().clone();
        let instruments = self.instruments.clone();
        let book = Arc::clone(&mode.book);
        let max_age = mode.max_age_ns;
        let account = self.account;
        let sender = try_get_exec_event_sender().context("execution event sender unavailable")?;
        let cancel = self.tasks.cancellation_token();
        self.tasks.spawn(async move {
            let _dispatch = dispatch;
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                result = async {
                    let mut owner = inner.lock().await;
                    let verified = async {
                        anyhow::ensure!(health.is_healthy(), "private streams unavailable for replacement");
                        let target = owner.retained_request(Some(cmd.client_order_id), cmd.venue_order_id)?;
                        let verify_group = |owner: &SandboxOrderClient| -> anyhow::Result<_> {
                            if let Some((snapshots, fees, balance, cut)) = &group {
                                anyhow::ensure!(cut.current(owner.journal(), balance), "stale working order cash");
                                let action = WorkingAction::Replace {target, command: cmd.command_id};
                                let working = fees.working_limits(owner, account, cmd.trader_id, snapshots, &instruments, action)?;
                                Ok(Some((working, *balance)))
                            } else {
                                anyhow::ensure!(owner.journal().pending() == [target], "missing native working order inventory");
                                Ok(None)
                            }
                        };
                        let working = verify_group(&owner)?;
                        let native_positions = crate::recovery::spot_position_quantities(
                            owner.journal(), positions, account, cmd.trader_id,
                        )?;
                        let broker = owner.verify_active_recovery_inventory(
                            &instruments, financial_source, max_age,
                        ).await?;
                        broker.verify_positions(&native_positions)?;
                        anyhow::ensure!(verify_group(&owner)? == working, "working inventory changed during replacement");
                        owner.replace(
                            target, &cmd, &cached, &manifest, &book, max_age, &broker, working,
                            || {
                                anyhow::ensure!(health.is_healthy(), "private streams changed before replacement");
                                Ok(())
                            },
                        ).await
                    }.await;
                    match verified {
                        Ok(request) => {
                            for update in retained_replacement_updates(owner.journal(), request, &cached)? {
                                sender.send(ExecutionEvent::Order(update))
                                    .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
                            }
                        }
                        Err(e) => {
                            // A retained intent may already be live at the broker.
                            // Keep the native pending state until both outcomes have been checked.
                            if let Some(denied) = modification_denial(owner.journal(), account, &cmd, &cached) {
                                sender.send(ExecutionEvent::Order(denied))
                                    .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
                            }
                            return Err(e);
                        }
                    }
                    Ok::<(), anyhow::Error>(())
                } => result,
            };

            if let Err(e) = result { log::warn!("T-Bank replacement withheld: {e:#}"); }
        })?;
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
            .inner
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
        inner.reconcile_replacement().await?;
        let before = inner.active_requests().await?;
        let mut active = HashSet::new();
        let mut seen = HashSet::new();
        let mut facts = Vec::new();
        let mut orders = Vec::new();
        let requests = inner.journal().requests();
        for id in requests {
            let obs = inner.recover(id).await?;
            let order = inner
                .journal()
                .order(id)
                .context("missing retained order")?;
            let report = crate::reports::order_report(self.account, order, &obs)?;
            if report.order_status.is_open() {
                active.insert(id.to_string());
            }
            let instrument_id = report.instrument_id;
            orders.push(report);

            if obs.lots_executed == 0 {
                continue;
            }
            let verified = self
                .instruments
                .iter()
                .find(|v| v.manifest.mapping.instrument == instrument_id)
                .context("missing verified recovery instrument")?;
            // Final cost evidence is obtained against exactly the refreshed
            // observation. Active partial executions keep their unknown fees.
            if obs.status.is_terminal() {
                inner
                    .fills_for_observation(self.account, id, &obs, verified, self.max_pages)
                    .await?;
            }

            for fact in inner
                .active_spot_facts(id, verified, self.max_pages)
                .await?
            {
                anyhow::ensure!(
                    seen.insert((fact.account_id, fact.instrument_id, fact.trade_id)),
                    "duplicate retained broker execution"
                );
                facts.push(fact);
            }
        }
        let after = inner.active_requests().await?;
        anyhow::ensure!(
            before == after && after == active,
            "active broker inventory incomplete or changed"
        );
        inner.journal().verify_private_recovery_inventory()?;

        Ok((orders, facts))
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
        facts.extend(baseline.opening_execution_facts(self.account, &self.instruments)?);
        crate::reports::selected_fills(cmd, self.account, facts)
    }

    async fn verified_active_cash(
        &self,
        owner: &mut SandboxOrderClient,
        mode: &SandboxMode,
        financial_source: FinancialSource,
        history: &crate::history_recovery::ReconciledSpotHistory,
    ) -> anyhow::Result<(AccountBalance, crate::accounts::AccountObservation)> {
        let broker = owner
            .verify_active_recovery_inventory(&self.instruments, financial_source, mode.max_age_ns)
            .await?;
        broker.verify_positions(&history.positions)?;
        {
            let cache = mode.cache.try_borrow()?;
            crate::recovery::verify_native_active_recovery(
                owner,
                &cache,
                self.account,
                mode.trader,
                self.id,
                &self.instruments,
                &broker,
            )?;
        }
        let balance = broker.recovery_cash_balance(history.cash_nanos)?;
        anyhow::ensure!(
            self.private_health.borrow().is_healthy(),
            "private generation changed during active recovery"
        );
        Ok((balance, broker))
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
    fn order_release_check(&self) -> Option<OrderReleaseCheck> {
        let trader = self.sandbox.as_ref()?.trader;

        if self.production_order_scope.is_some() {
            return None;
        }
        let client = self.id;
        let account = self.account;
        let health = Rc::clone(&self.private_health);
        let startup = Arc::clone(&self.startup_verified);
        let cash = Arc::clone(&self.recovery_cash_cut);
        let tasks = Rc::downgrade(&self.tasks);
        let inner = Arc::downgrade(&self.inner);

        Some(Box::new(move |cache, order| {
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
        submission_owns_order(&self.submission.borrow(), self.account, order)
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
        Ok(())
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        self.cancel_recovery_timer();
        self.startup_verified.store(false, Ordering::Release);
        self.close_private_streams();
        self.financial_source = None;
        self.opening_account = None;
        self.private_tasks.abort();
        self.tasks.abort();
        Ok(())
    }
    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()
    }
    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }
    async fn connect(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.connected,
            "disconnect before opening a new private generation"
        );
        self.startup_verified.store(false, Ordering::Release);
        self.close_private_streams();

        if !self.tasks.is_open() {
            self.tasks
                .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
                .await?;
            self.tasks.start_generation()?;
        }
        let access = self.inner.lock().await.account_access().await?;
        if let Some(mode) = &self.sandbox {
            anyhow::ensure!(access.full_access, "sandbox account lacks full access");
            self.interrupted_releases = {
                let cache = mode.cache.try_borrow()?;
                crate::recovery::InterruptedReleases::capture(&cache, self.id, mode.trader, |id| {
                    self.instruments
                        .iter()
                        .any(|v| v.manifest.mapping.instrument == id)
                })
            };
            self.inner
                .lock()
                .await
                .verify_delayed_order_acknowledgement(&self.instruments, self.max_pages)
                .await?;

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
            let (mut trades, mut orders, mut positions, mut portfolio) = {
                let owner = self.inner.lock().await;
                tokio::try_join!(
                    owner.private_stream(),
                    owner.private_order_stream(),
                    owner.financial_stream(true),
                    owner.financial_stream(false)
                )?
            };
            orders.acknowledge().await.inspect_err(|e| {
                log::warn!("T-Bank OrderStateStream acknowledgement failed: {e:#}");
            })?;
            trades.acknowledge(&orders).await.inspect_err(|e| {
                log::warn!("T-Bank TradesStream handshake failed: {e:#}");
            })?;

            let (initial_positions, initial_portfolio) =
                tokio::join!(positions.next_observation(), portfolio.next_observation(),);
            let (financial_source, financial_streams, production_positions) = match (
                initial_positions,
                initial_portfolio,
            ) {
                (Ok(initial_positions), Ok(initial_portfolio)) => {
                    let mut owner = self.inner.lock().await;
                    owner.retain_financial(initial_positions)?;
                    owner.retain_financial(initial_portfolio)?;
                    (
                        FinancialSource::Private(positions.session(), portfolio.session()),
                        Some((positions, portfolio)),
                        None,
                    )
                }
                (Err(positions_error), Err(portfolio_error))
                    if positions_error.is::<MissingInitialSnapshot>()
                        && portfolio_error.is::<MissingInitialSnapshot>() =>
                {
                    log::warn!(
                        "T-Bank sandbox financial streams sent no initial snapshots; reconciling REST inventory"
                    );
                    (FinancialSource::Rest, None, None)
                }
                (Ok(positions), Err(e))
                    if self.production_order_scope.is_some()
                        && e.is::<MissingInitialSnapshot>() =>
                {
                    (FinancialSource::Rest, None, Some(positions))
                }
                (Err(e), _) | (_, Err(e)) => {
                    return Err(e.context("T-Bank sandbox initial financial inventory unavailable"));
                }
            };
            // Do not reuse health across generations: a delayed old task drop
            // must never clear a new generation.
            *self.private_health.borrow_mut() = crate::private_supervisor::PrivateHealth::bind(
                &mode.control,
                matches!(financial_source, FinancialSource::Rest),
                self.startup_verified.clone(),
            );
            let private_cancel = self.private_tasks.cancellation_token();

            let spawned = if matches!(financial_source, FinancialSource::Rest) {
                let recovery = crate::private_supervisor::RestPrivateRecovery {
                    owner: Arc::clone(&self.inner),
                    health: self.private_health.borrow().clone(),
                    cancel: private_cancel,
                    account: self.account,
                    instruments: self.instruments.clone(),
                    max_age: mode.max_age_ns,
                    max_pages: self.max_pages,
                };
                self.private_tasks
                    .spawn_named("tbank-private-supervisor", recovery.run(trades, orders))
            } else {
                self.private_tasks.spawn_named(
                    "tbank-private-supervisor",
                    crate::private_supervisor::supervise(
                        Arc::clone(&self.inner),
                        trades,
                        orders,
                        financial_streams,
                        self.private_health.borrow().clone(),
                        private_cancel,
                        true,
                    ),
                )
            };

            if let Err(e) = spawned {
                self.close_private_streams();
                return Err(e.into());
            }
            let reconciled = async {
                let mut owner = self.inner.lock().await;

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
                    if matches!(financial_source, FinancialSource::Rest) {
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
                    self.publish_production_instruments(mode, owner.journal())?;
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
                    self.private_health.borrow().is_healthy(),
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
                    log::warn!("T-Bank startup reconciliation failed: {e:#}");
                    return Err(e);
                }
            };
            self.financial_source = Some(financial_source);
            self.opening_account = opening_account;
            let install = (|| -> anyhow::Result<String> {
                let name = format!("tbank-recovery-{}", self.id);
                crate::automatic_recovery::AutoRecovery {
                    owner: Arc::clone(&self.inner),
                    cache: mode.cache.clone(),
                    account: self.account,
                    trader: mode.trader,
                    client_id: self.id,
                    health: self.private_health.borrow().clone(),
                    financial_source,
                    startup_verified: self.startup_verified.clone(),
                    production: self.production_order_scope.is_some(),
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
        self.startup_verified.store(false, Ordering::Release);
        self.close_private_streams();
        self.financial_source = None;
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
    fn submit_order(&self, mut cmd: SubmitOrder) -> anyhow::Result<()> {
        self.ready()?;
        anyhow::ensure!(
            self.production_order_scope
                .as_ref()
                .is_none_or(|scope| scope.contains(&cmd.instrument_id)),
            "production order falls outside the configured instrument scope"
        );
        let mode = self
            .sandbox
            .as_ref()
            .context("read-only reconciliation mode")?;
        anyhow::ensure!(
            cmd.trader_id == mode.trader && cmd.client_id.is_none_or(|id| id == self.id),
            "sandbox command routing mismatch"
        );
        anyhow::ensure!(
            self.startup_verified.load(Ordering::Acquire)
                && self.private_health.borrow().is_healthy(),
            "sandbox startup or private stream generation unavailable"
        );
        anyhow::ensure!(self.tasks.is_empty(), "sandbox command already in progress");
        let health = self.private_health.borrow().clone();
        let financial_source = self
            .financial_source
            .context("financial source unavailable")?;
        let action = WorkingAction::Submit {
            instrument: cmd.instrument_id,
            strategy: cmd.strategy_id,
            side: cmd.order_init.order_side,
        };
        let bracket_entry = cmd.order_init.contingency_type == Some(ContingencyType::Oto);
        let (local_positions, prior_orders, local_cash, fee_evidence, admission, working) = {
            let owner = self
                .inner
                .try_lock()
                .context("another reconciliation in progress")?;
            let cache = mode.cache.try_borrow()?;
            self.interrupted_releases
                .require_clear(&cache, self.account)?;
            let native = cache
                .account(&self.account)
                .context("native account not initialized")?;
            let local_cash = crate::recovery::reported_rub_balance(&native)?;
            let order = cache.try_order_owned(&cmd.client_order_id)?;
            anyhow::ensure!(
                matches!(
                    order.status(),
                    OrderStatus::Initialized | OrderStatus::Released
                ) && cache.client_id(&cmd.client_order_id) == Some(&self.id)
                    && order.trader_id() == cmd.trader_id
                    && order.strategy_id() == cmd.strategy_id
                    && order.instrument_id() == cmd.instrument_id
                    && order.account_id().is_none_or(|id| id == self.account)
                    && order.order_type() == cmd.order_init.order_type
                    && order.order_side() == cmd.order_init.order_side
                    && order.quantity() == cmd.order_init.quantity
                    && order.price() == cmd.order_init.price
                    && order.time_in_force() == cmd.order_init.time_in_force
                    && !order.is_post_only()
                    && order.is_reduce_only() == cmd.order_init.reduce_only
                    && !order.is_quote_quantity(),
                "native cached order differs from command"
            );

            let admission = crate::bracket::resolve_cash_order(
                &mut cmd,
                &order,
                &cache,
                self.id,
                self.account,
                owner.environment(),
                owner.journal(),
            )?;
            let positions = crate::recovery::sandbox_position_quantities(
                owner.journal(),
                &cache,
                self.account,
                mode.trader,
            )?;
            let prior_orders = crate::recovery::capture_retained_orders(
                owner.journal(),
                &cache,
                self.account,
                mode.trader,
                self.id,
                Some(cmd.client_order_id),
            )?;
            financial_source.verify_membership(owner.journal())?;
            let fee_evidence =
                crate::recovery::RecoveryFeeEvidence::capture(&cache, self.account, &prior_orders)?;
            let working = fee_evidence.working_limits(
                &owner,
                self.account,
                mode.trader,
                &prior_orders,
                &self.instruments,
                action,
            )?;

            if working.is_empty() {
                crate::recovery::verify_reported_cash_account(&native)?;
            } else {
                anyhow::ensure!(
                    admission.release_id.is_none() && crate::recovery::standalone_day_limit(&order),
                    "additional cash orders must be standalone DAY limits"
                );
                anyhow::ensure!(
                    admission.reduction.is_none()
                        || prior_orders
                            .iter()
                            .all(|(id, peer)| peer.instrument_id() != cmd.instrument_id
                                || !working.contains(&id.to_string())),
                    "targeted reduction requires exclusive use of the instrument"
                );
                anyhow::ensure!(
                    self.recovery_cash_cut
                        .lock()
                        .map_err(|_| anyhow::anyhow!("cash cut lock poisoned"))?
                        .as_ref()
                        .is_some_and(|cut| cut.current(owner.journal(), &local_cash)),
                    "working order cash has not reached native account"
                );
            }
            (
                positions,
                prior_orders,
                local_cash,
                fee_evidence,
                admission,
                working,
            )
        };
        let trader = mode.trader;
        let manifest = self
            .instruments
            .iter()
            .find(|v| v.manifest.mapping.instrument == cmd.instrument_id)
            .context("missing sandbox instrument manifest")?
            .manifest
            .clone();
        let instruments = self.instruments.clone();
        let book = Arc::clone(&mode.book);
        let max_age = mode.max_age_ns;
        let account = self.account;
        let source_client = self.id;
        let pages = self.max_pages;
        let inner = Arc::clone(&self.inner);
        let sender = try_get_exec_event_sender().context("execution event sender unavailable")?;
        let cancel = self.tasks.cancellation_token();
        let cmd = Arc::new(cmd);
        *self.submission.borrow_mut() = Arc::downgrade(&cmd);

        self.tasks.spawn(async move{
            let result=tokio::select!{
                biased;
                ()=cancel.cancelled()=>return,
                result=async{
                    let mut owner=inner.lock().await;
                    // Never deny a retained submission based on a later local check.
                    anyhow::ensure!(owner.journal().request_for_client(cmd.client_order_id).is_none(),
                        "retained order requires recovery");
                    let prepared=async{
                        anyhow::ensure!(health.is_healthy(),"private stream generation unavailable");
                        financial_source.verify_membership(owner.journal())?;
                        let check_working = |owner: &crate::execution::SandboxOrderClient| -> anyhow::Result<()> {
                            anyhow::ensure!(fee_evidence.working_limits(owner, account, trader, &prior_orders,
                                &instruments, action)? == working, "working inventory changed");
                            Ok(())
                        };
                        check_working(&owner)?;
                        owner.verify_no_stops().await?;
                        let (order, after, estimate) = if working.is_empty() {
                            let before=owner.account_observation(&instruments).await?;
                            let left=owner.withdrawal_observation().await?;
                            let order=owner.prepare_cash_command(&cmd,&manifest,&book,max_age,&working).await?;
                            let after=owner.account_observation(&instruments).await?;
                            let right=owner.withdrawal_observation().await?;
                            anyhow::ensure!(owner.active_requests().await?.is_empty(),"broker active inventory changed");
                            owner.verify_no_stops().await?;
                            let now=get_atomic_clock_realtime().get_time_ns();
                            let broker_cash=crate::accounts::unencumbered_cash_balance(
                                &before,&left,&after,&right,now,max_age)?;
                            anyhow::ensure!(local_cash==broker_cash,"native and broker cash balances disagree");
                            let estimate = owner.verify_production_buy_cost(&order, broker_cash.free).await?;
                            financial_source.verify_inventory(owner.journal(), &after, false)?;
                            (order, after, estimate)
                        } else {
                            let order=owner.prepare_cash_command(&cmd,&manifest,&book,max_age,&working).await?;
                            let estimate = owner.verify_working_buy_cost(&order, local_cash.free).await?;
                            let after = owner.verify_active_recovery_inventory(&instruments,financial_source,max_age).await?;
                            check_working(&owner)?;
                            crate::execution::verify_working_wallet(&order, &after, local_cash)?;
                            (order, after, estimate)
                        };
                        after.verify_positions(&local_positions)?;
                        owner.verify_cash_session(&manifest.mapping,&order,bracket_entry || admission.release_id.is_some()).await?;
                        anyhow::ensure!(health.is_healthy(),"private stream generation lost during admission");
                        Ok::<_,anyhow::Error>((order,after,estimate))
                    }.await;
                    let (mut order,after,estimate)=match prepared{
                        Ok(order)=>order,
                        Err(e)=>{
                            let at=get_atomic_clock_realtime().get_time_ns();
                            let event=OrderDenied::new(cmd.trader_id,cmd.strategy_id,cmd.instrument_id,
                                cmd.client_order_id,"VALIDATION_FAILED: T-Bank admission refused".into(),
                                UUID4::new(),at,at);
                            sender.send(ExecutionEvent::Order(OrderEventAny::Denied(event)))
                                .map_err(|_|anyhow::anyhow!("execution receiver closed"))?;
                            return Err(e);
                        }
                    };
                    let id = order.request_id();
                    let at = get_atomic_clock_realtime().get_time_ns();
                    let event = admission.submission_event(&mut order, &cmd, account, at);
                    let result=owner.submit_after_admission(order,max_age,Some((cmd.strategy_id,&after,estimate.as_ref())),||{
                        anyhow::ensure!(health.is_healthy(),"private stream generation lost before RPC");
                        sender.send(ExecutionEvent::Order(OrderEventAny::Submitted(event)))
                            .map_err(|_|anyhow::anyhow!("execution receiver closed"))
                    }).await;
                    if let Err(e)=result {
                        if let Some(reason) = e.downcast_ref::<crate::production_risk::AdmissionDenied>() {
                            let at=get_atomic_clock_realtime().get_time_ns();
                            let event=OrderDenied::new(cmd.trader_id,cmd.strategy_id,cmd.instrument_id,
                                cmd.client_order_id,format!("VALIDATION_FAILED: {reason}").into(),
                                UUID4::new(),at,at);
                            sender.send(ExecutionEvent::Order(OrderEventAny::Denied(event)))
                                .map_err(|_|anyhow::anyhow!("execution receiver closed"))?;
                        }
                        return Err(e);
                    }
                    let obs=owner.recover(id).await?;
                    let retained=owner.journal().order(id).context("missing admitted order")?;
                    let report=crate::reports::order_report(account,retained,&obs)?;
                    let verified=instruments.iter().find(|v|v.manifest.mapping.instrument==cmd.instrument_id)
                        .context("missing verified execution instrument")?;
                    if obs.lots_executed>0 && !obs.status.is_terminal(){
                        let facts=owner.active_spot_facts(id,verified, pages).await?;
                        return publish_partial(report,ExecutionFactBatch{client_id:source_client,facts},true,&sender);
                    }
                    let fills=owner.fills_for_observation(account,id,&obs,verified,pages).await?;
                    if obs.lots_executed>0{
                        publish_execution_facts(&owner,id,verified,source_client,&sender)?;
                    }
                    sender.send(ExecutionEvent::Report(ExecutionReport::OrderWithFills(Box::new(report),fills)))
                        .map_err(|_|anyhow::anyhow!("execution receiver closed"))?;
                    Ok::<(),anyhow::Error>(())
                }=>result,
            };

            if let Err(e)=result{log::warn!("T-Bank submission or reconciliation stopped: {e:#}");}
        })?;
        Ok(())
    }
    fn submit_order_list(&self, _: SubmitOrderList) -> anyhow::Result<()> {
        // ExecutionEngine denies each order on error. Returning success would
        // mark the entire list as dispatched without a broker submission.
        anyhow::bail!("T-Bank direct order list submission is unsupported")
    }
    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.command_scope()?
            .run([Request::from(&cmd)], |dispatch| {
                self.schedule_modification(cmd, dispatch)
            })
    }

    fn batch_modify_orders(&self, cmd: BatchModifyOrders) -> anyhow::Result<()> {
        self.command_scope()?
            .run(cmd.modifies.iter().map(Request::from), |dispatch| {
                // Each replacement requires a fresh check of the peer orders. Never
                // dispatch a prefix when the envelope cannot be admitted.
                let change = single_modification(&cmd)?;
                self.schedule_modification(change.clone(), dispatch)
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
        let financial_source = self
            .financial_source
            .context("financial source unavailable")?;
        let (native, positions, orders, evidence, active, cut) = {
            let owner = self
                .inner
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
        let report_bonds = self.has_production_bonds();
        let pages = self.max_pages;
        let cash = Arc::clone(&self.recovery_cash_cut);
        let inner = Arc::clone(&self.inner);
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
                        anyhow::ensure!(health.is_healthy() && cut.current(owner.journal(), &native_balance)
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
                        let event = if report_bonds {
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

            if submission_covers_query(&self.submission.borrow(), self.account, &cmd, &order) {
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
            .inner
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
        let inner = Arc::clone(&self.inner);
        let account = self.account;
        let source_client = self.id;
        let pages = self.max_pages;
        let cancel = self.tasks.cancellation_token();
        self.tasks.spawn(async move {
            let result = tokio::select! {
                biased;
                ()=cancel.cancelled()=>return,
                result=async{
                    let mut owner=inner.lock().await;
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
                    let fills=owner.fills_for_observation(account,id,&obs,&verified,pages).await?;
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
        let mut inner = self.inner.lock().await;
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
        let mut inner = self.inner.lock().await;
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
        let mut inner = self.inner.lock().await;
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
        let owner = self.inner.lock().await;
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
        let mut owner = self.inner.lock().await;
        let Some(review) = owner.journal().execution_conflict_review()? else {
            return Ok(None);
        };
        let verified = self
            .instruments
            .iter()
            .find(|v| {
                v.manifest.mapping.instrument == review.original_order.instrument()
                    && v.manifest.mapping.uid == review.original_order.uid()
            })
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
        let mut inner = self.inner.lock().await;
        let (orders, mut facts) = self.refresh_execution_evidence(&mut inner).await?;

        if let Some(mode) = &self.sandbox {
            let cache = mode.cache.try_borrow()?;

            for id in inner.journal().requests() {
                let intent = inner.journal().submission_intent(id)?;
                let order_id = intent.client_order_id();
                if intent.direct_submission().is_some() || intent.bracket_submission.is_some() {
                    let order = cache.try_order_owned(&order_id)?;
                    crate::recovery::verify_cash_submission(
                        intent,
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
                let cached = cache.try_order_owned(&order_id)?;
                anyhow::ensure!(
                    cached.trader_id() == mode.trader && cached.account_id() == Some(self.account),
                    "replacement recovery account mismatch"
                );

                retained_replacement_updates(inner.journal(), id, &cached)?;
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
    fn retained_order_updates(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Vec<OrderUpdated>> {
        let mode = self
            .sandbox
            .as_ref()
            .context("missing native replacement scope")?;
        confirmed_updates(self.inner.try_lock()?.journal(), order, report, mode.trader)
    }

    fn retained_direct_submission(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        let owner = self.inner.try_lock()?;
        anyhow::ensure!(
            report.account_id == self.account
                && owner.account_id()? == self.account
                && order.order_list_id().is_none(),
            "expected standalone cash order"
        );
        crate::recovery::retained_submission(owner.journal(), order, report)
    }

    fn retained_oto_submission(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        let owner = self.inner.try_lock()?;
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
        let intent = journal
            .request_for_client(order.client_order_id())
            .and_then(|id| journal.order(id))
            .context("missing retained bracket intent")?;
        anyhow::ensure!(
            intent.bracket_submission.is_some(),
            "missing bracket submission"
        );
        let cache = mode.cache.try_borrow()?;
        crate::recovery::verify_cash_submission(
            intent,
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
        self.inner.try_lock()?.retained_release_submission(report)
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
        self.bond_economics(
            command.trader_id,
            command.client_id,
            command.instrument_id,
            command.ts_init,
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
        let mut owner = self.inner.lock().await;
        let requests = owner.journal().requests();
        let report_bonds = self.has_production_bonds();

        if requests.is_empty() && !report_bonds {
            return Ok(None);
        }
        let financial_source = self
            .financial_source
            .context("financial source unavailable")?;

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
            let history = owner
                .reconcile_spot_history(&self.instruments, self.max_pages, mode.max_age_ns)
                .await?;
            owner
                .journal()
                .rest_spot_baseline()
                .context("missing confirmed opening cash")?
                .verify_retained_extension(
                    &history,
                    &facts,
                    &owner.journal().active_execution_venues()?,
                )?;
            let (balance, inventory) = self
                .verified_active_cash(&mut owner, mode, financial_source, &history)
                .await?;
            let cache = mode.cache.try_borrow()?;
            let account = cache
                .account(&self.account)
                .context("native cash account unavailable")?;
            let mut event = crate::recovery::reported_cash_event(
                &account,
                balance,
                inventory.portfolio_window.received_at,
                report_bonds,
            )?;

            if report_bonds && let Some(state) = event.as_mut() {
                history.attach_bond_values(
                    state,
                    &self.instruments,
                    &inventory,
                    mode.max_age_ns,
                    &facts,
                )?;
                owner.retain_spot_coupons(&history)?;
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

        if native.cash == cash && !report_bonds {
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
            self.private_health.borrow().is_healthy(),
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

        if report_bonds {
            let mut event = crate::recovery::reported_cash_event(
                &account,
                cash,
                inventory.portfolio_window.received_at,
                true,
            )?
            .context("missing startup bond event")?;
            history.attach_bond_values(
                &mut event,
                &self.instruments,
                &inventory,
                mode.max_age_ns,
                &facts,
            )?;
            owner.retain_spot_coupons(&history)?;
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
        let financial_source = self
            .financial_source
            .context("financial source unavailable")?;
        let owner = self.inner.lock().await;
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
            self.private_health.borrow().is_healthy(),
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
        let financial_source = self
            .financial_source
            .context("financial source unavailable")?;
        let retained = self
            .generate_retained_execution_recovery()
            .await?
            .context("broker recovery reports unavailable")?;
        let mut owner = self.inner.lock().await;
        let active = !owner.journal().pending().is_empty();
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
        let baseline_at = baseline.as_of;
        let cash = if active {
            self.verified_active_cash(&mut owner, mode, financial_source, &history)
                .await?
                .0
        } else {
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
            cash
        };
        {
            let cache = mode.cache.try_borrow()?;
            let account = cache
                .account(&self.account)
                .context("native opening account missing")?;
            anyhow::ensure!(
                account.balance(Some(cash.currency)) == Some(&cash),
                "native opening cash differs from brokerage cash"
            );

            if let Some(scope) = &self.production_order_scope {
                anyhow::ensure!(
                    scope.iter().all(|id| cache.instrument(id).is_some()),
                    "production order instruments were not registered before reconciliation"
                );
            }
        }
        anyhow::ensure!(
            cash.total.as_decimal() == Decimal::try_from_i128_with_scale(history.cash_nanos, 9)?,
            "broker balance changed after history reconciliation"
        );
        anyhow::ensure!(
            self.private_health.borrow().is_healthy(),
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

/// Opt-in short exposure for a single verified sandbox futures contract.
#[derive(Clone, Debug)]
pub struct TBankSandboxFuturesConfig {
    base: TBankSandboxExecutionConfig,
    max_short_lots: i64,
}

impl TBankSandboxExecutionConfig {
    /// Cap the combined held and outstanding short exposure in broker lots.
    ///
    /// # Errors
    /// Returns an error if the limit is nonpositive or the scope is not a single future.
    pub fn with_futures_short_limit(
        self,
        max_short_lots: i64,
    ) -> anyhow::Result<TBankSandboxFuturesConfig> {
        validate_short_limit(&self.reconciliation, max_short_lots)?;
        Ok(TBankSandboxFuturesConfig {
            base: self,
            max_short_lots,
        })
    }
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

impl ClientConfig for TBankSandboxFuturesConfig {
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
        let recovery = config
            .as_any()
            .downcast_ref::<TBankSandboxDerivativeRecoveryConfig>();
        let futures = config.as_any().downcast_ref::<TBankSandboxFuturesConfig>();
        let config = recovery
            .map(|c| &c.0)
            .or_else(|| futures.map(|c| &c.base))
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
                config,
                recovery.is_some(),
            )?;
            return Ok(Box::new(
                client.with_short_limit(futures.map(|c| c.max_short_lots)),
            ));
        }
        let client = TBankReconciliationClient::new(ClientId::from(name), &config.reconciliation)?
            .with_sandbox(config, trader, cache, clock)?;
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
    anyhow::ensure!(
        !allowed.is_empty()
            && allowed.len() == scope.len()
            && allowed.is_subset(&ids)
            && inventory.iter().all(|m| matches!(
                m.family,
                InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
            )),
        "invalid production cash inventory or order scope"
    );

    if let Some(risk) = risk {
        anyhow::ensure!(
            account == risk.broker_account
                && risk.max_daily_loss_rub_nanos > 0
                && risk.opening_equity_rub_nanos > risk.max_daily_loss_rub_nanos
                && !risk.limits.is_empty()
                && risk.limits.iter().all(|(id, limit)| allowed.contains(id)
                    && limit.max_order_units > 0
                    && limit.max_position_units > 0),
            "invalid production cash risk scope"
        );
    }
    Ok(())
}

/// Production spot execution with an explicit order scope.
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

#[derive(Debug)]
struct ProfiledProductionConfig {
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

    /// Shares and funds in order scope. Admission still requires all risk checks.
    #[must_use]
    pub fn equity_order_scope(&self) -> Vec<InstrumentId> {
        self.reconciliation
            .equity_instruments()
            .filter(|id| *id == self.instrument || self.additional_instruments.contains(id))
            .collect()
    }

    /// Refresh one executed order from this production journal's opening history.
    ///
    /// # Errors
    /// Returns an error if the identity, execution evidence or order terms cannot be verified.
    pub async fn opening_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<OrderStatusReport> {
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
        Box::new(ProfiledProductionConfig {
            execution: self,
            risk: crate::production_risk::ProductionAdmissionRisk {
                profile,
                exposure,
                max_working_orders,
                max_working_orders_per_instrument,
            },
        })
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

/// Native production spot execution factory.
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
        let (config, risk) =
            if let Some(profiled) = config.as_any().downcast_ref::<ProfiledProductionConfig>() {
                (&profiled.execution, Some(profiled.risk.clone()))
            } else {
                (
                    config
                        .as_any()
                        .downcast_ref::<TBankProductionExecutionConfig>()
                        .context("expected TBankProductionExecutionConfig")?,
                    None,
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
        }
        let scope = scope.into_iter().collect::<HashSet<_>>();

        for bond in broker
            .instruments
            .iter()
            .filter(|row| row.manifest.family == InstrumentFamily::Bond)
        {
            bond.production_bond_nominal()?;
        }
        let owner = SandboxOrderClient::reopen_production(
            &broker.journal_path,
            &broker.broker_account,
            broker.token.clone(),
            broker.timeout_secs,
            config.instrument,
            risk,
        )?;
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
        sandbox.reconciliation.instruments[1].manifest.family = InstrumentFamily::Bond;
        assert!(sandbox.equity_order_scope().is_empty());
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
    fn production_bond_routes_separate_order_scope_from_reconciliation_inventory() {
        let mut instruments = Vec::new();

        for symbol in ["FIRST.MOEX", "SECOND.MOEX", "RETAINED.MOEX", "SHARE.MOEX"] {
            let (mut verified, _) = crate::orders::tests::fixture();
            verified.manifest.mapping.instrument = InstrumentId::from(symbol);
            verified.manifest.mapping.uid = symbol.into();
            verified.manifest.position_uid = format!("position-{symbol}");

            if symbol != "SHARE.MOEX" {
                verified.manifest.family = InstrumentFamily::Bond;
            }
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
        )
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

    fn verify_opening_order_windows(history: &ReconciledSpotHistory, expected: &FillReport) {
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
        let mut batch = GenerateOrderStatusReports::new(
            UUID4::new(),
            history.as_of,
            false,
            Some(expected.instrument_id),
            Some(history.as_of),
            Some(history.as_of),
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
            bond_coupons: vec![],
            account: broker_account.to_owned(),
            opened_at: 1_u64.into(),
            as_of: at,
            cash_nanos: 100_000_000_000,
            positions: HashMap::from([(instrument_id, Decimal::from(5))]),
            executions: vec![HistoricalSpotExecution {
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
        verify_opening_order_windows(&history, &fills[0]);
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

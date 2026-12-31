//! Native class execution and production account observation.

use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, HashSet},
    rc::Rc,
    sync::{Arc, Mutex, RwLock, Weak},
    time::Duration,
};

use anyhow::Context;
use async_trait::async_trait;
pub(crate) use derivative::ObserverOrderQuery;
use nautilus_common::{
    cache::{Cache, CacheView, OrderReleaseCheck, PositionRef},
    clients::{
        ExecutionClient, ExecutionStartupAccount, RetainedExecutionRecovery, UndispatchedOrderList,
    },
    clock::Clock,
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
    timer::TimeEventCallback,
};
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_live::task::{TaskGroup, TaskSpawner};
use nautilus_model::{
    accounts::{Account, AccountAny, CashAccount, MarginAccount},
    enums::{AccountType, AvgPxReconciliation, OmsType, OrderSide, OrderStatus, TimeInForce},
    events::{
        AccountState, OrderAccepted, OrderDenied, OrderEventAny, OrderSubmitted, OrderUpdated,
    },
    financial::{DatedTerms, QuantityUnit, QuoteConvention, TermsBook},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, TraderId, Venue,
        VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny, bond::BondOrderEconomics},
    orders::{Order, OrderAny},
    position::Position,
    reports::{
        ExecutionFillFact, ExecutionMassStatus, FillCommission, FillReport, OrderStatusReport,
        PositionStatusReport,
    },
    types::{AccountBalance, Currency, MarginBalance, Money},
};
use rust_decimal::Decimal;

use crate::{
    class_recovery::{ClassCut, ClassRefresh, ClassScope, WorkingReservations, clock},
    command_outcomes::{CommandScope, Dispatch, Dispatches, Request},
    execution::SandboxOrderClient,
    execution_client::{
        ContractTriggers, DerivativeMode, TBankSandboxExecutionConfig, cancel_all_targets,
        project_replacement, retained_replacement_updates, submission_covers_query,
        submission_owns_order, validate_cancel_batch, validate_cancel_targets,
    },
    live_instruments,
    order_journal::{LocalContracts, QueueKind},
    orders::{OrderInstruction, PreparedOrder},
    production_risk::DerivativeFunding,
    provider::{InstrumentFamily, VerifiedInstrument},
    reports,
    tbank::{Environment, TBankClient},
};

mod amendment;
mod bond;
mod delivery;
mod derivative;
mod submission;

pub(crate) use submission::contract_trigger_instruction;

#[cfg(all(test, feature = "production-node"))]
pub(crate) mod postgres;

// A failed submission may still have reached the broker. Keep the
// original request fenced until the node has applied a fresh broker cut.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ClassAdmission {
    #[default]
    Offline,
    Ready,
    Recovering(UUID4),
    Halted,
}

#[derive(Debug, Default)]
struct ClassGate(Mutex<ClassAdmission>);

impl ClassGate {
    fn state(&self) -> ClassAdmission {
        self.0.lock().map_or(ClassAdmission::Halted, |state| *state)
    }

    fn transition(&self, expected: ClassAdmission, next: ClassAdmission) -> bool {
        let Ok(mut state) = self.0.lock() else {
            return false;
        };

        if *state != expected {
            return false;
        }
        *state = next;
        true
    }

    fn close(&self) {
        if let Ok(mut state) = self.0.lock() {
            *state = ClassAdmission::Offline;
        }
    }
}

#[derive(Debug)]
pub(crate) struct ClassExecutionClient {
    id: ClientId,
    account: AccountId,
    trader: TraderId,
    cache: CacheView,
    node_clock: Rc<RefCell<dyn Clock>>,
    client: TBankClient,
    owner: Option<Arc<tokio::sync::Mutex<SandboxOrderClient>>>,
    scope: ClassScope,
    startup: Option<ExecutionStartupAccount>,
    tasks: TaskGroup,
    dispatches: Dispatches,
    commands: Arc<tokio::sync::Mutex<()>>,
    queries: ClassQueries,
    submissions: RefCell<Vec<Weak<SubmitOrder>>>,
    admission_writer: crate::order_journal::AdmissionWriter,
    submission_queue: submission::SubmissionQueue,
    active_list: crate::order_list::ActiveList,
    list_age_ns: Option<u64>,
    list_sync: submission::ListSync,
    amendment_sync: amendment::AmendmentSync,
    cancellations: ClassCancellations,
    connected: bool,
    derivative_mode: DerivativeMode,
    contract_triggers: ContractTriggers,
    contract_reductions: bool,
    derivative_cancel_profile: Option<crate::production_risk::ProductionCashRisk>,
    derivative_recovery: bool,
    local_contracts: LocalContracts,
    delivery_enabled: bool,
    interrupted_releases: Rc<RefCell<crate::recovery::InterruptedReleases>>,
    admission: Arc<ClassGate>,
    requested_at: Rc<Cell<Option<UnixNanos>>>,
    day_queries: Rc<RefCell<DayQueries>>,
    bond_reference: Arc<RwLock<VerifiedInstrument>>,
}

// Native contract equality only compares instrument IDs. Settlement also
// needs the original economics and lifecycle, independent of cache insertion time.
pub(crate) fn check_retained_derivative(
    cached: &InstrumentAny,
    archived: &InstrumentAny,
) -> anyhow::Result<()> {
    let contract_matches = match (cached, archived) {
        (InstrumentAny::OptionContract(a), InstrumentAny::OptionContract(b)) => {
            a.underlying_instrument_id == b.underlying_instrument_id
                && a.option_kind == b.option_kind
                && a.strike_price == b.strike_price
                && a.strike_currency == b.strike_currency
                && a.premium_style == b.premium_style
                && a.exercise_style == b.exercise_style
                && a.settlement_type == b.settlement_type
        }
        (InstrumentAny::FuturesContract(a), InstrumentAny::FuturesContract(b)) => {
            a.currency == b.currency
        }
        _ => false,
    };
    anyhow::ensure!(
        contract_matches
            && cached.id() == archived.id()
            && cached.raw_symbol() == archived.raw_symbol()
            && cached.asset_class() == archived.asset_class()
            && cached.underlying() == archived.underlying()
            && cached.quote_currency() == archived.quote_currency()
            && cached.settlement_currency() == archived.settlement_currency()
            && cached.activation_ns() == archived.activation_ns()
            && cached.expiration_ns() == archived.expiration_ns()
            && cached.moex_trading_window() == archived.moex_trading_window()
            && cached.price_precision() == archived.price_precision()
            && cached.size_precision() == archived.size_precision()
            && cached.price_increment() == archived.price_increment()
            && cached.size_increment() == archived.size_increment()
            && cached.multiplier() == archived.multiplier()
            && cached.lot_size() == archived.lot_size(),
        "retained derivative conflicts with native contract"
    );
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) enum ClassMode<'a> {
    Sandbox(&'a TBankSandboxExecutionConfig),
    DerivativeRecovery(&'a TBankSandboxExecutionConfig),
    ProductionDelivery(&'a crate::execution_client::TBankProductionExecutionConfig),
    ProductionDerivative(&'a crate::execution_client::TBankProductionExecutionConfig),
}

impl ClassScope {
    pub(crate) fn configured(
        rc: &crate::execution_client::TBankReconciliationConfig,
        terms: &[DatedTerms],
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        Self::validate_sandbox_scope(&rc.instruments)?;
        Self::from_validated(rc, terms, max_age_ns)
    }

    fn from_validated(
        rc: &crate::execution_client::TBankReconciliationConfig,
        terms: &[DatedTerms],
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        let verified = rc
            .instruments
            .first()
            .context("missing verified instrument")?;
        let listings = if rc.instruments.len() == 1 {
            Arc::default()
        } else {
            Arc::from(rc.instruments.clone())
        };
        anyhow::ensure!(
            (1..=100).contains(&rc.max_operation_pages)
                && (1..=120_000_000_000).contains(&max_age_ns),
            "invalid class recovery budget"
        );
        let book = Arc::new(TermsBook::new(terms.to_vec())?);
        Ok(Self {
            listings,
            max_short_lots: None,
            verified: verified.clone(),
            book,
            asset_wallet: None,
            max_age_ns,
            max_pages: rc.max_operation_pages,
        })
    }

    // Check ownership before resolving a lost IOC or replacement response.
    pub(super) fn check_contract_pending(
        &self,
        journal: &crate::order_journal::OrderJournal,
    ) -> anyhow::Result<()> {
        if self.multiple_contracts() {
            if let Some(request) = journal.unconfirmed_replacement() {
                let revised = journal
                    .order(request)
                    .context("missing pending replacement")?;
                anyhow::ensure!(
                    revised.matches_listing(self.listing(revised.instrument())?)
                        && revised.side() == OrderSide::Buy
                        && revised.reduction.is_none()
                        && revised.short_strategy.is_none()
                        && journal.derivative_day_owner(revised)?.is_some(),
                    "working orders require single-contract recovery"
                );
            }
            let pending = journal.pending();
            for id in &pending {
                let order = journal.order(*id).context("missing pending derivative")?;
                let item = self.listing(order.instrument())?;
                let supported = match order.instruction() {
                    OrderInstruction::LimitIoc => {
                        pending.len() == 1
                            && order.reduction.is_none_or(|(strategy, target)| {
                                order.is_derivative_ioc()
                                    && order.matches_listing(item)
                                    && !strategy.is_external()
                                    && target
                                        == nautilus_common::cache::netting_position_id(
                                            order.instrument(),
                                            strategy,
                                        )
                                    && order
                                        .direct_submission()
                                        .or_else(|| order.release_submission())
                                        .is_some_and(|event| event.strategy_id == strategy)
                            })
                    }
                    OrderInstruction::LimitDay => {
                        order.reduction.is_none()
                            && order.family() == Some(item.manifest.family)
                            && order.matches_listing(item)
                    }
                    _ => false,
                };
                let initial = journal.submission_intent(*id)?;
                anyhow::ensure!(
                    supported
                        && (initial.list_submission().is_none()
                            || journal.derivative_day_owner(order)?.is_some())
                        && (initial.release_submission().is_none()
                            || pending.len() == 1
                                && order.matches_listing(item)
                                && journal.is_profiled_contract_release(order)),
                    "working orders require single-contract recovery"
                );
            }
        }
        Ok(())
    }

    // Recovery can append observations while reading working and terminal
    // orders. Reject an incomplete configuration before the first refresh.
    fn check_class_journal(
        &self,
        journal: &crate::order_journal::OrderJournal,
    ) -> anyhow::Result<()> {
        self.check_contract_pending(journal)?;

        if let Some(baseline) = journal.rest_spot_baseline() {
            anyhow::ensure!(
                !self.is_derivative()
                    || (baseline.executions.is_empty() && baseline.positions.is_empty()),
                "derivative opening history must be flat"
            );

            for execution in &baseline.executions {
                self.listing(execution.instrument_id)?;
            }
        }

        for request in journal.requests() {
            let order = journal.order(request).context("missing class order")?;
            let listing = self.listing(order.instrument())?;
            let mapping = &listing.manifest.mapping;
            let terms =
                self.book
                    .resolve(order.instrument(), order.prepared_at(), order.prepared_at())?;
            anyhow::ensure!(
                order.matches_listing(listing)
                    && order.native_units(1)? == i64::from(mapping.lot_size)
                    && mapping.price_precision == order.price_precision()
                    && mapping.size_precision == order.size_precision()
                    && terms.id == order.terms_id(),
                "class journal outside configured instrument scope"
            );
        }
        Ok(())
    }

    async fn establish_flat_baseline(
        &self,
        client: &TBankClient,
        owner: &mut SandboxOrderClient,
    ) -> anyhow::Result<()> {
        let verified = self.instruments();
        anyhow::ensure!(
            client.environment() == Environment::Sandbox
                && owner.environment() == Environment::Sandbox,
            "flat class opening requires sandbox"
        );
        anyhow::ensure!(
            owner.journal().requests().is_empty(),
            "missing opening class baseline"
        );
        owner.verify_no_stops().await?;
        let inventory = self
            .sandbox_inventory(
                client,
                owner.journal().account(),
                &WorkingReservations::default(),
            )
            .await?;
        anyhow::ensure!(
            inventory.holdings.is_empty()
                && inventory.currency_rows.iter().all(|row| {
                    row.uid != self.verified.manifest.mapping.uid || row.quantity.is_zero()
                }),
            "sandbox class account must start flat"
        );
        owner
            .retain_rest_spot_baseline(verified, &inventory, self.max_pages, self.max_age_ns)
            .await?;
        Ok(())
    }

    fn retained_definitions(&self, cache: &Cache) -> anyhow::Result<Vec<InstrumentAny>> {
        let mut native = Vec::with_capacity(self.instruments().len());
        for item in self.instruments() {
            let cached = cache
                .instrument(&item.manifest.mapping.instrument)
                .context("original derivative missing")?;
            // Use the cached ratio solely to compare contract economics.
            // Recovery cannot publish archived margin rates for trading.
            let margin = match cached {
                InstrumentAny::FuturesContract(future) => Some(future.margin_init),
                _ => None,
            };
            let archived = live_instruments::definition(item, &self.book, margin)?;
            check_retained_derivative(cached, &archived.instrument)?;
            anyhow::ensure!(
                archived.instrument.quote_currency() == Currency::RUB()
                    && archived.asset_wallet.is_none(),
                "invalid retained derivative wallet"
            );
            native.push(archived.instrument);
        }
        Ok(native)
    }

    async fn refresh_listings(
        &mut self,
        client: &TBankClient,
    ) -> anyhow::Result<Vec<InstrumentAny>> {
        let purpose = live_instruments::DefinitionPurpose::Execution {
            max_age_ns: self.max_age_ns,
        };
        self.refresh_definitions(client, purpose).await
    }

    // Only stopped queries may use the last close. Discard these definitions
    // so they cannot populate an execution cache or price a new order.
    async fn refresh_reconciliation_listings(
        &mut self,
        client: &TBankClient,
    ) -> anyhow::Result<()> {
        let purpose = live_instruments::DefinitionPurpose::Reconciliation {
            max_age_ns: self.max_age_ns,
        };
        self.refresh_definitions(client, purpose).await?;
        Ok(())
    }

    async fn refresh_definitions(
        &mut self,
        client: &TBankClient,
        purpose: live_instruments::DefinitionPurpose,
    ) -> anyhow::Result<Vec<InstrumentAny>> {
        let first = self.verified.refreshed(client, &self.book).await?;
        let definition =
            live_instruments::current_definition(client, &first, &self.book, purpose).await?;
        anyhow::ensure!(
            definition.instrument.quote_currency() == Currency::RUB(),
            "sandbox settlement currency must be RUB"
        );
        let asset_wallet = definition.asset_wallet;
        let mut native = vec![definition.instrument];
        if !self.listings.is_empty() {
            let mut verified = vec![first.clone()];

            for prior in self.listings.iter().skip(1) {
                let current = prior.refreshed(client, &self.book).await?;
                let peer =
                    live_instruments::current_definition(client, &current, &self.book, purpose)
                        .await?;
                let wallet = if self.is_derivative() {
                    None
                } else {
                    Some(crate::accounts::delivery_asset(&current)?)
                };
                anyhow::ensure!(
                    peer.instrument.quote_currency() == Currency::RUB()
                        && peer.asset_wallet == wallet,
                    "invalid class settlement currency or wallet"
                );
                native.push(peer.instrument);
                verified.push(current);
            }
            self.listings = verified.into();
        }
        // Publish the anchor and its peers only after the complete refresh succeeds.
        self.verified = first;
        self.asset_wallet = asset_wallet;
        Ok(native)
    }

    fn position_reports(
        &self,
        account: AccountId,
        cut: &ClassCut,
        requested: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        self.instruments()
            .iter()
            .filter(|item| requested.is_none_or(|id| id == item.manifest.mapping.instrument))
            .map(|item| {
                let mapping = &item.manifest.mapping;
                let mut report = reports::position_report(
                    account,
                    mapping.instrument,
                    mapping.size_precision,
                    scoped_units(self, cut, item)?,
                    cut.at,
                )?;

                if self.is_derivative()
                    && let Some(inventory) = &cut.production_inventory
                {
                    if !report.is_flat()
                        && let Some(price) = inventory.reported_averages.get(&mapping.instrument)
                    {
                        report.avg_px_open = Some(*price);
                        report.avg_px_open_reconciliation = AvgPxReconciliation::OpeningOnly;
                    }
                } else if self.multiple_contracts() && !report.is_flat() {
                    let facts = cut
                        .facts
                        .iter()
                        .filter(|fact| fact.instrument_id == mapping.instrument)
                        .cloned()
                        .collect::<Vec<_>>();
                    report.avg_px_open = ClassCut::derivative_entry(
                        &facts,
                        account,
                        mapping.instrument,
                        report.signed_decimal_qty,
                    )?;
                } else if self.is_derivative() && !self.multiple_contracts() && !cut.units.is_zero()
                {
                    report.avg_px_open = ClassCut::derivative_entry(
                        &cut.facts,
                        account,
                        mapping.instrument,
                        cut.units,
                    )?;
                }
                Ok(report)
            })
            .collect()
    }

    pub(crate) fn mass_status(
        &self,
        client_id: ClientId,
        account: AccountId,
        cut: ClassCut,
    ) -> anyhow::Result<(ExecutionMassStatus, Vec<ExecutionFillFact>)> {
        let mut status =
            ExecutionMassStatus::new(client_id, account, self.instrument().venue, cut.at, None);
        if self.is_derivative() && cut.production_inventory.is_some() {
            status.set_report_window(Some(cut.at), true);
        } else if !cut.opening.is_empty() {
            status.set_report_window(Some(cut.opening_at), true);
        }
        status.add_position_reports(self.position_reports(account, &cut, None)?);
        status.add_order_reports(cut.orders);
        status.set_execution_facts(cut.facts);
        status.set_option_deliveries(cut.deliveries.into_values().collect());
        Ok((status, cut.opening))
    }
}

impl ClassExecutionClient {
    pub(crate) fn new(
        id: ClientId,
        trader: TraderId,
        cache: CacheView,
        node_clock: Rc<RefCell<dyn Clock>>,
        mode: ClassMode<'_>,
    ) -> anyhow::Result<Self> {
        let (rc, terms, max_age_ns) = match mode {
            ClassMode::Sandbox(config) | ClassMode::DerivativeRecovery(config) => {
                (&config.reconciliation, &config.terms, config.max_age_ns)
            }
            ClassMode::ProductionDelivery(config) | ClassMode::ProductionDerivative(config) => {
                (&config.reconciliation, &config.terms, config.max_age_ns)
            }
        };
        let scope = match mode {
            ClassMode::ProductionDerivative(config) => config.derivative_scope()?,
            _ => ClassScope::configured(rc, terms, max_age_ns)?,
        };
        let verified = &scope.verified;
        let book = &scope.book;
        let derivative_recovery = matches!(mode, ClassMode::DerivativeRecovery(_));
        let owner = match mode {
            ClassMode::ProductionDerivative(config) => {
                config.derivative_runtime_owner(id, trader)?
            }
            ClassMode::ProductionDelivery(config) => {
                let anchor = config.instrument;
                anyhow::ensure!(
                    rc.instruments
                        .iter()
                        .all(|item| item.manifest.family == InstrumentFamily::Currency)
                        && rc
                            .instruments
                            .iter()
                            .any(|item| item.manifest.mapping.instrument == anchor),
                    "production delivery requires verified currency or metal listings"
                );
                let owner = SandboxOrderClient::reopen_production(
                    &rc.journal_path,
                    &rc.broker_account,
                    rc.token.clone(),
                    rc.timeout_secs,
                    anchor,
                    None,
                )?;
                anyhow::ensure!(
                    owner.journal().requests().iter().all(|id| owner
                        .journal()
                        .order(*id)
                        .is_some_and(PreparedOrder::is_production_delivery))
                        && owner.journal().production_scope().iter().all(|id| rc
                            .instruments
                            .iter()
                            .any(|item| item.manifest.mapping.instrument == *id)),
                    "production delivery journal contains an incompatible order or listing"
                );
                owner
            }
            ClassMode::Sandbox(_) | ClassMode::DerivativeRecovery(_) => {
                SandboxOrderClient::reopen_class(
                    &rc.journal_path,
                    &rc.broker_account,
                    rc.token.clone(),
                    rc.timeout_secs,
                    Arc::clone(book),
                )?
            }
        };

        if matches!(mode, ClassMode::Sandbox(_))
            && (verified.manifest.family == InstrumentFamily::Currency || scope.is_derivative())
        {
            scope.check_class_journal(owner.journal())?;
        }
        let mut submission_queue = submission::SubmissionQueue::default();
        if matches!(mode, ClassMode::Sandbox(_))
            && verified.manifest.family == InstrumentFamily::Currency
            && !scope.listings.is_empty()
        {
            submission_queue.receipts = Some((
                id,
                owner
                    .journal()
                    .queue_writer(QueueKind::SandboxDelivery, scope.instruments())?,
            ));
        }
        let account = owner.account_id()?;
        if derivative_recovery {
            scope.check_retained_derivative(owner.journal())?;
        }
        let local_contracts = owner.journal().local_contracts();
        let client = TBankClient::new(owner.environment(), rc.token.clone(), rc.timeout_secs)?;
        Ok(Self {
            id,
            account,
            trader,
            cache,
            node_clock,
            client,
            local_contracts,
            admission_writer: owner.journal().admission_writer(),
            owner: Some(Arc::new(tokio::sync::Mutex::new(owner))),
            bond_reference: Arc::new(RwLock::new(verified.clone())),
            scope,
            startup: None,
            tasks: TaskGroup::new(),
            dispatches: Dispatches::default(),
            commands: Arc::default(),
            queries: ClassQueries::default(),
            submissions: RefCell::default(),
            submission_queue,
            active_list: crate::order_list::ActiveList::default(),
            list_age_ns: None,
            list_sync: submission::ListSync::default(),
            amendment_sync: amendment::AmendmentSync::default(),
            cancellations: ClassCancellations::default(),
            connected: false,
            derivative_mode: DerivativeMode::Standard,
            contract_triggers: ContractTriggers::None,
            contract_reductions: false,
            derivative_cancel_profile: None,
            derivative_recovery,
            delivery_enabled: false,
            interrupted_releases: Rc::default(),
            admission: Arc::default(),
            requested_at: Rc::default(),
            day_queries: Rc::default(),
        })
    }

    fn owner(&self) -> anyhow::Result<&Arc<tokio::sync::Mutex<SandboxOrderClient>>> {
        self.owner
            .as_ref()
            .context("class execution client disposed")
    }

    fn submission_disabled(&self) -> bool {
        if self.observes_production_derivative() {
            return self.derivative_mode != DerivativeMode::Day
                && (self.derivative_mode != DerivativeMode::DayAndIoc
                    || self.local_contracts.active() && !self.contract_reductions);
        }
        self.derivative_recovery
            || self.scope.multiple_contracts()
                && !matches!(
                    self.derivative_mode,
                    DerivativeMode::Ioc | DerivativeMode::Day | DerivativeMode::DayAndIoc
                )
            || self.client.environment() == Environment::Production && !self.delivery_enabled
    }

    fn supports_deferred_day_fill(
        &self,
        instrument: InstrumentId,
        family: InstrumentFamily,
    ) -> bool {
        if self.local_contracts.active() {
            return self.local_contracts.has_day(instrument)
                && self
                    .scope
                    .listing(instrument)
                    .is_ok_and(|item| item.manifest.family == family);
        }
        self.client.environment() == Environment::Sandbox
            && !self.submission_disabled()
            && self.derivative_mode.allows_day()
            && self.scope.multiple_contracts()
            && self
                .scope
                .listing(instrument)
                .is_ok_and(|item| item.manifest.family == family)
    }

    pub(crate) fn with_delivery_policy(
        mut self,
        risk: Option<crate::production_risk::ProductionAdmissionRisk>,
        policy: crate::execution_client::DeliveryPolicy,
    ) -> anyhow::Result<Self> {
        if let Some(risk) = risk {
            self.owner()?
                .try_lock()?
                .set_delivery_policy(risk, policy)?;

            if !self.scope.listings.is_empty() {
                let writer = self.owner()?.try_lock()?.journal().queue_writer(
                    QueueKind::ProductionDelivery(policy),
                    self.scope.instruments(),
                )?;
                self.submission_queue.receipts = Some((self.id, writer));
            }
            self.delivery_enabled = true;
        }
        Ok(self)
    }

    pub(crate) fn with_order_policy(
        mut self,
        limit: Option<i64>,
        derivative_risk: Option<crate::production_risk::ProductionDerivativeRisk>,
        derivative_mode: DerivativeMode,
        require_exchange_session: bool,
        list_age_ns: Option<u64>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            derivative_mode == DerivativeMode::Standard
                || (self.client.environment() == Environment::Sandbox
                    && self.scope.multiple_contracts()
                    && derivative_risk.is_some()
                    && require_exchange_session
                    && (list_age_ns.is_none() || derivative_mode.allows_day())
                    && limit.is_none()),
            "invalid sandbox derivative order policy"
        );

        let kind = match derivative_mode {
            DerivativeMode::Day => Some(QueueKind::DerivativeDay),
            DerivativeMode::Ioc => Some(QueueKind::DerivativeIoc),
            DerivativeMode::DayAndIoc => Some(QueueKind::DerivativeDayAndIoc),
            DerivativeMode::Standard | DerivativeMode::CancelOnly => None,
        };

        if let Some(kind) = kind {
            let writer = self
                .owner()?
                .try_lock()?
                .journal()
                .queue_writer(kind, self.scope.instruments())?;
            self.submission_queue.receipts = Some((self.id, writer));
        }
        self.derivative_mode = derivative_mode;
        self.list_age_ns = list_age_ns;
        self.scope.max_short_lots = limit;
        // A cancellation profile scopes commands without enabling new exposure.
        if derivative_mode == DerivativeMode::CancelOnly || derivative_mode.allows_day() {
            self.derivative_cancel_profile =
                derivative_risk.as_ref().map(|risk| risk.profile.clone());
        }
        {
            let mut owner = self.owner()?.try_lock()?;
            owner.require_exchange_session = require_exchange_session;
            owner.derivative_mode = derivative_mode;
            owner.derivative_risk =
                derivative_risk.filter(|_| derivative_mode != DerivativeMode::CancelOnly);
        }
        Ok(self)
    }

    fn scoped_bond_economics(
        &self,
        instrument: InstrumentId,
        trader: TraderId,
        client: Option<ClientId>,
        side: OrderSide,
        quantity: Decimal,
        price: Decimal,
    ) -> anyhow::Result<BondOrderEconomics> {
        self.with_bond_terms(instrument, trader, client, |verified, terms| {
            bond_economics(verified, terms, side, quantity, price)
        })
    }

    fn with_bond_terms<T>(
        &self,
        instrument: InstrumentId,
        trader: TraderId,
        client: Option<ClientId>,
        price_orders: impl FnOnce(&VerifiedInstrument, &DatedTerms) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        anyhow::ensure!(
            self.reported_bond_instrument() == Some(instrument)
                && trader == self.trader
                && client.is_none_or(|id| id == self.id),
            "reported bond order out of adapter scope"
        );
        let at = clock();
        let verified = self
            .bond_reference
            .read()
            .map_err(|_| anyhow::anyhow!("bond reference lock poisoned"))?;
        anyhow::ensure!(
            at >= verified.observed_at
                && at.as_u64() - verified.observed_at.as_u64() <= self.scope.max_age_ns,
            "reported bond accrued interest is stale"
        );
        verified.require_bond_window(at, at)?;
        let terms = self.scope.book.resolve(instrument, at, at)?;
        price_orders(&verified, terms)
    }

    fn verify_interrupted_contracts(
        &self,
        journal: &crate::order_journal::OrderJournal,
        require_denial: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            journal.contract_queue_resolved(!require_denial)?,
            "contract admission requires durable interruption record"
        );
        let receipts = journal.undispatched_queue()?;
        if receipts.is_empty() {
            return Ok(());
        }
        let cache = self.cache.try_borrow()?;
        anyhow::ensure!(
            cache.account(&self.account).is_some(),
            "missing interrupted contract account"
        );

        for row in receipts {
            row.verify_native(&cache, self.id, self.trader, self.scope.instruments())?;

            if require_denial {
                anyhow::ensure!(
                    cache.try_order(&row.id)?.status() == OrderStatus::Denied,
                    "interrupted contract requires native recovery"
                );
            }
        }
        Ok(())
    }

    fn native_cut(&self, cut: &ClassCut, require_cash: bool) -> anyhow::Result<()> {
        let owner = self
            .observes_production_derivative()
            .then(|| {
                self.owner()?
                    .try_lock()
                    .context("contract recovery lane busy")
            })
            .transpose()?;

        if let Some(owner) = &owner {
            self.verify_interrupted_contracts(owner.journal(), true)?;
        }
        let native = native_inventory(
            &self.cache,
            &self.scope,
            self.account,
            self.trader,
            self.client_id(),
            cut,
            owner
                .as_ref()
                .filter(|_| self.local_contracts.active())
                .map_or(InventoryCheck::Current, |owner| {
                    InventoryCheck::LocalContract(owner.journal())
                }),
        )?;

        if require_cash {
            let balances = native.balances();
            anyhow::ensure!(
                balances.len() == cut.balances.len()
                    && cut
                        .balances
                        .iter()
                        .all(|balance| balances.get(&balance.currency) == Some(balance)),
                "native class wallets differ from broker"
            );
        }
        Ok(())
    }

    fn timer_name(&self) -> String {
        format!("tbank-lifecycle-{}", self.id)
    }

    fn lifecycle_poll(&self, sender: EventSender<ExecutionEvent>) -> anyhow::Result<LifecyclePoll> {
        Ok(LifecyclePoll {
            local_contracts: self.local_contracts.clone(),
            cache: self.cache.clone(),
            owner: Arc::downgrade(self.owner()?),
            client: self.client.clone(),
            scope: self.scope.clone(),
            account: self.account,
            client_id: self.id,
            trader: self.trader,
            admission: Arc::clone(&self.admission),
            commands: Arc::clone(&self.commands),
            requested_at: Rc::clone(&self.requested_at),
            day_queries: Rc::clone(&self.day_queries),
            bond_reference: Arc::clone(&self.bond_reference),
            list_sync: self.list_sync.clone(),
            amendment_sync: self.amendment_sync.clone(),
            spawner: self.tasks.spawner()?,
            sender,
            next: Cell::new(0),
            pending: RefCell::new(None),
        })
    }

    fn install_lifecycle_poll(&self) -> anyhow::Result<()> {
        self.requested_at.set(None);
        self.day_queries.take();
        let poll =
            self.lifecycle_poll(try_get_exec_event_sender().context("missing execution sender")?)?;
        let callback = Rc::new(move |_| {
            if let Err(e) = poll.tick() {
                log::debug!("T-Bank lifecycle refresh deferred: {e:#}");
            }
        });
        self.node_clock.try_borrow_mut()?.set_timer(
            &self.timer_name(),
            Duration::from_secs(5),
            None,
            None,
            Some(TimeEventCallback::from(callback as Rc<dyn Fn(_)>)),
            Some(false),
            Some(false),
        )
    }

    fn check_report_scope(&self, instrument: Option<InstrumentId>) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.connected && instrument.is_none_or(|id| self.scope.listing(id).is_ok()),
            "disconnected or mismatched class report scope"
        );
        Ok(())
    }

    async fn verified_cut(&self) -> anyhow::Result<ClassCut> {
        let cut = self.cut().await?;
        self.native_cut(&cut, true)?;
        Ok(cut)
    }

    async fn cut(&self) -> anyhow::Result<ClassCut> {
        let mut owner = self.owner()?.lock().await;
        self.cut_with_owner(&mut owner).await
    }

    async fn cut_with_owner(&self, owner: &mut SandboxOrderClient) -> anyhow::Result<ClassCut> {
        if let Some(cut) = self.retained_purchase_cut(owner).await? {
            return Ok(cut);
        }
        let cut = self
            .scope
            .reconcile(&self.client, owner, self.account, ClassRefresh::Full)
            .await?;

        if let Some(retained) = self.get_account().and_then(|account| account.last_event()) {
            cut.verify_evidence(&retained)?;
        }
        Ok(cut)
    }
}

// Copy the native opening order on the cache thread. The broker owner
// can be busy with a lifecycle read, so verify this snapshot against the
// reconciled order history only once the command holds the owner lock.
fn resolve_class_target(
    command: &mut SubmitOrder,
    cached: &OrderAny,
    cache: &Cache,
    client: ClientId,
    account: AccountId,
    peers: &[OrderAny],
) -> anyhow::Result<Option<OrderAny>> {
    let Some(target) = command.position_id else {
        anyhow::ensure!(
            !command.order_init.reduce_only,
            "class reduction requires a target"
        );
        return Ok(None);
    };
    crate::bracket::verify_netting_route(
        command,
        cached,
        cache,
        client,
        account,
        target,
        |other| {
            peers
                .iter()
                .any(|peer| peer.client_order_id() == other.client_order_id())
        },
    )?;

    if !command.order_init.reduce_only {
        if command.order_init.order_side == OrderSide::Sell
            && is_delivery(cache, command.instrument_id)
        {
            // Snapshot admission verifies the opening fill against the broker.
            // Keep this a regular covered sale so it can be resized.
            anyhow::ensure!(
                cached.order_side() == OrderSide::Sell
                    && cached.quantity() == command.order_init.quantity
                    && cache.position(&target).is_some_and(|position| position
                        .is_opposite_side(OrderSide::Sell)
                        && position.quantity >= cached.quantity()
                        && position.strategy_id == command.strategy_id
                        && position.trader_id == command.trader_id
                        && position.instrument_id == command.instrument_id
                        && position.account_id == account),
                "explicit delivery sale requires an owned long position"
            );
        } else if command.order_init.order_side == OrderSide::Sell {
            anyhow::ensure!(
                matches!(
                    cache.instrument(&command.instrument_id),
                    Some(InstrumentAny::FuturesContract(_))
                ) && cache
                    .position(&target)
                    .is_none_or(|position| position.is_closed()
                        && position.account_id == account
                        && position.trader_id == command.trader_id
                        && position.strategy_id == command.strategy_id
                        && position.instrument_id == command.instrument_id),
                "explicit futures sale entry requires a flat net position"
            );
        }
        command.position_id = None;
        return Ok(None);
    }
    anyhow::ensure!(
        command.order_init.reduce_only
            && command.order_init.order_side == cached.order_side()
            && command.order_init.quantity == cached.quantity()
            && command.strategy_id == cached.strategy_id()
            && command.instrument_id == cached.instrument_id()
            && command.trader_id == cached.trader_id(),
        "class reduction differs from cached order"
    );
    let entry = class_reduction_entry(cached, cache, client, account, target)?;
    command.position_id = None;
    command.order_init.reduce_only = false;
    Ok(Some(entry))
}

fn is_delivery(cache: &Cache, id: InstrumentId) -> bool {
    matches!(
        cache.instrument(&id),
        Some(InstrumentAny::CurrencyPair(_) | InstrumentAny::Commodity(_))
    )
}

fn delivery_sale_entry(
    cache: &Cache,
    client: ClientId,
    account: AccountId,
    order: &OrderAny,
    units: Decimal,
) -> anyhow::Result<Option<OrderAny>> {
    if order.is_reduce_only()
        || order.order_side() != OrderSide::Sell
        || !is_delivery(cache, order.instrument_id())
    {
        return Ok(None);
    }
    let external =
        nautilus_common::cache::external_netting_position_id(order.instrument_id(), account);
    let reserved = cache
        .position(&external)
        .map_or(Decimal::ZERO, |p| p.signed_qty);
    let owned = units
        .checked_sub(reserved)
        .context("delivery inventory overflow")?;
    let strategy = order.strategy_id();
    let target = nautilus_common::cache::netting_position_id(order.instrument_id(), strategy);
    anyhow::ensure!(
        !strategy.is_external()
            && cache.resolve_oms_type(strategy, Some(client)) == OmsType::Netting
            && cache
                .position_id(&order.client_order_id())
                .is_none_or(|id| *id == target)
            && order.position_id().is_none_or(|id| id == target)
            && cache
                .position(&target)
                .is_some_and(|p| p.signed_qty == owned
                    && owned > Decimal::ZERO
                    && reserved >= Decimal::ZERO),
        "delivery sale requires an owned netting position"
    );
    class_position_entry(
        order,
        cache,
        client,
        account,
        target,
        order.quantity().as_decimal(),
    )
    .map(Some)
}

fn class_reduction_entry(
    cached: &OrderAny,
    cache: &Cache,
    client: ClientId,
    account: AccountId,
    target: PositionId,
) -> anyhow::Result<OrderAny> {
    anyhow::ensure!(cached.is_reduce_only(), "expected reduce-only class order");
    class_position_entry(
        cached,
        cache,
        client,
        account,
        target,
        cached.quantity().as_decimal(),
    )
}

fn class_position_entry(
    cached: &OrderAny,
    cache: &Cache,
    client: ClientId,
    account: AccountId,
    target: PositionId,
    required: Decimal,
) -> anyhow::Result<OrderAny> {
    let position = cache.position(&target).context("class target missing")?;
    let entry = cache.try_order_owned(&position.opening_order_id)?;
    anyhow::ensure!(
        (cached.order_side() == OrderSide::Sell
            || matches!(
                cache.instrument(&cached.instrument_id()),
                Some(InstrumentAny::FuturesContract(_))
            ))
            && position.is_opposite_side(cached.order_side())
            && position.trader_id == cached.trader_id()
            && position.strategy_id == cached.strategy_id()
            && position.account_id == account
            && position.instrument_id == cached.instrument_id()
            && required > Decimal::ZERO
            && position.quantity.as_decimal() >= required
            && entry.is_closed()
            && entry.order_side() != cached.order_side()
            && entry.account_id() == Some(account)
            && entry.instrument_id() == cached.instrument_id()
            && entry.trader_id() == cached.trader_id()
            && entry.strategy_id() == cached.strategy_id()
            && entry.position_id() == Some(target)
            && cache.client_id(&position.opening_order_id) == Some(&client),
        "class reduction exceeds the owned position or lacks a settled native entry"
    );
    Ok(entry)
}

fn verify_class_entry(entry: &OrderAny, reports: &[OrderStatusReport]) -> anyhow::Result<()> {
    let mut matching = reports.iter().filter(|report| {
        report.client_order_id == Some(entry.client_order_id())
            || Some(report.venue_order_id) == entry.venue_order_id()
    });
    let report = matching
        .next()
        .context("class reduction lacks a retained entry")?;
    anyhow::ensure!(matching.next().is_none(), "ambiguous class reduction entry");
    crate::recovery::verify_order_report_identity(entry, entry.trader_id(), report)?;
    anyhow::ensure!(
        !report.order_status.is_open()
            && report.order_status == entry.status()
            && !report.reduce_only
            && entry.venue_order_id() == Some(report.venue_order_id)
            && !report.filled_qty.is_zero()
            && report.filled_qty == entry.filled_qty(),
        "class reduction entry differs from broker execution"
    );
    Ok(())
}

// Broker inventory is account-wide. Even an ordinary purchase can close
// another strategy's short or add to its long position. Require netting
// from the first order so the position can later be reduced on this route.
// A strategy's NETTING ID is shared across accounts. An account-filtered
// inventory can be empty even when another account already owns this ID.
fn derivative_netting_target(
    cache: &Cache,
    client: ClientId,
    account: AccountId,
    trader: TraderId,
    instrument: InstrumentId,
    strategy: StrategyId,
    order: ClientOrderId,
) -> anyhow::Result<PositionId> {
    let target = nautilus_common::cache::netting_position_id(instrument, strategy);
    anyhow::ensure!(
        !strategy.is_external()
            && cache.resolve_oms_type(strategy, Some(client)) == OmsType::Netting
            && cache
                .account_id_for_client(&client)
                .is_none_or(|id| *id == account)
            && cache.client_id(&order).is_none_or(|id| *id == client)
            && cache.position_id(&order).is_none_or(|id| *id == target)
            && cache.position_ref(&target).is_none_or(|position| {
                position.account_id == account
                    && position.trader_id == trader
                    && position.strategy_id == strategy
                    && position.instrument_id == instrument
                    && (!position.is_open()
                        || cache.client_id(&position.opening_order_id) == Some(&client))
            }),
        "derivative order requires an owned netting route"
    );
    Ok(target)
}

fn verify_derivative_inventory(
    cache: &Cache,
    (client, account): (ClientId, AccountId),
    positions: &[PositionRef<'_>],
    trader: TraderId,
    instrument: InstrumentId,
    strategy: StrategyId,
    order: ClientOrderId,
) -> anyhow::Result<()> {
    let target =
        derivative_netting_target(cache, client, account, trader, instrument, strategy, order)?;
    anyhow::ensure!(
        cache.client_id(&order) == Some(&client)
            && positions
                .iter()
                .filter(|p| p.is_open())
                .all(|p| p.trader_id == trader
                    && p.strategy_id == strategy
                    && p.id == target
                    && cache.client_id(&p.opening_order_id) == Some(&client)),
        "derivative order requires owned netting inventory"
    );
    Ok(())
}

fn verify_class_reductions(
    cache: &Cache,
    journal: &crate::order_journal::OrderJournal,
    trader: TraderId,
    client: ClientId,
    account: AccountId,
) -> anyhow::Result<()> {
    for request in journal.requests() {
        let intent = journal.order(request).context("missing class order")?;
        let id = intent.client_order_id();
        let order = cache.try_order_owned(&id)?;
        anyhow::ensure!(
            order.is_reduce_only() == intent.reduction.is_some(),
            "retained class reduction flag differs from cache"
        );

        let retained = if let Some(event) = intent.release_submission()
            && journal.is_profiled_contract_release(intent)
        {
            crate::recovery::verify_retained_release(intent, &order, event)?;
            Some(event)
        } else {
            intent.retained_event(&order)?
        };

        if let Some(event) = retained {
            anyhow::ensure!(
                matches!(
                    intent.instruction(),
                    OrderInstruction::LimitDay
                        | OrderInstruction::LimitIoc
                        | OrderInstruction::LimitFok
                ) && event.trader_id == trader
                    && event.account_id == account
                    && cache.client_id(&id) == Some(&client),
                "retained class order ownership differs from cache"
            );
        }

        if matches!(
            intent.family(),
            Some(InstrumentFamily::Future | InstrumentFamily::Option)
        ) && (journal.is_production_contract(request)
            || journal
                .latest(request)
                .is_none_or(|state| !state.status.is_terminal()))
        {
            verify_derivative_inventory(
                cache,
                (client, account),
                &cache.positions(None, Some(&intent.instrument()), None, Some(&account), None),
                trader,
                intent.instrument(),
                order.strategy_id(),
                id,
            )?;
        }

        if let Some(strategy) = intent.short_strategy {
            anyhow::ensure!(
                order.strategy_id() == strategy
                    && order.trader_id() == trader
                    && order.order_side() == intent.side()
                    && order.instrument_id() == intent.instrument()
                    && order.account_id().is_none_or(|id| id == account)
                    && cache.client_id(&id) == Some(&client)
                    && cache.resolve_oms_type(strategy, Some(client)) == OmsType::Netting,
                "retained short futures route differs from native cache"
            );
        }

        if let Some((strategy, target)) = intent.reduction {
            anyhow::ensure!(
                order.trader_id() == trader
                    && order.strategy_id() == strategy
                    && order.instrument_id() == intent.instrument()
                    && order.order_side() == intent.side()
                    && order.account_id().is_none_or(|id| id == account)
                    && cache.client_id(&id) == Some(&client)
                    && cache.position_id(&id) == Some(&target)
                    && order.position_id().is_none_or(|id| id == target)
                    && target
                        == nautilus_common::cache::netting_position_id(
                            intent.instrument(),
                            strategy
                        ),
                "retained class reduction target differs from cache"
            );
        }
    }
    Ok(())
}

// A terminal broker report can arrive before the first native submission
// event. Project that event on a copy, then check every already applied fill.
pub(crate) fn verify_contract_replay(
    cache: &Cache,
    journal: &crate::order_journal::OrderJournal,
    trader: TraderId,
    client: ClientId,
    account: AccountId,
    orders: &[OrderStatusReport],
    facts: &[ExecutionFillFact],
) -> anyhow::Result<Vec<Option<OrderAny>>> {
    verify_class_reductions(cache, journal, trader, client, account)?;
    let requests = journal.production_contract_requests()?;
    anyhow::ensure!(
        requests.len() == orders.len(),
        "incomplete contract inventory or unsettled group trades"
    );
    let mut seen = HashSet::new();
    let mut result = Vec::with_capacity(requests.len());
    let mut by_venue = HashMap::new();
    for fact in facts {
        by_venue
            .entry(fact.venue_order_id)
            .or_insert_with(Vec::new)
            .push(fact.clone());
    }

    for report in orders {
        anyhow::ensure!(
            seen.insert(report.client_order_id) && report.account_id == account,
            "duplicate contract or foreign account"
        );
        let facts = by_venue.remove(&report.venue_order_id).unwrap_or_default();
        result.push(verify_contract_order(
            cache, journal, trader, report, &facts,
        )?);
    }
    anyhow::ensure!(by_venue.is_empty(), "unowned trade in contract replay");
    Ok(result)
}

fn verify_contract_order(
    cache: &Cache,
    journal: &crate::order_journal::OrderJournal,
    trader: TraderId,
    report: &OrderStatusReport,
    facts: &[ExecutionFillFact],
) -> anyhow::Result<Option<OrderAny>> {
    let id = report
        .client_order_id
        .context("missing local contract identity")?;
    let mut order = cache.try_order_owned(&id)?;
    let submitted = crate::recovery::retained_submission(journal, &order, report)?
        .context("missing original contract submission")?;

    if matches!(
        order.status(),
        OrderStatus::Initialized | OrderStatus::Released
    ) {
        order.apply(OrderEventAny::Submitted(submitted))?;
    }

    if report.order_status.is_open() {
        let complete = crate::recovery::verify_active_fact_prefix(&order, trader, report, facts)?;
        return Ok(complete.then_some(order));
    }
    let settled = Cell::new(true);
    let fills = facts
        .iter()
        .cloned()
        .map(ExecutionFillFact::into_final_report)
        .collect::<anyhow::Result<Vec<_>>>()?;
    let complete = crate::recovery::verify_report_prefix_with(
        &order,
        trader,
        report,
        &fills,
        |actual, expected| {
            if !crate::recovery::inspect_fill_with_cache(cache, actual, expected)? {
                settled.set(false);
            }
            Ok(())
        },
    )?;
    Ok((complete && settled.get()).then_some(order))
}

// A netting ID survives a reopen. Check each group of orders up to flat
// against its own native cycle before considering the next purchase.
struct ContractCycles {
    closed: std::collections::VecDeque<Position>,
    units: Decimal,
    trades: usize,
}

impl ContractCycles {
    fn new(position: &Position) -> anyhow::Result<Self> {
        Ok(Self {
            closed: position.replay_closed_cycles()?.into(),
            units: Decimal::ZERO,
            trades: 0,
        })
    }

    fn record(
        &mut self,
        cache: &Cache,
        position: &Position,
        order: &OrderAny,
    ) -> anyhow::Result<submission::DerivativeOpening> {
        let cycle = self.closed.front().unwrap_or(position);
        anyhow::ensure!(
            cycle.id == position.id
                && cycle.account_id == position.account_id
                && cycle.instrument_id == position.instrument_id
                && cycle.strategy_id == position.strategy_id
                && cycle.trader_id == position.trader_id
                && cycle.events.first().is_some_and(|fill| {
                    fill.client_order_id == cycle.opening_order_id
                        && fill.order_side == OrderSide::Buy
                }),
            "invalid contract position cycle"
        );
        let opening = submission::DerivativeOpening::recovered_contract(cache, order, cycle)?;
        let filled = order.filled_qty().as_decimal();
        self.units = match order.order_side() {
            OrderSide::Buy => self.units.checked_add(filled),
            OrderSide::Sell => self.units.checked_sub(filled),
        }
        .filter(|remaining| *remaining >= Decimal::ZERO)
        .context("invalid netting position quantity")?;
        self.trades = self
            .trades
            .checked_add(order.trade_ids().len())
            .context("contract trade count overflow")?;

        if self.units.is_zero() && !self.closed.is_empty() {
            anyhow::ensure!(
                cycle.is_closed() && cycle.events.len() == self.trades,
                "incomplete closed contract cycle"
            );
            self.closed.pop_front();
            self.trades = 0;
        }
        Ok(opening)
    }

    fn verify_current(&self, position: &Position) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.closed.is_empty()
                && self.trades > 0
                && position.signed_qty == self.units
                && position.events.len() == self.trades,
            "contract netting position differs from recovered purchases"
        );
        Ok(())
    }
}

// A matching net quantity alone cannot establish that the node applied
// earlier reductions, final commissions and the other contracts in a group.
// Reuse the recovery checks before retaining a new production exit.
fn verify_settled_group_cache(
    cache: &Cache,
    journal: &crate::order_journal::OrderJournal,
    trader: TraderId,
    client: ClientId,
    account: AccountId,
) -> anyhow::Result<()> {
    let requests = journal.production_contract_requests()?;
    let mut orders = Vec::with_capacity(requests.len());
    let mut facts = Vec::new();

    for request in requests {
        let intent = journal.order(request).context("missing group submission")?;
        let state = journal
            .latest(request)
            .context("missing group observation")?;
        anyhow::ensure!(state.status.is_terminal(), "unsettled group order");
        orders.push(reports::order_report(account, intent, state)?);
        facts.extend(journal.contract_group_facts(request)?);
    }
    verify_contract_applied(
        cache,
        journal,
        trader,
        client,
        account,
        (&orders, &facts),
        false,
    )
}

// A compatible prefix permits replay, but only a complete order and its
// original netting position permit publication of the broker wallet.
fn verify_contract_applied(
    cache: &Cache,
    journal: &crate::order_journal::OrderJournal,
    trader: TraderId,
    client: ClientId,
    account: AccountId,
    (orders, facts): (&[OrderStatusReport], &[ExecutionFillFact]),
    reserving: bool,
) -> anyhow::Result<()> {
    let mut positions = HashMap::new();

    let replay = verify_contract_replay(cache, journal, trader, client, account, orders, facts)?;
    for (order, report) in replay.into_iter().zip(orders) {
        if reserving && order.is_none() && report.order_status == OrderStatus::Accepted {
            let id = report
                .client_order_id
                .context("missing reservation client")?;
            anyhow::ensure!(
                report.filled_qty.is_zero()
                    && cache.try_order(&id)?.status() == OrderStatus::Submitted
                    && cache.venue_order_id(&id).is_none()
                    && cache.client_order_id(&report.venue_order_id).is_none(),
                "invalid contract reservation before acceptance"
            );
            continue;
        }
        let order = order.context("production contract replay incomplete")?;
        if matches!(
            order.status(),
            OrderStatus::Accepted | OrderStatus::PartiallyFilled
        ) {
            let venue = order
                .venue_order_id()
                .context("missing working contract venue")?;
            anyhow::ensure!(
                cache.venue_order_id(&order.client_order_id()) == Some(&venue)
                    && cache.client_order_id(&venue) == Some(&order.client_order_id()),
                "working contract venue mapping differs from cache"
            );
        }

        if !order.filled_qty().is_zero() {
            let target = nautilus_common::cache::netting_position_id(
                order.instrument_id(),
                order.strategy_id(),
            );
            let position = cache
                .position(&target)
                .context("missing recovered contract position")?;
            anyhow::ensure!(
                order.position_id() == Some(target),
                "contract order has no matching netting position"
            );
            anyhow::ensure!(
                cache.position_id(&order.client_order_id()) == Some(&target),
                "contract order missing from netting position index"
            );
            anyhow::ensure!(
                position.account_id == account
                    && position.instrument_id == order.instrument_id()
                    && position.strategy_id == order.strategy_id()
                    && position.trader_id == trader,
                "recovered contract position differs from local purchase"
            );
            let cycles = match positions.entry(target) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(ContractCycles::new(&position)?)
                }
            };
            cycles
                .record(cache, &position, &order)?
                .verify(orders, facts)?;
        }
    }

    for (target, cycles) in positions {
        let position = cache
            .position(&target)
            .context("missing contract group position")?;
        cycles.verify_current(&position)?;
    }
    Ok(())
}

fn verify_class_working_orders(
    cache: &Cache,
    trader: TraderId,
    client: ClientId,
    account: AccountId,
    reports: &[OrderStatusReport],
    facts: &[ExecutionFillFact],
    recovery: Option<&crate::order_journal::OrderJournal>,
) -> anyhow::Result<()> {
    for report in reports {
        if !report.order_status.is_open() {
            continue;
        }
        let id = report
            .client_order_id
            .context("missing working class order ID")?;
        let mut order = cache.try_order_owned(&id)?;

        if let Some(journal) = recovery {
            let request = journal
                .request_for_client(id)
                .context("missing class recovery request")?;

            if order.status() == OrderStatus::Initialized
                || order.status() == OrderStatus::Released
                    && journal.is_production_contract(request)
            {
                let event = crate::recovery::retained_submission(journal, &order, report)?
                    .context("missing class order submission")?;
                order.apply(OrderEventAny::Submitted(event))?;
            }

            if order.status() == OrderStatus::Released {
                journal.verify_class_reservation(request)?;
                let intent = journal.submission_intent(request)?;
                let event = intent
                    .release_submission()
                    .context("missing working release")?;
                crate::recovery::verify_retained_release(intent, &order, event)?;
                anyhow::ensure!(
                    event.account_id == account && event.trader_id == trader,
                    "working release ownership mismatch"
                );
                order.apply(OrderEventAny::Submitted(event))?;
            }

            if journal.replacement_target(request).is_some() {
                anyhow::ensure!(
                    cache.client_id(&id) == Some(&client)
                        && order.trader_id() == trader
                        && order.account_id() == Some(account),
                    "class replacement recovery ownership mismatch"
                );

                project_replacement(journal, request, &mut order, report)?;
            }
        }

        anyhow::ensure!(
            report.account_id == account
                && cache.client_id(&id) == Some(&client)
                && matches!(
                    order.status(),
                    OrderStatus::Submitted
                        | OrderStatus::Accepted
                        | OrderStatus::PartiallyFilled
                        | OrderStatus::PendingCancel
                        | OrderStatus::PendingUpdate
                )
                && order.is_reduce_only() == report.reduce_only,
            "working class order ownership or state mismatch"
        );
        let prefix: Vec<_> = facts
            .iter()
            .filter(|fact| fact.venue_order_id == report.venue_order_id)
            .cloned()
            .collect();
        let complete = crate::recovery::verify_active_fact_prefix(&order, trader, report, &prefix)?;
        anyhow::ensure!(
            report.filled_qty.is_zero() || recovery.is_some() || complete,
            "working class fills not applied to native order"
        );
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum InventoryCheck<'a> {
    LocalContract(&'a crate::order_journal::OrderJournal),
    ContractReservation(&'a crate::order_journal::OrderJournal),
    Current,
    ObserverStartup(&'a [OrderStatusReport]),
    RetainedPurchases,
    PendingDelivery,
    Replacement(&'a crate::order_journal::OrderJournal),
}

fn verify_delivery_opening(
    position: &Position,
    trader: TraderId,
    facts: &[ExecutionFillFact],
) -> anyhow::Result<()> {
    use nautilus_model::position::PositionReplayEvent;

    anyhow::ensure!(
        position.strategy_id.is_external()
            && position.trader_id == trader
            && position.fill_voids.is_empty()
            && position.replay_events.len() == facts.len(),
        "delivery opening position ownership or history mismatch"
    );

    for (event, fact) in position.replay_events.iter().zip(facts) {
        let PositionReplayEvent::Filled(fill) = event else {
            anyhow::bail!("unexpected delivery opening adjustment");
        };
        anyhow::ensure!(
            fill.reconciliation
                && fill.strategy_id == position.strategy_id
                && fill.trader_id == trader
                && fill.position_id == Some(position.id),
            "delivery opening execution ownership mismatch"
        );
        crate::recovery::match_fill(fill, &fact.clone().into_final_report()?)?;
    }
    let mut rebuilt = position.clone();
    let (changed, _) = rebuilt.repair_financial_projection()?;
    anyhow::ensure!(!changed, "delivery opening financial projection changed");
    Ok(())
}

fn other_inventory(
    cache: &Cache,
    trader: TraderId,
    account: AccountId,
    selected: InstrumentId,
) -> anyhow::Result<HashMap<InstrumentId, Decimal>> {
    let mut other = HashMap::new();

    for position in cache.positions(None, None, None, Some(&account), None) {
        anyhow::ensure!(
            position.trader_id == trader,
            "unscoped native class position"
        );

        if position.instrument_id != selected {
            let units = other.entry(position.instrument_id).or_insert(Decimal::ZERO);
            *units = units
                .checked_add(position.signed_qty)
                .context("class inventory overflow")?;
        }
    }
    Ok(other)
}

fn verify_other_inventory(
    scope: &ClassScope,
    cut: &ClassCut,
    other: &HashMap<InstrumentId, Decimal>,
) -> anyhow::Result<()> {
    for id in other.keys() {
        scope.listing(*id)?;
    }

    for item in scope.instruments() {
        let id = item.manifest.mapping.instrument;
        if id != scope.instrument() {
            anyhow::ensure!(
                scoped_units(scope, cut, item)? == other.get(&id).copied().unwrap_or_default(),
                "other delivery position changed before command"
            );
        }
    }
    Ok(())
}

fn scoped_units(
    scope: &ClassScope,
    cut: &ClassCut,
    item: &VerifiedInstrument,
) -> anyhow::Result<Decimal> {
    if scope.listings.is_empty() {
        return Ok(cut.units);
    }

    if let Some(contracts) = &cut.sandbox_contracts {
        return Ok(contracts
            .get(&item.manifest.mapping.instrument)
            .copied()
            .unwrap_or_default());
    }

    if scope.is_derivative() {
        let inventory = cut
            .production_inventory
            .as_ref()
            .context("missing production derivative inventory")?;
        return Ok(inventory
            .holdings
            .iter()
            .find(|h| h.instrument == item.manifest.mapping.instrument)
            .map_or(Decimal::ZERO, |h| Decimal::from(h.quantity)));
    }
    let asset = crate::accounts::delivery_asset(item)?;
    let balance = cut
        .balances
        .iter()
        .find(|row| row.currency == asset)
        .context("missing native delivery wallet")?;
    Ok(balance.total.as_decimal())
}

// Before replay, reserve both missing fills and any broker leaves. After
// replay only the leaves remain. A settled terminal order no longer owns
// the netting ID, which may now refer to a different position.
fn verify_derivative_exits(
    cache: &Cache,
    client: ClientId,
    account: AccountId,
    reports: &[OrderStatusReport],
    facts: &[ExecutionFillFact],
) -> anyhow::Result<()> {
    let mut reserved = HashMap::new();

    for report in reports.iter().filter(|row| row.reduce_only) {
        let id = report
            .client_order_id
            .context("missing derivative reduction ID")?;
        let order = cache.try_order_owned(&id)?;
        let filled = report.filled_qty.as_decimal();
        let committed = if report.order_status.is_open() {
            anyhow::ensure!(
                report.quantity > report.filled_qty,
                "invalid working derivative remainder"
            );
            report.quantity.as_decimal()
        } else {
            filled
        };
        let cached = order.filled_qty().as_decimal();
        anyhow::ensure!(cached <= filled, "derivative reduction execution regressed");

        if committed == cached {
            continue;
        }
        let required = committed
            .checked_sub(cached)
            .context("derivative exit quantity overflow")?;
        let target =
            nautilus_common::cache::netting_position_id(order.instrument_id(), order.strategy_id());
        anyhow::ensure!(
            order.is_reduce_only()
                && cache.client_id(&id) == Some(&client)
                && cache.position_id(&id) == Some(&target)
                && order
                    .position_id()
                    .is_none_or(|position| position == target)
                && !order.strategy_id().is_external()
                && cache.resolve_oms_type(order.strategy_id(), Some(client)) == OmsType::Netting,
            "derivative reduction lost its netting route"
        );
        let Some(OrderEventAny::Initialized(original)) = order.events_ref().first() else {
            anyhow::bail!("missing derivative exit initialization");
        };
        let total = reserved.entry(target).or_insert(Decimal::ZERO);
        *total = total
            .checked_add(required)
            .context("derivative exit quantity overflow")?;
        let entry = class_position_entry(&order, cache, client, account, target, *total)?;
        verify_class_entry(&entry, reports)?;
        submission::DerivativeOpening::for_reduction(cache, &entry, original.ts_init)?
            .context("missing derivative opening")?
            .verify(reports, facts)?;
    }
    Ok(())
}

fn native_inventory(
    cache: &CacheView,
    scope: &ClassScope,
    account: AccountId,
    trader: TraderId,
    client: ClientId,
    cut: &ClassCut,
    check: InventoryCheck<'_>,
) -> anyhow::Result<AccountAny> {
    let cache = cache.try_borrow()?;
    verify_class_working_orders(
        &cache,
        trader,
        client,
        account,
        &cut.orders,
        &cut.facts,
        match check {
            InventoryCheck::Replacement(journal) => Some(journal),
            _ => None,
        },
    )?;

    if scope.is_derivative() {
        verify_derivative_exits(&cache, client, account, &cut.orders, &cut.facts)?;
    }

    if let InventoryCheck::ObserverStartup(reports) = check {
        anyhow::ensure!(
            cut.production_inventory.is_some() && cut.orders.is_empty() && cut.facts.is_empty(),
            "expected quiet production account"
        );
        crate::provider::ReconciledDays::verify_startup_cancellations(
            &cache, trader, client, account, reports,
        )?;
    } else if matches!(check, InventoryCheck::RetainedPurchases) {
        anyhow::ensure!(
            scope.is_derivative() && cut.production_inventory.is_some() && cut.facts.is_empty(),
            "expected production derivative observer"
        );
        crate::provider::ReconciledDays::verify_startup_purchases(
            &cache,
            trader,
            client,
            account,
            &cut.orders,
        )?;
    } else {
        if let InventoryCheck::LocalContract(journal)
        | InventoryCheck::ContractReservation(journal) = check
        {
            verify_contract_applied(
                &cache,
                journal,
                trader,
                client,
                account,
                (&cut.orders, &cut.facts),
                matches!(check, InventoryCheck::ContractReservation(_)),
            )?;
        } else if scope.is_derivative()
            && cut.production_inventory.is_some()
            && cut.orders.iter().any(|row| row.order_status.is_open())
        {
            let retained =
                crate::provider::ReconciledDays::capture_owned(&cache, trader, client, account)?;
            anyhow::ensure!(
                retained.covers_purchases(&cut.orders),
                "working observer purchases differ from native acceptances"
            );
        }

        for order in cache.orders_open_refs(None, None, None, Some(&account), None) {
            anyhow::ensure!(
                cut.orders.iter().any(|report| report.order_status.is_open()
                    && report.client_order_id == Some(order.client_order_id())),
                "native working order missing from class inventory"
            );
        }
    }
    let native = cache
        .account(&account)
        .context("missing scoped native account")?;
    anyhow::ensure!(
        native.account_type() == scope.account_type()
            && !Account::calculated_account_state(&*native)
            && native.base_currency() == scope.base_currency(),
        "scoped native account configuration mismatch"
    );

    if let Some(retained) = native.last_event() {
        cut.verify_evidence(&retained)?;
    }
    let positions = cache.positions(None, None, None, Some(&account), None);
    anyhow::ensure!(
        positions.iter().all(|position| position.trader_id == trader
            && scope.listing(position.instrument_id).is_ok()),
        "unscoped native position"
    );

    for item in scope.instruments() {
        let instrument = item.manifest.mapping.instrument;
        let facts: Vec<_> = cut
            .opening
            .iter()
            .filter(|fact| fact.instrument_id == instrument)
            .cloned()
            .collect();

        if !facts.is_empty() {
            let id = nautilus_common::cache::external_netting_position_id(instrument, account);
            let external = cache
                .position(&id)
                .context("missing delivery opening position")?;
            verify_delivery_opening(&external, trader, &facts)?;
        }
        let held = positions
            .iter()
            .filter(|position| position.instrument_id == instrument)
            .try_fold(Decimal::ZERO, |sum, position| {
                sum.checked_add(position.signed_qty)
            })
            .context("delivery inventory overflow")?;

        let expected = scoped_units(scope, cut, item)?;
        if let Some(delivery) = cut.deliveries.get(&instrument) {
            let mut settled = positions
                .iter()
                .filter(|position| position.instrument_id == instrument && position.is_settled());
            let closed = settled.next();
            anyhow::ensure!(
                expected.is_zero() && settled.next().is_none()
                    && closed.is_none_or(|position| delivery.matches_settled_position(account, position)),
                "native option settlement conflicts with the broker delivery"
            );

            if held.is_zero() {
                anyhow::ensure!(closed.is_some(), "native option settlement is missing");
            } else {
                anyhow::ensure!(
                    matches!(check, InventoryCheck::PendingDelivery)
                        && closed.is_none()
                        && held == delivery.signed_qty,
                    "native option exposure differs from broker settlement"
                );
            }
        } else {
            anyhow::ensure!(
                held == expected,
                "native class position differs from broker operations: native={held}, broker={expected}"
            );
        }
    }

    for fact in &cut.facts {
        let id = fact
            .client_order_id
            .context("missing scoped execution client ID")?;
        let order = cache.try_order_owned(&id)?;
        let events = order.events();
        let mut fills = events.iter().filter_map(|event| match event {
            OrderEventAny::Filled(fill) if fill.trade_id == fact.trade_id => Some(fill),
            _ => None,
        });
        let actual = fills.next().context("missing native class execution")?;
        anyhow::ensure!(
            fills.next().is_none(),
            "duplicate native class execution for {id}"
        );

        if fact.commission == FillCommission::Unknown {
            crate::recovery::verify_active_fill(actual, fact)?;
            let fragments: Vec<_> = positions
                .iter()
                .flat_map(|position| position.fill_fragments(id, fact.trade_id))
                .collect();
            let [fragment] = fragments.as_slice() else {
                anyhow::bail!("working class trade requires one native netting fragment");
            };
            anyhow::ensure!(
                fragment.event_id == actual.event_id
                    && fragment.strategy_id == order.strategy_id()
                    && fragment.trader_id == trader,
                "working class position fill has different provenance"
            );
            crate::recovery::verify_active_fill(fragment, fact)?;
            continue;
        }
        let expected = fact.clone().into_final_report()?;
        crate::recovery::match_fill_with_cache(&cache, actual, &expected)?;
    }
    Ok(native.cloned())
}

enum LifecycleUpdate {
    Account(Box<ClassCut>),
    Orders(crate::provider::ReconciledDays, Vec<OrderStatusReport>),
}

// A strategy can probe a reconciled DAY even though the observer has
// no local submission journal entry. Bind each probe to the next read.
#[derive(Debug, Default)]
struct DayQueries(HashMap<ClientOrderId, VenueOrderId>);

impl DayQueries {
    fn request(&mut self, cmd: &QueryOrder, order: &OrderAny) -> anyhow::Result<()> {
        let venue = order
            .venue_order_id()
            .context("missing observed DAY venue")?;
        anyhow::ensure!(
            order.status() == OrderStatus::Accepted
                && cmd.venue_order_id.is_none_or(|id| id == venue)
                && self
                    .0
                    .get(&cmd.client_order_id)
                    .is_none_or(|id| *id == venue),
            "unexpected observer DAY query target"
        );
        self.0.insert(cmd.client_order_id, venue);
        Ok(())
    }

    fn selects(&self, report: &OrderStatusReport) -> bool {
        report
            .client_order_id
            .is_some_and(|id| self.0.get(&id) == Some(&report.venue_order_id))
    }
}

type PendingLifecycleCut = (
    ClassAdmission,
    DayQueries,
    tokio::sync::oneshot::Receiver<anyhow::Result<LifecycleUpdate>>,
);

struct LifecyclePoll {
    local_contracts: LocalContracts,
    cache: CacheView,
    owner: std::sync::Weak<tokio::sync::Mutex<SandboxOrderClient>>,
    client: TBankClient,
    scope: ClassScope,
    trader: TraderId,
    account: AccountId,
    client_id: ClientId,
    admission: Arc<ClassGate>,
    commands: Arc<tokio::sync::Mutex<()>>,
    requested_at: Rc<Cell<Option<UnixNanos>>>,
    day_queries: Rc<RefCell<DayQueries>>,
    bond_reference: Arc<RwLock<VerifiedInstrument>>,
    list_sync: submission::ListSync,
    amendment_sync: amendment::AmendmentSync,
    spawner: TaskSpawner,
    sender: EventSender<ExecutionEvent>,
    next: Cell<u64>,
    pending: RefCell<Option<PendingLifecycleCut>>,
}

// Commands and lifecycle reads can finish out of order. Never move the
// quote backwards or assign a new timestamp to a retained observation.
fn retain_bond_reference(
    reference: &RwLock<VerifiedInstrument>,
    verified: &VerifiedInstrument,
) -> anyhow::Result<()> {
    if verified.manifest.family != InstrumentFamily::Bond {
        return Ok(());
    }
    let mut previous = reference
        .write()
        .map_err(|_| anyhow::anyhow!("bond reference lock poisoned"))?;
    anyhow::ensure!(
        previous.manifest.mapping.instrument == verified.manifest.mapping.instrument
            && previous.manifest.mapping.uid == verified.manifest.mapping.uid
            && previous.observed_at <= verified.observed_at
            && (previous.observed_at != verified.observed_at
                || previous.bond_accrued()? == verified.bond_accrued()?),
        "bond reference identity, time or accrued interest conflict"
    );
    *previous = verified.clone();
    Ok(())
}

impl LifecyclePoll {
    fn tick(&self) -> anyhow::Result<()> {
        let admission = self.admission.state();
        if matches!(admission, ClassAdmission::Offline | ClassAdmission::Halted)
            || self.spawner.cancellation_token().is_cancelled()
        {
            return Ok(());
        }

        if self
            .amendment_sync
            .answer(&self.cache, self.client_id, self.account)?
            || self
                .list_sync
                .answer(&self.cache, self.client_id, self.account)?
        {
            return Ok(());
        }
        let mut pending = self.pending.borrow_mut();
        if let Some((started, queries, receiver)) = pending.as_mut() {
            if *started != admission {
                *pending = None;
                self.next.set(0);
                return Ok(());
            }

            match receiver.try_recv() {
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => return Ok(()),
                Err(tokio::sync::oneshot::error::TryRecvError::Closed) => *pending = None,
                Ok(result) => {
                    let queries = std::mem::take(queries);
                    *pending = None;
                    return match result? {
                        LifecycleUpdate::Account(cut) => self.publish(&cut, admission, &queries),
                        LifecycleUpdate::Orders(prior, reports) => {
                            self.publish_limits(&prior, reports, &queries)
                        }
                    };
                }
            }
        }
        let now = clock().as_u64();

        if admission == ClassAdmission::Ready
            && now < self.next.get()
            && self.requested_at.get().is_none()
            && self.day_queries.borrow().0.is_empty()
        {
            return Ok(());
        }
        // Leave time for the request and the next timer tick before an
        // open bond mark expires. Late responses still fail the age check.
        let interval = if self.scope.verified.manifest.family == InstrumentFamily::Bond {
            (self.scope.max_age_ns / 2).min(30_000_000_000)
        } else {
            30_000_000_000
        };
        self.next.set(now.saturating_add(interval));
        let refresh = if admission == ClassAdmission::Ready && self.requested_at.get().is_none() {
            ClassRefresh::Current
        } else {
            ClassRefresh::Full
        };
        let observer = if self.client.environment() == Environment::Production
            && self.scope.is_derivative()
            && !self.local_contracts.active()
            && admission == ClassAdmission::Ready
        {
            let cache = self.cache.try_borrow()?;
            Some(crate::provider::ReconciledDays::capture_owned(
                &cache,
                self.trader,
                self.client_id,
                self.account,
            )?)
        } else {
            None
        };
        let probing = !self.day_queries.borrow().0.is_empty();
        let (send_cut, receive_cut) = tokio::sync::oneshot::channel();
        let client = self.client.clone();
        let mut scope = self.scope.clone();
        let account = self.account;
        let owner = self
            .owner
            .upgrade()
            .context("class execution client disposed")?;
        let bond_reference = Arc::clone(&self.bond_reference);
        self.spawner
            .spawn_named("tbank-lifecycle-refresh", async move {
                let result = async {
                    // A long order reconciliation must not starve RiskEngine
                    // of fresh accrued interest. Only the account cut needs
                    // exclusive access to the order journal.
                    if scope.verified.manifest.family == InstrumentFamily::Bond {
                        scope.verified = scope.verified.refreshed(&client, &scope.book).await?;
                        retain_bond_reference(&bond_reference, &scope.verified)?;
                    }
                    let mut owner = if probing {
                        tokio::time::timeout(Duration::from_nanos(scope.max_age_ns), owner.lock())
                            .await
                            .context("observer DAY query timed out waiting for broker access")?
                    } else {
                        owner.try_lock().context("sandbox order lane busy")?
                    };

                    if let Some(prior) = observer
                        && owner.journal().requests().is_empty()
                    {
                        // A quiet account still needs its normal wallet cut.
                        // Never infer that cut from a list of working orders.
                        if !prior.is_empty()
                            || !crate::reconciliation::read_active_orders(
                                &client,
                                owner.journal().account(),
                            )
                            .await?["orders"]
                                .as_array()
                                .context("missing active orders")?
                                .is_empty()
                        {
                            let reports =
                                scope.read_observer_limits(&client, &owner, &prior).await?;
                            if prior.covers_purchases(&reports) {
                                let (cut, _) = scope
                                    .working_observer_cut(
                                        &client,
                                        &owner,
                                        &prior,
                                        &reports,
                                        &HashSet::new(),
                                    )
                                    .await?;
                                return Ok(LifecycleUpdate::Account(Box::new(cut)));
                            }

                            if !reports.is_empty() {
                                return Ok(LifecycleUpdate::Orders(prior, reports));
                            }
                        }
                    }
                    let cut = scope
                        .reconcile(&client, &mut owner, account, refresh)
                        .await?;
                    Ok(LifecycleUpdate::Account(Box::new(cut)))
                }
                .await;
                let _ = send_cut.send(result);
            })?;
        // Requests arriving after dispatch stay queued for the next broker read.
        *pending = Some((admission, self.day_queries.take(), receive_cut));
        Ok(())
    }

    fn publish_limits(
        &self,
        prior: &crate::provider::ReconciledDays,
        reports: Vec<OrderStatusReport>,
        queries: &DayQueries,
    ) -> anyhow::Result<()> {
        let _command = reserve_command(&self.commands)?;
        let cache = self.cache.try_borrow()?;
        anyhow::ensure!(
            self.admission.state() == ClassAdmission::Ready
                && !self.local_contracts.active()
                && *prior
                    == crate::provider::ReconciledDays::capture_owned(
                        &cache,
                        self.trader,
                        self.client_id,
                        self.account
                    )?,
            "observer cache changed during order refresh"
        );
        let now = clock().as_u64();
        let mut events = Vec::new();

        let mut canceled = false;

        for report in reports {
            anyhow::ensure!(
                report.account_id == self.account
                    && cache.instrument(&report.instrument_id).is_some()
                    && now
                        .checked_sub(report.ts_last.as_u64())
                        .is_some_and(|age| age <= self.scope.max_age_ns),
                "stale or out-of-scope external DAY report"
            );

            if prior.should_publish(&cache, &report)? || queries.selects(&report) {
                canceled |= report.order_status == OrderStatus::Canceled;
                events.push(ExecutionEvent::Report(ExecutionReport::Order(Box::new(
                    report,
                ))));
            }
        }
        drop(cache);

        for event in events {
            send(&self.sender, event)?;
        }

        if canceled {
            // Refresh released collateral after the engine consumes the events.
            self.next.set(0);
        }
        Ok(())
    }

    fn publish(
        &self,
        cut: &ClassCut,
        admission: ClassAdmission,
        queries: &DayQueries,
    ) -> anyhow::Result<()> {
        let requested =
            cut.answers_query(self.requested_at.get(), clock(), self.scope.max_age_ns)?;
        // Never allow an older read to undo a later cancellation or a shutdown.
        let _command = reserve_command(&self.commands)?;
        let lane = self
            .owner
            .upgrade()
            .context("class execution client disposed")?;
        let owner = lane.try_lock().context("class order lane busy")?;
        anyhow::ensure!(
            self.admission.state() == admission,
            "class admission changed"
        );

        if self.local_contracts.active() {
            match publish_contract_replay(
                &self.cache,
                &self.scope,
                owner.journal(),
                (self.trader, self.client_id, self.account),
                cut,
                &self.sender,
            )? {
                ContractReplay::Published => {
                    self.next.set(0);
                    return Ok(());
                }
                ContractReplay::Waiting => return Ok(()),
                ContractReplay::Applied => {}
            }
        }
        let accepted_at = if let ClassAdmission::Recovering(request) = admission {
            let journal = owner.journal();
            journal.require_consistent_executions()?;
            let intent = journal.order(request).context("missing class submission")?;
            let client_order_id = intent.client_order_id();
            let latest = journal
                .latest(request)
                .context("missing class submission status")?;
            let report = cut
                .orders
                .iter()
                .find(|row| row.client_order_id == Some(client_order_id))
                .context("class submission not covered by broker inventory")?;
            let current = reports::order_report(self.account, intent, latest)?;
            anyhow::ensure!(
                journal.current_query_request(client_order_id, Some(report.venue_order_id))?
                    == request
                    && current.order_status == report.order_status
                    && current.filled_qty == report.filled_qty
                    && current.ts_accepted == report.ts_accepted
                    && current.venue_order_id == report.venue_order_id,
                "class submission changed since reconciliation"
            );
            let cache = self.cache.try_borrow()?;

            // Recovery on a running node can publish a replacement or a
            // fill before the next account snapshot reaches native_inventory.
            if self.scope.is_derivative() {
                verify_derivative_exits(
                    &cache,
                    self.client_id,
                    self.account,
                    &cut.orders,
                    &cut.facts,
                )?;
            }

            let update = if journal.replacement_target(request).is_some() {
                pending_replacement_update(
                    journal,
                    &cache,
                    self.trader,
                    self.client_id,
                    report,
                    request,
                )?
            } else {
                None
            };

            if report.order_status == OrderStatus::Accepted
                && report.filled_qty.is_zero()
                && (update.is_some()
                    || cache.try_order(&client_order_id)?.status() == OrderStatus::Submitted)
            {
                drop(cache);
                let check = if update.is_some() {
                    InventoryCheck::Replacement(journal)
                } else {
                    InventoryCheck::Current
                };
                let native = native_inventory(
                    &self.cache,
                    &self.scope,
                    self.account,
                    self.trader,
                    self.client_id,
                    cut,
                    check,
                )?;
                let last = native
                    .last_event()
                    .context("missing native account state")?;
                anyhow::ensure!(last.ts_event <= cut.at, "stale order reservation");
                return publish_resting_order(
                    report,
                    update,
                    cut.account_state(self.account, &self.scope),
                    &self.sender,
                );
            }

            if let Some(update) = update {
                send(
                    &self.sender,
                    ExecutionEvent::Order(OrderEventAny::Updated(update)),
                )?;
                return Ok(());
            }
            let facts = cut
                .facts
                .iter()
                .filter(|fact| fact.client_order_id == Some(client_order_id))
                .cloned()
                .collect();

            if !recover_submission(
                &cache,
                self.trader,
                self.client_id,
                self.account,
                report,
                facts,
                &self.sender,
            )? {
                return Ok(());
            }
            Some(report.ts_accepted)
        } else {
            None
        };
        let native = native_inventory(
            &self.cache,
            &self.scope,
            self.account,
            self.trader,
            self.client_id,
            cut,
            if self.local_contracts.active() {
                InventoryCheck::LocalContract(owner.journal())
            } else if accepted_at.is_none() {
                InventoryCheck::PendingDelivery
            } else {
                InventoryCheck::Current
            },
        )?;
        let last = native
            .last_event()
            .context("missing native account state")?;

        if last.ts_event > cut.at {
            return Ok(());
        }

        if !cut.deliveries.is_empty() {
            let pending = {
                let cache = self.cache.try_borrow()?;
                cut.deliveries
                    .values()
                    .filter(|delivery| {
                        cache
                            .positions_open_refs(
                                None,
                                Some(&delivery.close.instrument_id),
                                None,
                                Some(&self.account),
                                None,
                            )
                            .iter()
                            .any(|position| position.signed_qty > Decimal::ZERO)
                    })
                    .cloned()
                    .collect::<Vec<_>>()
            };

            if !pending.is_empty() {
                // Cash is published on a later pass only after the position close is in the cache.
                let mut status = ExecutionMassStatus::new(
                    self.client_id,
                    self.account,
                    self.scope.instrument().venue,
                    cut.at,
                    None,
                );
                status.set_option_deliveries(pending);
                send(
                    &self.sender,
                    ExecutionEvent::Report(ExecutionReport::MassStatus(Box::new(status))),
                )?;
                self.next.set(0);
                return Ok(());
            }
        }
        // A fully covered working purchase takes the wallet path. Return
        // only explicitly requested acceptances after native validation.
        for report in cut.orders.iter().filter(|row| queries.selects(row)) {
            send(
                &self.sender,
                ExecutionEvent::Report(ExecutionReport::Order(Box::new(report.clone()))),
            )?;
        }
        let state = cut.account_state(self.account, &self.scope);

        let applied = accepted_at.is_some_and(|at| {
            let balances = native.balances();
            submission_wallet_applied(&last, &state, at)
                && balances.len() == cut.balances.len()
                && cut
                    .balances
                    .iter()
                    .all(|row| balances.get(&row.currency) == Some(row))
        });

        if last.ts_event < state.ts_event
            && (requested
                || last.balances != state.balances
                || last.info != state.info
                || (accepted_at.is_some() && !applied))
        {
            send(&self.sender, ExecutionEvent::Account(state))?;

            if requested {
                self.requested_at.set(None);
            }
        }

        if applied {
            anyhow::ensure!(
                self.admission.transition(admission, ClassAdmission::Ready),
                "class recovery superseded"
            );
            log::info!("T-Bank class submission reconciled against native orders and account");
        }
        Ok(())
    }
}

#[async_trait(?Send)]
impl ExecutionClient for ClassExecutionClient {
    fn is_connected(&self) -> bool {
        self.connected
    }
    fn client_id(&self) -> ClientId {
        self.id
    }
    fn account_id(&self) -> AccountId {
        self.account
    }
    fn venue(&self) -> Venue {
        self.scope.instrument().venue
    }
    fn oms_type(&self) -> OmsType {
        OmsType::Netting
    }
    fn requires_netting_reduction_target(&self) -> bool {
        self.scope.is_derivative() && !self.submission_disabled()
    }
    fn get_account(&self) -> Option<AccountAny> {
        self.cache
            .try_borrow()
            .ok()?
            .account(&self.account)
            .map(|account| account.cloned())
    }
    fn order_release_check(&self) -> Option<OrderReleaseCheck> {
        let node_clock = Rc::downgrade(&self.node_clock);
        // A release requires exclusive admission. Check before the emulator
        // consumes the trigger. Submission still reserves the lane and checks
        // a fresh broker cut independently.
        let contracts = if self.scope.is_derivative() && !self.scope.multiple_contracts() {
            Arc::from(self.scope.instruments())
        } else {
            Arc::clone(&self.scope.listings)
        };
        let client = self.id;
        let multiple = self.scope.multiple_contracts();
        let mode = self.derivative_mode;
        let triggers = self.contract_triggers;
        let production = self.observes_production_derivative();
        let anchor = self.scope.instrument();
        let enabled = (self.client.environment() == Environment::Sandbox || production)
            && !self.submission_disabled();
        let account = self.account;
        let trader = self.trader;
        let admission = Arc::downgrade(&self.admission);
        let commands = Arc::downgrade(&self.commands);
        let owner = self.owner.as_ref().map_or_default(Arc::downgrade);
        let instruments: HashMap<_, _> = self
            .scope
            .instruments()
            .iter()
            .map(|item| {
                let window = self.scope.is_derivative().then(|| {
                    crate::provider::DerivativeTradingWindow::from_listing(
                        &item.source["instrument"],
                    )
                    .ok()
                });
                (item.manifest.mapping.instrument, window)
            })
            .collect();
        let bond = self
            .reported_bond_instrument()
            .map(|_| Arc::downgrade(&self.bond_reference));
        let max_age = self.scope.max_age_ns;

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

            let Some(derivative) = instruments.get(&order.instrument_id()) else {
                return false;
            };
            let now = clock();

            let closing = order.is_reduce_only();
            // A strategy can ask before submitting a fresh direct limit. An
            // emulator release always follows the original trigger checks.
            let direct = derivative.is_some()
                && order.status() == OrderStatus::Initialized
                && order.emulation_trigger().is_none()
                && order.events_ref().len() == 1
                && !cache.order_exists(&order.client_order_id());

            if !enabled
                || production
                    && !direct
                    && (order.instrument_id() != anchor
                        || closing != (order.order_side() == OrderSide::Sell)
                        || !triggers.requires(order.order_side())
                        || !submission::standalone_contract_trigger(cache, order, mode)
                        || !closing
                            && !cache
                                .positions_open(None, None, None, Some(&account), None)
                                .is_empty())
                || derivative.is_some_and(|window| window.is_none_or(|value| !value.contains(now)))
                || order.trader_id() != trader
                || derivative.is_some()
                    && (derivative_netting_target(
                        cache,
                        client,
                        account,
                        trader,
                        order.instrument_id(),
                        order.strategy_id(),
                        order.client_order_id(),
                    )
                    .is_err()
                        || !direct
                            && order.is_reduce_only()
                            && submission::protective_opening(cache, order, client, account)
                                .is_err())
                || multiple
                    && !direct
                    && (!submission::standalone_contract_trigger(cache, order, mode)
                        || !order.is_reduce_only()
                            && cache
                                .positions(
                                    None,
                                    Some(&order.instrument_id()),
                                    None,
                                    Some(&account),
                                    None,
                                )
                                .iter()
                                .any(|position| position.signed_qty < Decimal::ZERO))
                || !admission
                    .upgrade()
                    .is_some_and(|gate| gate.state() == ClassAdmission::Ready)
                || cache.account(&account).is_none()
                || cache.has_orders_open(None, None, None, Some(&account), None)
                    && !(direct
                        && !closing
                        && mode.allows_day()
                        && order.time_in_force() == TimeInForce::Day
                        && (production || multiple))
                || cache.has_orders_inflight(None, None, None, Some(&account), None)
            {
                return false;
            }
            let Some(lane) = commands.upgrade() else {
                return false;
            };
            let Ok(_permit) = lane.try_lock() else {
                return false;
            };
            let Some(owner) = owner.upgrade() else {
                return false;
            };
            let Ok(owner) = owner.try_lock() else {
                return false;
            };
            let journal = owner.journal();

            if direct && (production || multiple || owner.derivative_risk.is_some()) {
                return owner.contract_triggers == triggers
                    && owner.derivative_mode == mode
                    && submission::check_direct_contract(
                        cache, order, &owner, client, account, &contracts, now,
                    )
                    .is_ok();
            }

            if direct && closing {
                return false;
            }

            if production
                && (owner.contract_triggers != triggers
                    || owner.derivative_risk.is_none()
                    || journal.requests().is_empty() == closing
                    || !journal.pending().is_empty()
                    || !journal.contract_queue_resolved(false).unwrap_or(false))
            {
                return false;
            }

            if derivative.is_some() {
                if let Some(risk) = &owner.derivative_risk {
                    if risk
                        .validate(journal.account(), order.strategy_id(), &contracts, now)
                        .is_err()
                        || submission::check_trigger_limits(
                            cache, order, risk, client, account, &contracts,
                        )
                        .is_err()
                    {
                        return false;
                    }
                } else if multiple {
                    return false;
                }
            }

            if journal.require_consistent_executions().is_err()
                || !journal.pending().is_empty()
                || journal
                    .request_for_client(order.client_order_id())
                    .is_some()
            {
                return false;
            }

            bond.as_ref().is_none_or(|reference| {
                if order.time_in_force() == TimeInForce::Fok
                    && !node_clock.upgrade().is_some_and(|clock| {
                        clock.try_borrow().is_ok_and(|clock| {
                            crate::orders::OrderInstruction::LimitFok
                                .check_submission_day(clock.timestamp_ns())
                                .is_ok()
                        })
                    })
                {
                    return false;
                }
                reference.upgrade().is_some_and(|reference| {
                    reference.try_read().is_ok_and(|issue| {
                        let at = clock();
                        issue.manifest.mapping.instrument == order.instrument_id()
                            && issue.observed_at <= at
                            && at.as_u64() - issue.observed_at.as_u64() <= max_age
                            && issue.require_bond_window(at, at).is_ok()
                            && issue.bond_accrued().is_ok()
                    })
                })
            })
        }))
    }

    fn is_order_command_active(&self, order: &OrderAny) -> bool {
        self.submissions
            .borrow()
            .iter()
            .any(|held| submission_owns_order(held, self.account, order))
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
    fn deferred_cash_fill_instrument(&self) -> Option<InstrumentId> {
        (self.scope.listings.is_empty()
            && !self.submission_disabled()
            && matches!(
                self.scope.verified.manifest.family,
                InstrumentFamily::Currency | InstrumentFamily::Bond | InstrumentFamily::Option
            ))
        .then_some(self.scope.instrument())
    }
    fn supports_deferred_cash_fill(&self, instrument: InstrumentId) -> bool {
        self.deferred_cash_fill_instrument() == Some(instrument)
            || (self.supports_deferred_day_fill(instrument, InstrumentFamily::Option)
                && self.scope.account_type() == AccountType::Cash)
            || (!self.submission_disabled()
                && !self.scope.multiple_contracts()
                && !self.scope.listings.is_empty()
                && self.scope.listing(instrument).is_ok())
    }
    fn deferred_futures_fill_instrument(&self) -> Option<InstrumentId> {
        (!self.submission_disabled()
            && !self.scope.multiple_contracts()
            && self.scope.verified.manifest.family == InstrumentFamily::Future)
            .then_some(self.scope.instrument())
    }
    fn supports_deferred_futures_fill(&self, instrument: InstrumentId) -> bool {
        self.deferred_futures_fill_instrument() == Some(instrument)
            || self.supports_deferred_day_fill(instrument, InstrumentFamily::Future)
    }
    fn supports_deferred_margin_option_fill(&self, instrument: InstrumentId) -> bool {
        self.supports_deferred_day_fill(instrument, InstrumentFamily::Option)
            && self.scope.account_type() == AccountType::Margin
    }
    fn supports_order_status_query(&self, instrument: InstrumentId) -> bool {
        self.scope.listing(instrument).is_ok()
    }
    fn provides_bulk_position_coverage(&self, instrument: InstrumentId) -> bool {
        self.scope.listing(instrument).is_ok()
    }
    fn settles_contract_expirations(&self) -> bool {
        !self.observes_production_derivative()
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
        crate::execution_client::confirmed_updates(
            self.owner()?.try_lock()?.journal(),
            order,
            report,
            self.trader,
        )
    }

    fn retained_modify_undispatched(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
        command_id: nautilus_core::UUID4,
    ) -> anyhow::Result<bool> {
        let owner = self.owner()?.try_lock()?;
        let journal = owner.journal();
        Ok(order.trader_id() == self.trader
            && report.account_id == self.account
            && self.scope.listing(report.instrument_id).is_ok()
            && journal.modify_undispatched(
                order.client_order_id(),
                report.venue_order_id,
                command_id,
            ))
    }

    fn retained_cancel_undispatched(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
        command_id: nautilus_core::UUID4,
    ) -> anyhow::Result<bool> {
        let owner = self.owner()?.try_lock()?;
        let journal = owner.journal();
        Ok(order.trader_id() == self.trader
            && report.account_id == self.account
            && self.scope.listing(report.instrument_id).is_ok()
            && journal.cancel_undispatched(
                order.client_order_id(),
                report.venue_order_id,
                command_id,
            ))
    }

    fn retained_release_submission(
        &self,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        self.owner()?
            .try_lock()?
            .retained_release_submission(report)
    }

    fn retained_direct_submission(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        anyhow::ensure!(order.order_list_id().is_none(), "expected standalone order");
        crate::recovery::retained_submission(self.owner()?.try_lock()?.journal(), order, report)
    }

    fn retained_list_submission(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        anyhow::ensure!(order.order_list_id().is_some(), "expected list member");
        crate::recovery::retained_submission(self.owner()?.try_lock()?.journal(), order, report)
    }

    fn retained_undispatched_orders(&self) -> anyhow::Result<Vec<(ClientOrderId, UUID4)>> {
        let owner = self.owner()?.try_lock()?;
        let receipts = owner.journal().undispatched_queue()?;
        if receipts.is_empty() {
            return Ok(Vec::new());
        }
        anyhow::ensure!(
            self.admission.state() == ClassAdmission::Offline,
            "queue recovery requires startup"
        );
        let _command = reserve_command(&self.commands)?;
        let cache = self.cache.try_borrow()?;
        let mut orders = Vec::new();

        for row in &receipts {
            row.verify_native(&cache, self.id, self.trader, self.scope.instruments())?;
            orders.push((row.id, row.release_id().unwrap_or(row.init)));
        }

        if self.observes_production_derivative() {
            owner.journal().fence_interrupted_contract()?;
        }
        let mut interrupted = self.interrupted_releases.try_borrow_mut()?;

        for row in receipts {
            if let Some(release) = row.release_id() {
                interrupted.mark_undispatched(row.id, release);
            }
        }
        Ok(orders)
    }

    fn retained_undispatched_lists(&self) -> anyhow::Result<Vec<UndispatchedOrderList>> {
        let owner = self.owner()?.try_lock()?;
        if !owner.journal().has_pending_list_members()? {
            return Ok(Vec::new());
        }
        anyhow::ensure!(
            self.admission.state() == ClassAdmission::Offline,
            "list recovery requires startup"
        );
        let _command = reserve_command(&self.commands)?;
        owner.journal().undispatched_lists(
            &*self.cache.try_borrow()?,
            self.id,
            self.trader,
            self.scope.instruments(),
        )
    }

    fn retained_undispatched_list_members(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Vec<(ClientOrderId, UUID4)>> {
        crate::order_list::undispatched_members(self.owner()?.try_lock()?.journal(), order, report)
    }

    fn order_clock_lag_tolerance_ns(&self) -> u64 {
        crate::orders::MAX_BROKER_CLOCK_LAG_NS
    }
    fn generate_account_state(
        &self,
        _: Vec<AccountBalance>,
        _: Vec<MarginBalance>,
        _: bool,
        _: UnixNanos,
        _: Option<Params>,
    ) -> anyhow::Result<()> {
        anyhow::bail!("sandbox class account state must be verified by the broker")
    }
    fn start(&mut self) -> anyhow::Result<()> {
        self.owner()?;
        Ok(())
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        self.startup = None;
        self.admission.close();
        self.node_clock
            .try_borrow_mut()?
            .cancel_timer(&self.timer_name());
        self.tasks.abort();
        Ok(())
    }
    fn dispose(&mut self) -> anyhow::Result<()> {
        if self.owner.is_none() {
            return Ok(());
        }
        self.stop()?;
        // Never unlock a journal under an outstanding worker. Its last
        // reference releases the file when the worker actually exits.
        self.owner.take();
        Ok(())
    }
    async fn connect(&mut self) -> anyhow::Result<()> {
        let lane = Arc::clone(self.owner()?);
        anyhow::ensure!(!self.connected, "sandbox class client is already connected");

        if !self.tasks.is_open() {
            self.tasks
                .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
                .await?;
            self.tasks.start_generation()?;
        }

        let native = if self.derivative_recovery {
            let cache = self.cache.try_borrow()?;
            anyhow::ensure!(
                cache.account(&self.account).is_some(),
                "original derivative account missing"
            );
            self.scope.retained_definitions(&cache)?
        } else {
            let native = self.scope.refresh_listings(&self.client).await?;
            *self
                .bond_reference
                .write()
                .map_err(|_| anyhow::anyhow!("bond reference lock poisoned"))? =
                self.scope.verified.clone();
            native
        };
        let mut owner = lane.lock().await;
        let access = owner.account_access().await?;
        anyhow::ensure!(
            self.client.environment() == Environment::Production && self.submission_disabled()
                || access.full_access,
            "class account lacks full access"
        );
        {
            let cache = self.cache.try_borrow()?;
            verify_class_reductions(&cache, owner.journal(), self.trader, self.id, self.account)?;
        }

        if self.observes_production_derivative() {
            self.verify_interrupted_contracts(owner.journal(), false)?;
        }
        let working = self.retained_purchase_cut(&owner).await?;
        let baseline = owner.journal().rest_spot_baseline();

        if self.local_contracts.active() {
            let cache = self.cache.try_borrow()?;
            anyhow::ensure!(
                cache.account(&self.account).is_some(),
                "original contract account missing"
            );

            for id in owner.journal().production_contract_requests()? {
                let order = owner
                    .journal()
                    .order(id)
                    .context("missing local purchase")?;
                let instrument = order.instrument();
                let cached = cache
                    .instrument(&instrument)
                    .context("original contract missing")?;
                let refreshed = native
                    .iter()
                    .find(|item| item.id() == instrument)
                    .context("missing refreshed contract")?;
                check_retained_derivative(cached, refreshed)?;
            }
        } else if self.observes_production_derivative() {
            self.scope.check_derivative_journal(owner.journal())?;
            if baseline.is_some() && working.is_none() {
                self.scope
                    .reconcile_observer_opening(&self.client, &mut owner)
                    .await?;
            }
        } else if self.scope.verified.manifest.family == InstrumentFamily::Currency
            && baseline.is_none()
        {
            anyhow::ensure!(
                self.cache.try_borrow()?.account(&self.account).is_none(),
                "existing delivery account requires its original opening journal"
            );
        } else if let Some(history) = baseline {
            if self.scope.is_derivative() {
                anyhow::ensure!(
                    access.opened_at == Some(history.opened_at),
                    "sandbox derivative account changed"
                );
            }

            if self.client.environment() == Environment::Sandbox && !history.executions.is_empty() {
                anyhow::ensure!(
                    self.scope.verified.manifest.family == InstrumentFamily::Currency
                        && access.opened_at == Some(history.opened_at),
                    "delivery opening account changed"
                );

                self.scope
                    .verify_opening_orders(&self.client, owner.journal())
                    .await?;
            }
        } else {
            self.scope
                .establish_flat_baseline(&self.client, &mut owner)
                .await?;
        }
        let cut = match working {
            Some(cut) => cut,
            None => {
                self.scope
                    .reconcile(&self.client, &mut owner, self.account, ClassRefresh::Full)
                    .await?
            }
        };

        if self.observes_production_derivative() && cut.orders.is_empty() {
            let has_account = self.cache.try_borrow()?.account(&self.account).is_some();
            if has_account {
                self.verify_observer_startup(&owner, &cut).await?;
            } else if self.cache.try_borrow()?.has_orders_open(
                None,
                None,
                None,
                Some(&self.account),
                None,
            ) {
                anyhow::bail!("retained observer orders require the original native account");
            } else if cut.opening.is_empty()
                && cut
                    .production_inventory
                    .as_ref()
                    .context("missing production derivative inventory")?
                    .holdings
                    .iter()
                    .any(|holding| holding.quantity != 0)
            {
                // The engine redacts arbitrary connection errors. Give the
                // operator a recovery instruction without exposing holdings.
                const REASON: &str = "open production positions require the original native cache or verified opening history";
                log::error!("T-Bank startup refused: {REASON}");
                anyhow::bail!(REASON);
            }
        }
        let state = cut.account_state(self.account, &self.scope);
        let account = match self.scope.account_type() {
            AccountType::Cash => AccountAny::Cash(CashAccount::new(state, false, false)),
            AccountType::Margin => AccountAny::Margin(MarginAccount::new(state, false)),
            _ => unreachable!("sandbox class account is cash or margin"),
        };
        let cache = self.cache.try_borrow()?;
        *self.interrupted_releases.try_borrow_mut()? =
            crate::recovery::InterruptedReleases::capture(&cache, self.id, self.trader, |id| {
                self.scope.listing(id).is_ok()
            });

        let startup = if cache.account(&self.account).is_none() {
            anyhow::ensure!(
                cut.orders.is_empty(),
                "retained class orders require the original native cache"
            );
            let positions = if cut.opening.is_empty() {
                Vec::new()
            } else {
                let instruments = native
                    .iter()
                    .map(|item| (item.id(), item.clone()))
                    .collect();
                let history = owner
                    .journal()
                    .rest_spot_baseline()
                    .context("missing class opening history")?;

                if self.observes_production_derivative() {
                    history.native_positions_for_account(self.account, self.trader, &instruments)?
                } else {
                    history.clone().delivery_net_positions(
                        self.account,
                        self.trader,
                        self.scope.instruments(),
                        &instruments,
                    )?
                }
            };
            Some(ExecutionStartupAccount {
                account,
                instruments: native,
                positions,
            })
        } else {
            anyhow::ensure!(
                native
                    .iter()
                    .all(|item| cache.instrument(&item.id()).is_some()),
                "retained native instrument missing"
            );
            None
        };
        drop(cache);
        drop(owner);
        self.install_lifecycle_poll()?;
        self.startup = startup;
        self.connected = true;
        Ok(())
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        self.startup = None;
        self.admission.close();
        self.node_clock
            .try_borrow_mut()?
            .cancel_timer(&self.timer_name());
        self.tasks.begin_shutdown();
        self.tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
            .await?;
        Ok(())
    }
    fn startup_account(&self) -> Option<ExecutionStartupAccount> {
        self.startup.clone()
    }
    fn reported_bond_instrument(&self) -> Option<InstrumentId> {
        (self.scope.verified.manifest.family == InstrumentFamily::Bond)
            .then_some(self.scope.instrument())
    }
    fn reported_bond_stop_tifs(&self) -> &'static [TimeInForce] {
        if self.client.environment() == Environment::Sandbox && !self.submission_disabled() {
            &[TimeInForce::Day, TimeInForce::Ioc, TimeInForce::Fok]
        } else {
            &[]
        }
    }

    fn reports_bond_settlement(&self, instrument: InstrumentId) -> bool {
        // Observer accounts own valuation, but must never acquire a submit route.
        self.reported_bond_instrument() == Some(instrument)
            || (self.observes_production_derivative()
                && self
                    .scope
                    .listing(instrument)
                    .is_ok_and(|item| item.manifest.family == InstrumentFamily::Bond))
    }
    fn reported_option_instrument(&self) -> Option<InstrumentId> {
        (!self.scope.multiple_contracts()
            && !self.observes_production_derivative()
            && self.scope.verified.manifest.family == InstrumentFamily::Option)
            .then_some(self.scope.instrument())
    }
    fn reported_option_instruments(&self) -> Option<Vec<InstrumentId>> {
        Some(
            self.scope
                .instruments()
                .iter()
                .filter(|item| {
                    self.client.environment() == Environment::Sandbox
                        && item.manifest.family == InstrumentFamily::Option
                })
                .map(|item| item.manifest.mapping.instrument)
                .collect(),
        )
    }
    fn reported_bond_order_economics(
        &self,
        command: &SubmitOrder,
    ) -> anyhow::Result<BondOrderEconomics> {
        self.scoped_bond_economics(
            command.instrument_id,
            command.trader_id,
            command.client_id,
            command.order_init.order_side,
            command.order_init.quantity.as_decimal(),
            command
                .order_init
                .price
                .context("bond requires a limit price")?
                .as_decimal(),
        )
    }

    fn reported_bond_list_economics(
        &self,
        command: &SubmitOrderList,
    ) -> anyhow::Result<Vec<BondOrderEconomics>> {
        let orders = self.list_commands(command)?;
        self.with_bond_terms(
            command.instrument_id,
            command.trader_id,
            command.client_id,
            |verified, terms| {
                orders
                    .iter()
                    .map(|order| {
                        let init = &order.order_init;
                        bond_economics(
                            verified,
                            terms,
                            init.order_side,
                            init.quantity.as_decimal(),
                            init.price
                                .context("bond requires a limit price")?
                                .as_decimal(),
                        )
                    })
                    .collect()
            },
        )
    }

    fn reported_bond_modify_economics(
        &self,
        command: &ModifyOrder,
        order: &OrderAny,
    ) -> anyhow::Result<BondOrderEconomics> {
        anyhow::ensure!(
            order.account_id() == Some(self.account),
            "reported bond modification account mismatch"
        );
        self.scoped_bond_economics(
            command.instrument_id,
            command.trader_id,
            command.client_id,
            order.order_side(),
            command.quantity.unwrap_or(order.quantity()).as_decimal(),
            command
                .price
                .or(order.price())
                .context("missing replacement limit")?
                .as_decimal(),
        )
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        self.check_report_scope(cmd.instrument_id)?;
        let mut owner = self.owner()?.lock().await;

        if self.local_contracts.active() {
            let cut = self.cut_with_owner(&mut owner).await?;
            if let Some((execution, broker)) = owner.journal().opening_order(cmd)? {
                let item = self.scope.listing(execution.instrument_id)?;
                return execution
                    .opening
                    .as_ref()
                    .context("missing opening order terms")?
                    .report(self.account, execution, broker, item, cut.opening_at)
                    .map(Some);
            }
            let request = owner.retained_request(cmd.client_order_id, cmd.venue_order_id)?;
            let report = local_contract_report(owner.journal(), request, &cut.orders)?;
            anyhow::ensure!(
                cmd.instrument_id
                    .is_none_or(|id| id == report.instrument_id),
                "local contract query mismatch"
            );
            return Ok(Some(report));
        }

        if self.observes_production_derivative() {
            if owner.journal().opening_order(cmd)?.is_none() {
                let active = self
                    .query_observer_limits(&owner, Some(ObserverOrderQuery::Single(cmd)))
                    .await?;

                if active.is_empty()
                    && (cmd.venue_order_id.is_some() || cmd.client_order_id.is_some())
                    && owner.journal().rest_spot_baseline().is_some()
                {
                    return Ok(self
                        .live_observer_reports(&owner, ObserverOrderQuery::Single(cmd))
                        .await?
                        .pop());
                }
                let report = active
                    .into_iter()
                    .find(|row| {
                        cmd.instrument_id.is_none_or(|id| id == row.instrument_id)
                            && cmd
                                .client_order_id
                                .is_none_or(|id| Some(id) == row.client_order_id)
                            && cmd.venue_order_id.is_none_or(|id| id == row.venue_order_id)
                    })
                    .context("order absent from opening and observed derivative inventory")?;
                return Ok(Some(report));
            }
            return Ok(self
                .live_observer_reports(&owner, ObserverOrderQuery::Single(cmd))
                .await?
                .pop());
        }
        anyhow::ensure!(cmd.params.is_none(), "unsupported class report parameters");

        if (self.client.environment() == Environment::Production
            || self.scope.verified.manifest.family == InstrumentFamily::Currency)
            && owner.journal().opening_order(cmd)?.is_some()
        {
            return owner
                .opening_order_report(
                    cmd,
                    self.scope.instruments(),
                    self.scope.max_pages,
                    self.scope.max_age_ns,
                )
                .await;
        }
        let request = owner.retained_request(cmd.client_order_id, cmd.venue_order_id)?;
        anyhow::ensure!(
            owner.journal().order(request).is_some_and(|order| self
                .scope
                .listing(order.instrument())
                .is_ok()
                && cmd.instrument_id.is_none_or(|id| id == order.instrument())),
            "retained order outside class scope"
        );
        Ok(Some(owner.recover_report(self.account, request).await?))
    }

    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.check_report_scope(cmd.instrument_id)?;
        let mut owner = self.owner()?.lock().await;

        if self.local_contracts.active() {
            reports::validate_order_query(cmd)?;
            self.cut_with_owner(&mut owner).await?;
            return owner
                .journal()
                .retained_order_status_reports_with_opening(cmd, self.scope.instruments());
        }

        if self.client.environment() == Environment::Production {
            if cmd.open_only {
                reports::validate_order_query(cmd)?;

                if self.observes_production_derivative() {
                    let mut active = self.observer_limit_reports(&owner).await?;

                    active.retain(|row| row.order_status != OrderStatus::Canceled);
                    if active.is_empty() {
                        self.cut_with_owner(&mut owner).await?;
                    }
                    active.retain(|row| cmd.instrument_id.is_none_or(|id| row.instrument_id == id));
                    return Ok(active);
                }
                self.cut_with_owner(&mut owner).await?;
                return Ok(Vec::new());
            }

            if self.observes_production_derivative() {
                return self
                    .live_observer_reports(&owner, ObserverOrderQuery::Batch(cmd))
                    .await;
            }
            self.cut_with_owner(&mut owner).await?;
            let mut result = owner.journal().retained_order_status_reports(cmd)?;
            result.extend(
                owner
                    .opening_order_reports(
                        cmd,
                        self.scope.instruments(),
                        self.scope.max_pages,
                        self.scope.max_age_ns,
                    )
                    .await?,
            );
            result.sort_unstable_by_key(|row| {
                (row.ts_accepted, row.instrument_id, row.venue_order_id)
            });
            return Ok(result);
        }
        let mut local = cmd.clone();
        let include_opening = if let Some(params) = local.params.take() {
            anyhow::ensure!(
                params.len() == 1
                    && self.scope.verified.manifest.family == InstrumentFamily::Currency,
                "invalid delivery order query"
            );
            params
                .get_bool("include_opening")
                .context("invalid delivery order query")?
        } else {
            false
        };
        let mut reports = if include_opening && !local.open_only {
            owner
                .opening_order_reports(
                    &local,
                    self.scope.instruments(),
                    self.scope.max_pages,
                    self.scope.max_age_ns,
                )
                .await?
        } else {
            Vec::new()
        };
        reports.extend(
            owner
                .query_order_status_reports(self.account, &local)
                .await?,
        );

        if include_opening {
            reports.sort_unstable_by_key(|row| {
                (row.ts_accepted, row.instrument_id, row.venue_order_id)
            });
        }
        anyhow::ensure!(
            reports
                .iter()
                .all(|row| self.scope.listing(row.instrument_id).is_ok()),
            "retained order outside class scope"
        );
        Ok(reports)
    }

    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        self.check_report_scope(cmd.instrument_id)?;
        reports::validate_fill_query(&cmd, self.scope.instruments())?;
        let mut owner = self.owner()?.lock().await;
        if self.observes_production_derivative()
            && !self.local_contracts.active()
            && !self.has_observer_orders()?
        {
            return self.live_observer_fills(&owner, &cmd).await;
        }
        let mut cut = self.cut_with_owner(&mut owner).await?;
        anyhow::ensure!(
            !self.observes_production_derivative() || cut.has_verified_opening(),
            "derivative fill history unavailable"
        );
        reports::validate_class_fill_identity(&cmd, &cut.orders, &cut.opening, &cut.facts)?;
        cut.opening.extend(cut.facts);
        reports::selected_fills(&cmd, self.account, cut.opening)
    }

    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        self.check_report_scope(cmd.instrument_id)?;
        reports::validate_position_query(cmd, self.scope.instruments())?;

        let mut owner = self.owner()?.lock().await;
        if self.observes_production_derivative() && !self.local_contracts.active() {
            return self.live_observer_positions(&mut owner, cmd).await;
        }
        self.scope.position_reports(
            self.account,
            &self.cut_with_owner(&mut owner).await?,
            cmd.instrument_id,
        )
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
        // Keep the journal stable from broker reconciliation through cache verification.
        let mut owner = self.owner()?.lock().await;
        let mut cut = self.cut_with_owner(&mut owner).await?;

        if self.observes_production_derivative()
            && cut.orders.is_empty()
            && self.admission.state() == ClassAdmission::Offline
            && self
                .cache
                .try_borrow()?
                .has_orders_open(None, None, None, Some(&self.account), None)
        {
            // Re-read under this owner lock. The connection-time proof
            // cannot authorize a later engine transition.
            cut.orders = self.verify_observer_startup(&owner, &cut).await?;
        }
        let cache = self.cache.try_borrow()?;

        if self.local_contracts.active() {
            verify_contract_replay(
                &cache,
                owner.journal(),
                self.trader,
                self.id,
                self.account,
                &cut.orders,
                &cut.facts,
            )?;
        }

        if !self.observes_production_derivative()
            || self.local_contracts.active()
            || !owner.journal().undispatched_queue()?.is_empty()
        {
            owner.journal().verify_recovery_batch(
                &cache,
                self.id,
                self.trader,
                self.scope.instruments(),
                &cut.orders,
            )?;
        }
        verify_class_working_orders(
            &cache,
            self.trader,
            self.id,
            self.account,
            &cut.orders,
            &cut.facts,
            (!self.observes_production_derivative() || self.local_contracts.active())
                .then_some(owner.journal()),
        )?;

        if self.scope.is_derivative() {
            verify_derivative_exits(&cache, self.id, self.account, &cut.orders, &cut.facts)?;
        }
        Ok(Some(RetainedExecutionRecovery {
            orders: Some(cut.orders),
            facts: cut.facts,
            option_deliveries: cut.deliveries.into_values().collect(),
        }))
    }
    async fn generate_startup_cash_state(&self) -> anyhow::Result<Option<AccountState>> {
        let cut = self.cut().await?;
        self.native_cut(&cut, false)?;
        Ok(Some(cut.account_state(self.account, &self.scope)))
    }
    async fn verify_retained_financial_state(&self) -> anyhow::Result<bool> {
        self.verified_cut().await?;
        Ok(true)
    }
    async fn generate_recovered_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        // The class mass report already checks the native wallet, holdings
        // and lifecycle evidence against the exact cut used for the report.
        self.generate_mass_status(lookback_mins).await
    }

    async fn generate_mass_status(
        &self,
        _: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        let cut = self.verified_cut().await?;
        let (status, _) = self.scope.mass_status(self.id, self.account, cut)?;
        // Periodic mass reports must not reopen an unresolved command.
        self.admission
            .transition(ClassAdmission::Offline, ClassAdmission::Ready);
        Ok(Some(status))
    }
    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        self.submit_commands(vec![cmd], false)
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let commands = self
            .list_commands(&cmd)
            .context("T-Bank direct order list admission failed")?;
        self.submit_commands(commands, true)
    }

    fn query_account(&self, cmd: QueryAccount) -> anyhow::Result<()> {
        self.check_report_scope(None)?;
        anyhow::ensure!(
            self.admission.state() == ClassAdmission::Ready
                && cmd.account_id == self.account
                && cmd.trader_id == self.trader
                && cmd.client_id.is_none_or(|id| id == self.id)
                && cmd.params.is_none(),
            "invalid sandbox class account query"
        );
        // Coalesce requests on the node thread. A response must include a
        // broker account observation made after the last request.
        self.requested_at.set(Some(clock()));
        Ok(())
    }

    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.scope.listing(cmd.instrument_id).is_ok()
                && cmd.trader_id == self.trader
                && cmd.client_id.is_none_or(|id| id == self.id)
                && cmd.params.is_none(),
            "class query scope mismatch"
        );
        let cache = self.cache.try_borrow()?;
        let cached = cache.try_order_owned(&cmd.client_order_id)?;
        anyhow::ensure!(
            cached.trader_id() == self.trader
                && cached.strategy_id() == cmd.strategy_id
                && cached.instrument_id() == cmd.instrument_id
                && cache.client_id(&cmd.client_order_id) == Some(&self.id),
            "class query cache identity mismatch"
        );

        if self.observes_production_derivative() && !self.local_contracts.active() {
            self.check_report_scope(Some(cmd.instrument_id))?;
            anyhow::ensure!(
                self.admission.state() == ClassAdmission::Ready
                    && cached.account_id() == Some(self.account),
                "observer DAY query unavailable"
            );
            crate::provider::ReconciledDays::capture_owned(
                &cache,
                self.trader,
                self.id,
                self.account,
            )?;
            return self.day_queries.borrow_mut().request(&cmd, &cached);
        }

        if self
            .submissions
            .borrow()
            .iter()
            .any(|held| submission_covers_query(held, self.account, &cmd, &cached))
        {
            return Ok(());
        }

        if self.local_contracts.active()
            && matches!(
                cached.status(),
                OrderStatus::Initialized | OrderStatus::Released | OrderStatus::Submitted
            )
        {
            // The async order probe has no cache view. Let the lifecycle
            // callback verify inventory before publishing the reservation.
            self.check_report_scope(Some(cmd.instrument_id))?;
            let owner = self
                .owner()?
                .try_lock()
                .context("contract order lane busy")?;
            let journal = owner.journal();
            let request = journal
                .request_for_client(cmd.client_order_id)
                .context("missing local contract request")?;
            let intent = journal.submission_intent(request)?;
            let retained = if let Some(event) = intent.release_submission() {
                crate::recovery::verify_retained_release(intent, &cached, event)?;
                intent.contract_submission()
            } else {
                intent.retained_event(&cached)?
            };
            anyhow::ensure!(
                cmd.venue_order_id.is_none()
                    && journal.is_production_contract(request)
                    && retained.is_some(),
                "invalid contract submission query"
            );
            self.requested_at.set(Some(clock()));
            return Ok(());
        }
        anyhow::ensure!(
            cached.account_id() == Some(self.account),
            "class query account mismatch"
        );

        if cmd.venue_order_id == cached.venue_order_id()
            && self.dispatches.covers_query(self.account, &cached)
        {
            return Ok(());
        }
        drop(cache);
        let query = ClassQuery(cmd.client_order_id, cmd.venue_order_id);
        let Some(pending) = self.queries.reserve(query)? else {
            return Ok(());
        };
        self.schedule_order(ClassOrderAction::Query(pending, Box::new(cached)))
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
                crate::execution_client::validate_modify_batch(&cmd)?;
                self.schedule_modifications(cmd.modifies.clone(), dispatch)
            })
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        self.cancel_commands(&[cmd])
    }
    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        self.check_report_scope(Some(cmd.instrument_id))?;
        anyhow::ensure!(
            cmd.trader_id == self.trader
                && cmd.client_id.is_none_or(|id| id == self.id)
                && cmd.params.is_none(),
            "unsupported class cancel-all routing"
        );
        let commands = cancel_all_targets(&self.cache, self.id, self.account, &cmd)?;
        {
            let cache = self.cache.try_borrow()?;
            self.active_list.interrupt_all(&cache, self.id, &cmd)?;
            self.submission_queue.interrupt_all(&cache, self.id, &cmd)?;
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
}

// A strategy-scoped cancel-all can arrive as individual CancelOrder commands.
// Hold one exclusive mutation permit until every distinct target has finished.
// The broker owner still serializes dispatch and rechecks each retained identity.
#[derive(Debug, Default)]
struct ClassCancellations {
    permit: RefCell<Weak<tokio::sync::OwnedMutexGuard<()>>>,
    targets: RefCell<HashSet<ClientOrderId>>,
}

impl ClassCancellations {
    // Let cancellations queue on the broker owner while a list holds
    // the mutation permit. All other commands remain excluded.
    fn share_list(&self, permit: &Arc<tokio::sync::OwnedMutexGuard<()>>) {
        *self.permit.borrow_mut() = Arc::downgrade(permit);
        self.targets.borrow_mut().clear();
    }

    fn reserve(
        &self,
        commands: &Arc<tokio::sync::Mutex<()>>,
        ids: impl Iterator<Item = ClientOrderId>,
    ) -> anyhow::Result<Arc<tokio::sync::OwnedMutexGuard<()>>> {
        let mut slot = self.permit.borrow_mut();
        let mut targets = self.targets.borrow_mut();
        let permit = if let Some(active) = slot.upgrade() {
            active
        } else {
            let permit = Arc::new(reserve_command(commands)?);
            *slot = Arc::downgrade(&permit);
            targets.clear();
            permit
        };
        let mut batch = HashSet::new();

        for id in ids {
            anyhow::ensure!(
                !targets.contains(&id) && batch.insert(id),
                "class cancellation already reserved for this order"
            );
        }
        anyhow::ensure!(!batch.is_empty(), "empty class cancellation");
        targets.extend(batch);
        Ok(permit)
    }
}

#[derive(Debug, Default)]
struct ClassQueries(RefCell<HashMap<ClientOrderId, RefCell<Weak<ClassQuery>>>>);

impl ClassQueries {
    fn reserve(&self, query: ClassQuery) -> anyhow::Result<Option<Arc<ClassQuery>>> {
        let mut slots = self.0.borrow_mut();
        slots.retain(|_, slot| slot.get_mut().strong_count() > 0);
        let slot = slots.entry(query.0).or_default();
        query.reserve(slot)
    }
}

#[derive(Debug, PartialEq, Eq)]
struct ClassQuery(ClientOrderId, Option<VenueOrderId>);

impl ClassQuery {
    // At most one probe per order may wait. Identical probes can share
    // the same future read until the worker acquires the owner and starts it.
    fn reserve(self, slot: &RefCell<Weak<Self>>) -> anyhow::Result<Option<Arc<Self>>> {
        let mut slot = slot.borrow_mut();
        if let Some(pending) = slot.upgrade() {
            anyhow::ensure!(*pending == self, "different class query already pending");
            return Ok(None);
        }
        let query = Arc::new(self);
        *slot = Arc::downgrade(&query);
        Ok(Some(query))
    }
}

enum ClassOrderAction {
    Query(Arc<ClassQuery>, Box<OrderAny>),
    Cancel(
        Vec<CancelOrder>,
        Dispatch,
        Option<HashMap<ClientOrderId, OrderAny>>,
    ),
}

impl ClassExecutionClient {
    fn command_scope(&self) -> anyhow::Result<CommandScope<'_>> {
        Ok(CommandScope {
            client: self.id,
            account: self.account,
            trader: self.trader,
            cache: &self.cache,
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
                if self.active_list.interrupt_local(&cache, self.id, cmd)?
                    || self
                        .submission_queue
                        .interrupt_local(&cache, self.id, cmd)?
                {
                    return Ok(());
                }
            }
            self.schedule_cancels(commands.to_vec(), dispatch)
        })
    }

    fn cancel_snapshots(
        &self,
        commands: &[CancelOrder],
    ) -> anyhow::Result<Option<HashMap<ClientOrderId, OrderAny>>> {
        let instrument = commands
            .first()
            .context("missing cancel target")?
            .instrument_id;
        let scoped_cancel = self.derivative_cancel_profile.is_some();

        if self.local_contracts.active() {
            // A later DAY purchase can still be reconciling while a sibling
            // has a confirmed working remainder. Recheck every target under
            // the owner lock before dispatch.
            let available = match self.admission.state() {
                ClassAdmission::Ready => {
                    self.derivative_mode == DerivativeMode::CancelOnly
                        || self.derivative_mode.allows_day()
                }
                ClassAdmission::Recovering(_) => self.derivative_mode == DerivativeMode::Day,
                ClassAdmission::Offline | ClassAdmission::Halted => false,
            };
            anyhow::ensure!(
                scoped_cancel && available && self.local_contracts.has_day(instrument),
                "production contract cancellation unavailable"
            );
        }
        anyhow::ensure!(
            (scoped_cancel || !self.submission_disabled())
                && self.derivative_mode != DerivativeMode::Ioc
                && !self.delivery_enabled,
            "class cancellation unavailable"
        );

        if let Some(profile) = &self.derivative_cancel_profile {
            Self::check_cancel_profile(profile, commands)?;
        }
        self.scope.listing(instrument)?;
        let snapshots = validate_cancel_targets(
            &self.cache,
            self.id,
            self.account,
            self.trader,
            instrument,
            commands,
        )?;
        Ok(scoped_cancel.then_some(snapshots))
    }

    fn schedule_cancels(
        &self,
        commands: Vec<CancelOrder>,
        dispatch: Dispatch,
    ) -> anyhow::Result<()> {
        let snapshots = self.cancel_snapshots(&commands)?;
        let list = {
            let cache = self.cache.try_borrow()?;
            self.active_list.matching(&cache, &commands)
        };
        self.schedule_order(ClassOrderAction::Cancel(commands, dispatch, snapshots))?;

        if let Some(list) = list {
            list.interrupt();
        }
        // A confirmed unfilled cancellation can precede the account cut.
        // Leave the reservation in place until the lifecycle poll verifies it.
        self.requested_at.set(Some(clock()));
        Ok(())
    }

    fn schedule_order(&self, action: ClassOrderAction) -> anyhow::Result<()> {
        // A LiveNode status probe can arrive before the submit response.
        // Queries wait for the full group of cancellations to finish.
        let (reservation, wait_for) = match &action {
            ClassOrderAction::Query(..) => (None, Some(Arc::clone(&self.commands))),
            ClassOrderAction::Cancel(commands, ..) => (
                Some(self.cancellations.reserve(
                    &self.commands,
                    commands.iter().map(|cmd| cmd.client_order_id),
                )?),
                None,
            ),
        };
        anyhow::ensure!(self.connected, "class command lane unavailable");
        let sender = try_get_exec_event_sender().context("missing execution sender")?;
        let client = self.client.clone();
        let scope = self.scope.clone();
        let owner = Arc::clone(self.owner()?);
        let account = self.account;
        let id = self.id;

        self.tasks.spawn(async move {
            let _reservation = reservation;

            if let Some(commands) = wait_for {
                // Publication is serialized by the owner. Never retain the
                // mutation permit during a broker status read.
                drop(commands.lock().await);
            }
            let result = Box::pin(async {
                let mut owner = owner.lock().await;
                let requests = match action {
                    ClassOrderAction::Query(query, cached) => {
                        let request = owner.journal().current_query_request(query.0, query.1)?;
                        drop(query);
                        anyhow::ensure!(
                            owner
                                .journal()
                                .order(request)
                                .is_some_and(|item| item.instrument() == cached.instrument_id()
                                    && scope.listing(item.instrument()).is_ok()),
                            "retained order outside class scope"
                        );
                        vec![ClassPublication::Query(request, cached)]
                    }
                    ClassOrderAction::Cancel(commands, dispatch, mut snapshots) => {
                        if let Some(ref snapshots) = snapshots
                            && let Err(e) =
                                scope.validate_derivative_cancels(&owner, snapshots, clock())
                        {
                            dispatch.deny(owner.journal(), None, &sender)?;
                            return Err(e);
                        }
                        let targets = dispatch
                            .cancel_orders(&mut owner, commands, &sender)
                            .await?;
                        let mut publications = Vec::with_capacity(targets.len());
                        for target in targets {
                            if owner.journal().is_production_contract(target) {
                                let order = owner
                                    .journal()
                                    .order(target)
                                    .context("missing canceled contract")?;
                                let cached = snapshots
                                    .as_mut()
                                    .and_then(|rows| rows.remove(&order.client_order_id()))
                                    .context("missing contract cancellation snapshot")?;
                                // Reconcile the entire ledger before publishing a canceled
                                // remainder or any trades that raced the cancellation.
                                publications
                                    .push(ClassPublication::Query(target, Box::new(cached)));
                            } else {
                                publications.push(ClassPublication::Cancel(target));
                            }
                        }
                        publications
                    }
                };

                if requests
                    .iter()
                    .any(|row| owner.journal().is_production_contract(row.request()))
                {
                    // One account snapshot covers every cancellation in the
                    // batch, including fills which raced the sends.
                    let cut = scope
                        .reconcile(&client, &mut owner, account, ClassRefresh::Full)
                        .await?;
                    return publish_contract_queries(owner.journal(), id, requests, &cut, &sender);
                }

                for publication in requests {
                    let request = publication.request();

                    if let Err(e) = publish_order(
                        &client,
                        &mut owner,
                        &scope,
                        account,
                        id,
                        publication,
                        &sender,
                    )
                    .await
                    {
                        log::warn!("T-Bank class order {request} needs reconciliation: {e:#}");
                    }
                }
                Ok::<(), anyhow::Error>(())
            })
            .await;

            if let Err(e) = result {
                log::warn!("T-Bank class order refresh withheld: {e:#}");
            }
        })?;
        Ok(())
    }
}

// Background lifecycle reads share the broker owner with commands. Only another command
// should prevent admission while a read is in flight. Reserve before spawning so a second
// command cannot queue behind an unresolved submission.
fn reserve_command(
    commands: &Arc<tokio::sync::Mutex<()>>,
) -> anyhow::Result<tokio::sync::OwnedMutexGuard<()>> {
    Arc::clone(commands)
        .try_lock_owned()
        .context("class command lane unavailable")
}

fn verify_amendment_members(
    journal: &crate::order_journal::OrderJournal,
    group: &[OrderAny],
    derivative: bool,
) -> anyhow::Result<()> {
    for order in group {
        let request = journal
            .request_for_client(order.client_order_id())
            .context("missing class replacement member")?;

        // Preserve the single-order release path for emulated spot limits.
        if group.len() == 1
            && !derivative
            && journal
                .submission_intent(request)?
                .release_submission()
                .is_some()
        {
            continue;
        }
        anyhow::ensure!(
            crate::recovery::retained_day_limit(journal, request, order)
                && order.exec_algorithm_id().is_none(),
            "class replacement requires independent retained limits"
        );
    }
    Ok(())
}

// Different delivery assets share the RUB budget, but never lot counts or title.
fn delivery_peer<'a>(
    scope: Option<&'a ClassScope>,
    order: &PreparedOrder,
    peer: &PreparedOrder,
) -> anyhow::Result<&'a VerifiedInstrument> {
    let scope = scope.context("unscoped working delivery order")?;
    let item = scope.listing(peer.instrument())?;
    anyhow::ensure!(
        !scope.listings.is_empty()
            && scope.instrument() == order.instrument()
            && scope.verified.manifest.family == InstrumentFamily::Currency
            && order.short_strategy.is_none()
            && peer.instrument() != order.instrument()
            && item.manifest.family == InstrumentFamily::Currency
            && peer.short_strategy.is_none()
            && peer.terms_id() == item.terms_id
            && peer.uid() == item.manifest.mapping.uid,
        "incompatible working delivery order"
    );
    Ok(item)
}

// A covered sale reserves native units independently of the cash wallet. Count
// only the remaining units of each confirmed peer, including partial fills.
#[expect(clippy::too_many_arguments)]
fn verify_class_peers(
    journal: &crate::order_journal::OrderJournal,
    trader: TraderId,
    order: &PreparedOrder,
    peers: &[OrderAny],
    queued: &[ModifyOrder],
    (reports, facts): (&[OrderStatusReport], &[ExecutionFillFact]),
    holdings: Decimal,
    delivery_scope: Option<&ClassScope>,
) -> anyhow::Result<()> {
    let mut pending = journal
        .pending()
        .into_iter()
        .collect::<std::collections::HashSet<_>>();
    anyhow::ensure!(
        pending.len() == peers.len()
            && reports
                .iter()
                .filter(|report| report.order_status.is_open())
                .count()
                == peers.len()
            && (peers.is_empty() || order.instruction() == OrderInstruction::LimitDay),
        "working class inventory changed before admission"
    );
    let mut reserved = Decimal::ZERO;

    for peer in peers {
        let id = peer.client_order_id();
        let request = journal
            .request_for_client(id)
            .context("class peer not retained")?;

        if journal.is_production_contract(request) {
            anyhow::ensure!(
                journal.day_group().is_some()
                    && peer.status() == OrderStatus::Accepted
                    && peer.filled_qty().is_zero()
                    && peer.trader_id() == trader
                    && !peer.has_pending_cancel_command()
                    && queued.is_empty()
                    && facts.is_empty()
                    && delivery_scope.is_some_and(ClassScope::is_derivative),
                "expected stable production DAY peer"
            );
            journal.verify_working_limits(&[request])?;
        } else {
            journal.verify_class_peer(request)?;
        }
        let report = reports
            .iter()
            .find(|row| row.order_status.is_open() && row.client_order_id == Some(id))
            .context("missing active class peer report")?;
        let prior = journal
            .order(request)
            .context("missing working class peer")?;

        if let Some(scope) = delivery_scope.filter(|scope| {
            scope.is_derivative()
                && (scope.multiple_contracts() || journal.is_production_contract(request))
        }) {
            anyhow::ensure!(
                prior.matches_listing(scope.listing(prior.instrument())?)
                    && prior.side() == OrderSide::Buy
                    && order.side() == OrderSide::Buy
                    && journal.derivative_day_owner(prior)? == Some(peer.strategy_id())
                    && journal
                        .submission_intent(request)?
                        .retained_event(peer)?
                        .is_some(),
                "invalid working derivative peer"
            );
        } else if prior.instrument() != order.instrument() {
            delivery_peer(delivery_scope, order, prior)?;
        }
        anyhow::ensure!(
            pending.remove(&request)
                && prior.instrument() == peer.instrument_id()
                && peer.instrument_id() == report.instrument_id
                && peer.order_side() == prior.side()
                && (prior.instrument() != order.instrument() || prior.side() == order.side())
                && prior.short_strategy == order.short_strategy
                && !peer.is_reduce_only()
                && !report.reduce_only
                && peer.venue_order_id() == Some(report.venue_order_id),
            "class peer identity or direction conflict"
        );
        let prefix: Vec<_> = facts
            .iter()
            .filter(|fact| fact.venue_order_id == report.venue_order_id)
            .cloned()
            .collect();
        let complete = crate::recovery::verify_active_fact_prefix(peer, trader, report, &prefix)?;

        let current = id == order.client_order_id();
        let change = if current {
            Some(order.request_id())
        } else {
            queued
                .iter()
                .find(|cmd| cmd.client_order_id == id)
                .map(|cmd| cmd.command_id)
        };

        if let Some(command) = change {
            // A queued sibling still reserves its original lots. Only the
            // current target is counted at its proposed size below.
            anyhow::ensure!(
                peer.is_pending_update()
                    && peer.has_pending_command(OrderStatus::PendingUpdate, command)
                    && !peer.has_pending_cancel_command()
                    && report.order_status == OrderStatus::Accepted
                    && report.filled_qty.is_zero()
                    && prefix.is_empty(),
                "class replacement command mismatch"
            );

            if current {
                continue;
            }
        } else {
            anyhow::ensure!(complete, "class peer fill not applied to native order");
        }

        if order.side() == OrderSide::Sell && peer.instrument_id() == order.instrument() {
            reserved = reserved
                .checked_add(peer.leaves_qty().as_decimal())
                .context("class sale reservation overflow")?;
        }
    }

    if order.side() == OrderSide::Sell && !order.opens_short() {
        let units = Decimal::from(order.native_units(order.lots())?);
        let required = reserved
            .checked_add(units)
            .context("class sale quantity overflow")?;
        anyhow::ensure!(
            holdings >= required,
            "class sale exceeds unreserved holdings"
        );
    }
    Ok(())
}

// A peer can fill without leaving the active set. Recheck the observations
// used for the wallet cut before dispatching a new or revised order.
async fn refresh_class_peers(
    owner: &mut SandboxOrderClient,
    replacing: Option<UUID4>,
) -> anyhow::Result<()> {
    for id in owner.journal().pending() {
        if Some(id) == replacing {
            continue;
        }
        let prior = owner
            .journal()
            .latest(id)
            .context("missing working class peer")?
            .clone();
        let current = owner.recover(id).await?;
        anyhow::ensure!(
            crate::class_recovery::same_working_order(&prior, &current),
            "class peer changed during admission"
        );
    }
    Ok(())
}

fn mark_futures_short(
    order: &mut PreparedOrder,
    verified: &VerifiedInstrument,
    scope: &ClassScope,
    cut: &ClassCut,
    strategy: StrategyId,
) -> anyhow::Result<()> {
    if verified.manifest.family == InstrumentFamily::Future
        && (cut.units < Decimal::ZERO || (cut.units.is_zero() && order.side() == OrderSide::Sell))
    {
        anyhow::ensure!(
            order.side() == OrderSide::Buy || scope.max_short_lots.is_some(),
            "short futures disabled"
        );
        order.short_strategy = Some(strategy);
        order.validate()?;
    }
    Ok(())
}

async fn prepare(
    client: &TBankClient,
    owner: &mut SandboxOrderClient,
    scope: &ClassScope,
    remaining: &[Arc<SubmitOrder>],
    cut: &ClassCut,
    peers: &[OrderAny],
    released: bool,
) -> anyhow::Result<(
    PreparedOrder,
    VerifiedInstrument,
    Option<crate::production_risk::PurchaseBudget>,
    Option<(ClassBudget, DerivativeFunding)>,
)> {
    let mut command = remaining
        .first()
        .context("missing submission leg")?
        .as_ref()
        .clone();
    // List membership stays in the native cache. Each leg goes to the broker separately.
    command.order_init.order_list_id = None;
    anyhow::ensure!(
        owner
            .journal()
            .request_for_client(command.client_order_id)
            .is_none(),
        "retained submission must be recovered"
    );
    owner.verify_no_stops().await?;
    let verified = scope.verified.refreshed(client, &scope.book).await?;
    let mapping = &verified.manifest.mapping;
    let at = clock();
    let terms = scope.book.resolve(mapping.instrument, at, at)?;
    let mut order = PreparedOrder::from_command(
        owner.journal().account(),
        &command,
        &verified,
        terms,
        at,
        scope.max_age_ns,
    )?;
    anyhow::ensure!(
        matches!(
            order.instruction(),
            OrderInstruction::LimitDay | OrderInstruction::LimitIoc
        ) || (order.instruction() == OrderInstruction::LimitFok
            && matches!(
                verified.manifest.family,
                InstrumentFamily::Bond | InstrumentFamily::Currency
            )
            && !released),
        "unsupported scoped sandbox limit instruction"
    );

    mark_futures_short(&mut order, &verified, scope, cut, command.strategy_id)?;
    verify_class_peers(
        owner.journal(),
        command.trader_id,
        &order,
        peers,
        &[],
        (&cut.orders, &cut.facts),
        cut.local_units,
        Some(scope),
    )?;

    let mut purchase = None;
    let mut funding = None;

    if client.environment() == Environment::Production {
        anyhow::ensure!(
            !released
                && owner.permits_delivery(order.instruction())
                && cut.production_inventory.is_some()
                && peers.is_empty()
                && owner.journal().pending().is_empty(),
            "production delivery requires an authorized standalone immediate limit"
        );
        order.bind_production_delivery(&verified, terms)?;
    }

    if verified.manifest.family == InstrumentFamily::Currency {
        let (rub, delivery) =
            delivery_wallets(&cut.balances, crate::accounts::delivery_asset(&verified)?)?;
        let preview = client.delivery_order_estimate(&order, terms).await?;
        verify_delivery_budget(&order, &verified, terms, &preview)?;
        preview.verify_delivery_coverage(&order, rub.free, delivery.free.as_decimal())?;
        if order.is_production_delivery() && order.side() == OrderSide::Buy {
            purchase = Some(crate::production_risk::PurchaseBudget {
                proposed: crate::production_risk::PurchaseCost::new(&order, &preview)?,
                sale_fees: HashMap::new(),
                peers: Vec::new(),
            });
        }
    } else if scope.multiple_contracts() && remaining.len() > 1 {
        anyhow::ensure!(
            owner.journal().pending().len() + remaining.len()
                <= crate::automatic_recovery::MAX_PENDING_ORDERS,
            "too many working derivative orders"
        );
    } else {
        crate::risk::check_class_capacity(client, &order, None, terms).await?;
    }

    if remaining.len() > 1
        || order.side() == OrderSide::Buy
        || !peers.is_empty()
        || matches!(
            verified.manifest.family,
            InstrumentFamily::Future | InstrumentFamily::Option | InstrumentFamily::Bond
        )
    {
        let mut tail = Vec::new();

        for next in &remaining[1..] {
            anyhow::ensure!(
                owner
                    .journal()
                    .request_for_client(next.client_order_id)
                    .is_none(),
                "retained list leg requires recovery"
            );
            let mut child = next.as_ref().clone();
            child.order_init.order_list_id = None;
            let mut pending = PreparedOrder::from_command(
                owner.journal().account(),
                &child,
                &verified,
                terms,
                at,
                scope.max_age_ns,
            )?;

            pending.short_strategy = order.short_strategy;
            pending.validate()?;
            tail.push(pending);
        }

        let (budget, _, evidence) = verify_class_funding(
            client,
            (&order, &tail),
            &verified,
            cut,
            scope,
            terms,
            (owner, command.strategy_id, None),
        )
        .await?;
        funding = evidence.map(|proof| (budget, proof));
    }

    if !peers.is_empty() {
        refresh_class_peers(owner, None).await?;
    }
    let status = client.trading_status(mapping).await?;
    if released
        || owner.require_exchange_session
        || order.instruction() == OrderInstruction::LimitFok
    {
        status.require_exchange_order(order.instruction())?;
    } else {
        anyhow::ensure!(
            status.api_trading && status.limit_orders,
            "broker limit orders unavailable"
        );
    }
    anyhow::ensure!(
        owner.active_requests().await?
            == owner
                .journal()
                .pending()
                .iter()
                .map(ToString::to_string)
                .collect(),
        "broker inventory changed before class submission"
    );
    cut.require_fresh(clock(), scope.max_age_ns)?;
    Ok((order, verified, purchase, funding))
}

struct ClassFunding<'a> {
    delivery_scope: Option<&'a ClassScope>,
    max_short_lots: Option<i64>,
    balances: &'a [AccountBalance],
    holdings: Decimal,
    margin_per_lot: Option<Decimal>,
    futures_surcharge: Decimal,
    working_surcharge: Decimal,
}

fn working_derivatives<'a>(
    journal: &'a crate::order_journal::OrderJournal,
    replacing: Option<UUID4>,
    order: &PreparedOrder,
    terms: &DatedTerms,
) -> anyhow::Result<Vec<(&'a PreparedOrder, i64)>> {
    let mut remaining = Vec::new();

    for id in journal.pending() {
        if Some(id) == replacing {
            continue;
        }
        let peer = journal
            .order(id)
            .context("missing working derivative order")?;
        let filled = journal
            .latest(id)
            .context("missing working derivative status")?
            .lots_executed;
        anyhow::ensure!(
            peer.instrument() == order.instrument()
                && peer.side() == order.side()
                && peer.short_strategy == order.short_strategy
                && peer.terms_id() == terms.id
                && (0..peer.lots()).contains(&filled),
            "incompatible working derivative order"
        );
        remaining.push((peer, peer.lots() - filled));
    }
    Ok(remaining)
}

async fn verify_class_funding(
    client: &TBankClient,
    (order, tail): (&PreparedOrder, &[PreparedOrder]),
    verified: &VerifiedInstrument,
    cut: &ClassCut,
    scope: &ClassScope,
    terms: &DatedTerms,
    (owner, strategy, replacing): (&SandboxOrderClient, StrategyId, Option<UUID4>),
) -> anyhow::Result<(ClassBudget, Decimal, Option<DerivativeFunding>)> {
    let journal = owner.journal();
    let mut fees = Decimal::ZERO;

    if let Some(risk) = &owner.derivative_risk {
        risk.validate(order.account(), strategy, scope.instruments(), clock())?;
    }

    if owner.derivative_mode.allows_day() {
        anyhow::ensure!(
            client.environment() == Environment::Sandbox
                && scope.multiple_contracts()
                && (replacing.is_none()
                    || tail.is_empty() && order.instruction() == OrderInstruction::LimitDay),
            "invalid sandbox derivative DAY admission"
        );

        if order.instruction() == OrderInstruction::LimitDay {
            if !tail.is_empty() {
                let lots = tail.iter().try_fold(order.lots(), |total, leg| {
                    total
                        .checked_add(leg.lots())
                        .context("derivative list lots overflow")
                })?;

                for leg in std::iter::once(order).chain(tail) {
                    anyhow::ensure!(
                        leg.instrument() == order.instrument()
                            && leg.instruction() == OrderInstruction::LimitDay
                            && leg.side() == OrderSide::Buy
                            && lots <= crate::risk::priced_capacity(client, leg, terms).await?,
                        "aggregate derivative lots exceed broker capacity"
                    );
                }
            }
            return scope
                .day_funding(client, owner, (order, tail), cut, strategy, replacing)
                .await;
        }
        anyhow::ensure!(
            owner.derivative_mode == DerivativeMode::DayAndIoc
                && tail.is_empty()
                && order.instruction() == OrderInstruction::LimitIoc
                && journal.pending().is_empty(),
            "standalone IOC requires explicit permission and no working derivative orders"
        );
    }
    let margin_per_lot = if order.opens_short() {
        Some(live_instruments::futures_margin(client, verified).await?.1)
    } else if verified.manifest.family == InstrumentFamily::Future
        && order.side() == OrderSide::Buy
        && !order.covers_short()
    {
        Some(live_instruments::futures_margin(client, verified).await?.0)
    } else {
        None
    };
    let mut futures_surcharge = Decimal::ZERO;
    let mut working_surcharge = Decimal::ZERO;

    if verified.manifest.family == InstrumentFamily::Future {
        for leg in std::iter::once(order).chain(tail) {
            let (extra, fee) = client
                .sandbox_futures_surcharge(leg, leg.lots(), terms, margin_per_lot)
                .await?;
            fees = fees.checked_add(fee).context("derivative fees overflow")?;
            futures_surcharge = futures_surcharge
                .checked_add(extra)
                .context("futures list margin overflow")?;
        }

        // A replacement releases only its target. Reprice the remaining
        // quantity of every other order, including partial reductions.
        for (peer, lots) in working_derivatives(journal, replacing, order, terms)? {
            let (extra, fee) = client
                .sandbox_futures_surcharge(peer, lots, terms, margin_per_lot)
                .await?;
            fees = fees.checked_add(fee).context("derivative fees overflow")?;
            working_surcharge = working_surcharge
                .checked_add(extra)
                .context("working futures reserve overflow")?;
        }
    } else if verified.manifest.family == InstrumentFamily::Option {
        let peers = working_derivatives(journal, replacing, order, terms)?;
        let proposed = std::iter::once(order)
            .chain(tail)
            .map(|leg| (leg, leg.lots()));

        for (leg, lots) in proposed.chain(peers) {
            let quote = client
                .estimate_option_premium(leg, lots, verified, terms)
                .await?;
            fees = fees
                .checked_add(quote.commission.as_decimal())
                .context("derivative fees overflow")?;
            // Sandbox cash reservations use the broker's contract count.
            // A higher fee cannot consume another leg's budget.
            anyhow::ensure!(
                quote.commission.as_decimal()
                    <= crate::risk::sandbox_commission_allowance(
                        quote.broker_premium.as_decimal()
                    )?,
                "option commission exceeds sandbox allowance"
            );
        }
    }
    let funding = ClassFunding {
        working_surcharge,
        futures_surcharge,
        max_short_lots: scope.max_short_lots,
        delivery_scope: Some(scope),
        balances: &cut.balances,
        holdings: cut.local_units,
        margin_per_lot,
    };
    let budget = if tail.is_empty() {
        verify_group_cash(journal, replacing, order, verified, terms, &funding)?
    } else {
        verify_pending_cash(journal, replacing, order, verified, terms, &funding, tail)?
    };

    let mut funding_evidence = None;

    if let Some(risk) = &owner.derivative_risk {
        let observations = cut
            .sandbox_risk
            .as_deref()
            .context("missing derivative risk observations")?;
        let (held, projected) = budget.check_profile(risk, order, tail, cut.local_units)?;
        let fees = Money::from_decimal_exact(fees, Currency::RUB())?;
        let fees_nanos = crate::execution::money_nanos(fees)?;
        let adjusted_equity_nanos = risk.check_portfolio(
            scope.instruments(),
            &[&observations.before, &observations.after],
            [(order.instrument(), held, projected)],
            Some(&observations.deposits),
            fees_nanos,
            clock(),
        )?;
        funding_evidence = Some(DerivativeFunding {
            held,
            projected,
            debit: budget.debit,
            remaining: budget.remaining,
            queue_debit: Decimal::ZERO,
            adjusted_equity_nanos,
            fees_nanos,
        });
    }
    Ok((budget, fees, funding_evidence))
}

#[derive(Debug)]
struct ClassBudget {
    tail_debit: Decimal,
    lots: i64,
    debit: Decimal,
    remaining: Decimal,
}

impl ClassBudget {
    fn positions(&self, order: &PreparedOrder, held: Decimal) -> anyhow::Result<(i64, i64)> {
        let units = order.native_units(self.lots)?;
        anyhow::ensure!(held.is_integer(), "fractional derivative position");
        let held = i64::try_from(held)?;
        let projected = match order.side() {
            OrderSide::Buy => held.checked_add(units),
            OrderSide::Sell => held.checked_sub(units),
        }
        .context("derivative position overflow")?;
        anyhow::ensure!(
            (held == 0 || projected == 0 || held.signum() == projected.signum())
                && (projected >= 0 || order.short_strategy.is_some()),
            "derivative reversal or unmarked short position"
        );
        Ok((held, projected))
    }

    fn check_profile(
        &self,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        order: &PreparedOrder,
        tail: &[PreparedOrder],
        held: Decimal,
    ) -> anyhow::Result<(i64, i64)> {
        let largest = tail
            .iter()
            .map(PreparedOrder::lots)
            .fold(order.lots(), i64::max);
        let (held, projected) = self.positions(order, held)?;
        risk.check_position(
            order.instrument(),
            u64::try_from(order.native_units(largest)?)?,
            projected,
        )?;
        anyhow::ensure!(
            self.debit <= Decimal::try_from_i128_with_scale(risk.max_batch_debit_rub_nanos, 9)?
                && self.remaining >= Decimal::try_from_i128_with_scale(risk.min_free_rub_nanos, 9)?,
            "derivative debit or free cash limit exceeded"
        );
        Ok((held, projected))
    }
}

// With several limits the broker's block cannot be attributed to one
// request. Require free funds for the proposed buy and cover the entire
// resulting group, including fees on sales, at the same valuation.
fn verify_group_cash(
    journal: &crate::order_journal::OrderJournal,
    replacing: Option<UUID4>,
    order: &PreparedOrder,
    verified: &VerifiedInstrument,
    terms: &DatedTerms,
    funding: &ClassFunding<'_>,
) -> anyhow::Result<ClassBudget> {
    verify_pending_cash(journal, replacing, order, verified, terms, funding, &[])
}

fn verify_pending_cash(
    journal: &crate::order_journal::OrderJournal,
    replacing: Option<UUID4>,
    order: &PreparedOrder,
    verified: &VerifiedInstrument,
    terms: &DatedTerms,
    funding: &ClassFunding<'_>,
    tail: &[PreparedOrder],
) -> anyhow::Result<ClassBudget> {
    let rub = funding
        .balances
        .first()
        .filter(|row| row.currency == Currency::RUB())
        .context("missing class settlement wallet")?;
    let margin = funding.margin_per_lot;

    if order.short_strategy.is_some() {
        order.validate()?;
    }
    let mut proposed = class_cash_requirement(order, verified, terms, margin)?;
    let mut requested = order.lots();

    for child in tail {
        anyhow::ensure!(
            matches!(
                verified.manifest.family,
                InstrumentFamily::Bond
                    | InstrumentFamily::Future
                    | InstrumentFamily::Currency
                    | InstrumentFamily::Option
            ) && child.side() == order.side()
                && child.short_strategy == order.short_strategy
                && child.instrument() == order.instrument(),
            "invalid pending class list"
        );
        requested = requested
            .checked_add(child.lots())
            .context("pending class lots overflow")?;
        proposed = proposed
            .checked_add(class_cash_requirement(child, verified, terms, margin)?)
            .context("pending class cash overflow")?;
    }
    // Only the proposed legs carry fresh order-specific estimates. Never
    // use their margin to release collateral on an earlier order.
    proposed = proposed
        .checked_add(funding.futures_surcharge)
        .context("futures order reserve overflow")?;
    // A peer may already be covered by the broker block. Count it
    // against total funds without debiting the free wallet twice.
    let mut required = proposed
        .checked_add(funding.working_surcharge)
        .context("working futures reserve overflow")?;
    let mut includes_purchase = false;

    // The guarantee covers both held contracts and working lots. Never
    // release the portion attributable to an existing position.
    let held_collateral = if let Some(per_lot) = margin {
        let lot = terms.money.lot_size;
        anyhow::ensure!(
            (funding.holdings >= Decimal::ZERO || order.opens_short())
                && funding.holdings.checked_rem(lot) == Some(Decimal::ZERO),
            "invalid futures contract inventory"
        );
        funding
            .holdings
            .abs()
            .checked_div(lot)
            .and_then(|lots| lots.checked_mul(per_lot))
            .context("futures position collateral overflow")?
    } else {
        Decimal::ZERO
    };
    required = required
        .checked_add(held_collateral)
        .context("held collateral overflow")?;
    let pending = journal.pending();
    let mut available = rub.free.as_decimal();

    // Only a sole replacement can use the original order's reservation.
    if let Some(target) = replacing
        && pending.as_slice() == [target]
        && (order.opens_short() || (order.side() == OrderSide::Buy && !order.covers_short()))
    {
        let original = journal
            .order(target)
            .context("missing original class order")?;
        let prior = class_cash_requirement(original, verified, terms, margin)?;
        available = available
            .checked_add(rub.locked.as_decimal().min(prior))
            .context("class replacement credit overflow")?;
    }

    for id in pending {
        if Some(id) != replacing {
            let peer = journal.order(id).context("missing working class peer")?;
            let executed = journal
                .latest(id)
                .context("missing class peer status")?
                .lots_executed;

            if peer.instrument() != order.instrument() {
                let scope = funding
                    .delivery_scope
                    .context("unscoped working delivery order")?;
                let item = delivery_peer(Some(scope), order, peer)?;
                includes_purchase |= peer.side() == OrderSide::Buy;
                let dated = scope.book.resolve(
                    peer.instrument(),
                    peer.prepared_at(),
                    peer.prepared_at(),
                )?;
                anyhow::ensure!(item.terms_id == dated.id, "working delivery terms changed");
                required = required
                    .checked_add(remaining_cash_requirement(
                        peer, item, dated, executed, None,
                    )?)
                    .context("working delivery cash overflow")?;
                continue;
            }
            anyhow::ensure!(
                peer.side() == order.side() && peer.short_strategy == order.short_strategy,
                "incompatible working class exposure"
            );

            let leaves = peer
                .lots()
                .checked_sub(executed)
                .context("invalid class execution quantity")?;
            requested = requested
                .checked_add(leaves)
                .context("working class lots overflow")?;
            required = required
                .checked_add(remaining_cash_requirement(
                    peer, verified, terms, executed, margin,
                )?)
                .context("working class cash overflow")?;
        }
    }

    if order.short_strategy.is_some() {
        let lot = terms.money.lot_size;
        anyhow::ensure!(
            verified.manifest.family == InstrumentFamily::Future
                && funding.holdings <= Decimal::ZERO
                && funding.holdings.checked_rem(lot) == Some(Decimal::ZERO),
            "invalid signed futures inventory"
        );
        let held = funding
            .holdings
            .abs()
            .checked_div(lot)
            .context("invalid futures lot")?;
        if order.opens_short() {
            let limit = funding.max_short_lots.context("short futures disabled")?;
            anyhow::ensure!(
                verified.short_enabled() == Some(true)
                    && held
                        .checked_add(Decimal::from(requested))
                        .is_some_and(|total| total <= Decimal::from(limit)),
                "short sale unavailable or lot limit exceeded"
            );
        } else {
            anyhow::ensure!(
                Decimal::from(requested) <= held,
                "purchase exceeds uncovered short position"
            );
        }
    } else if !tail.is_empty() && order.side() == OrderSide::Sell {
        anyhow::ensure!(
            funding.holdings >= Decimal::from(order.native_units(requested)?),
            "insufficient unreserved class holdings"
        );
    }
    let aggregate = if includes_purchase
        || order.opens_short()
        || (order.side() == OrderSide::Buy && !order.covers_short())
    {
        rub.total
    } else {
        rub.free
    };
    anyhow::ensure!(
        available >= proposed && aggregate.as_decimal() >= required,
        "insufficient funds for working class orders"
    );
    Ok(ClassBudget {
        tail_debit: Decimal::ZERO,
        lots: requested,
        debit: required
            .checked_sub(held_collateral)
            .context("derivative debit overflow")?,
        remaining: (available - proposed).min(aggregate.as_decimal() - required),
    })
}

// The group reservation includes a commission allowance for every order.
// Reject a higher broker quote before it can consume a peer's allowance.
fn verify_delivery_budget(
    order: &PreparedOrder,
    verified: &VerifiedInstrument,
    terms: &DatedTerms,
    preview: &crate::production_cash::ProductionOrderPreview,
) -> anyhow::Result<()> {
    let required = match order.side() {
        OrderSide::Buy => preview.estimated_cash_movement,
        OrderSide::Sell => preview.commission,
    };
    anyhow::ensure!(
        required.as_decimal() <= class_cash_requirement(order, verified, terms, None)?,
        "broker estimate exceeds sandbox delivery reservation"
    );
    Ok(())
}

fn replacement_delivery_units(
    original: &PreparedOrder,
    delivery: &AccountBalance,
) -> anyhow::Result<Decimal> {
    if original.side() == OrderSide::Buy {
        return Ok(delivery.free.as_decimal());
    }
    let released = Decimal::from(original.native_units(original.lots())?);
    anyhow::ensure!(
        delivery.locked.as_decimal() >= released,
        "missing original delivery reservation"
    );
    delivery
        .free
        .as_decimal()
        .checked_add(released)
        .context("delivery replacement units overflow")
}

fn delivery_wallets(
    balances: &[AccountBalance],
    asset: Currency,
) -> anyhow::Result<(&AccountBalance, &AccountBalance)> {
    let rub = balances
        .first()
        .filter(|row| row.currency == Currency::RUB())
        .context("missing settlement wallet")?;
    let mut matched = balances.iter().filter(|row| row.currency == asset);
    let delivery = matched.next().context("missing delivery wallet")?;
    anyhow::ensure!(
        asset != rub.currency && matched.next().is_none(),
        "ambiguous delivery wallet"
    );
    Ok((rub, delivery))
}

fn verify_deliverable_replacement(
    revised: &PreparedOrder,
    verified: &VerifiedInstrument,
    terms: &DatedTerms,
    asset: Currency,
    balances: &[AccountBalance],
    units: Decimal,
) -> anyhow::Result<()> {
    let (rub, delivery) = delivery_wallets(balances, asset)?;
    let nominal = live_instruments::money(&verified.source["instrument"]["nominal"], asset)?;
    anyhow::ensure!(
        verified.manifest.family == InstrumentFamily::Currency
            && delivery.total.as_decimal() == units
            && matches!(terms.money.quotation,
                QuoteConvention::CurrencyPerQuoteNominal { quote_nominal }
                if nominal == quote_nominal),
        "deliverable instrument or wallet mismatch"
    );
    // Grouped replacements also pass the free cash and aggregate checks.
    let required = class_cash_requirement(revised, verified, terms, None)?;
    if revised.side() == OrderSide::Buy {
        anyhow::ensure!(
            rub.total.as_decimal() >= required,
            "insufficient replacement cash"
        );
    } else {
        let quantity = Decimal::from(revised.native_units(revised.lots())?);
        anyhow::ensure!(
            units >= quantity && rub.free.as_decimal() >= required,
            "insufficient delivery quantity or commission"
        );
    }
    Ok(())
}

fn verify_bond_replacement(
    revised: &PreparedOrder,
    verified: &VerifiedInstrument,
    terms: &DatedTerms,
    admitted: &BondOrderEconomics,
    balances: &[AccountBalance],
    units: Decimal,
) -> anyhow::Result<()> {
    let [wallet] = balances else {
        anyhow::bail!("expected one bond wallet");
    };
    let quantity = Decimal::from(revised.native_units(revised.lots())?);
    let current = bond_economics(
        verified,
        terms,
        revised.side(),
        quantity,
        revised
            .native_price()
            .context("missing replacement limit")?,
    )?;
    // A single buy may reuse its block. Groups also pass verify_group_cash.
    let available = if revised.side() == OrderSide::Buy {
        wallet.total
    } else {
        wallet.free
    };
    anyhow::ensure!(
        &current == admitted
            && wallet.currency == Currency::RUB()
            && available.as_decimal()
                >= Decimal::try_from_i128_with_scale(current.cash_required.amount_nanos, 9)?
            && units >= current.title_required,
        "bond terms changed or replacement exceeds cash or title"
    );
    Ok(())
}

fn class_cash_requirement(
    order: &PreparedOrder,
    verified: &VerifiedInstrument,
    terms: &DatedTerms,
    margin_per_lot: Option<Decimal>,
) -> anyhow::Result<Decimal> {
    remaining_cash_requirement(order, verified, terms, 0, margin_per_lot)
}

fn remaining_cash_requirement(
    order: &PreparedOrder,
    verified: &VerifiedInstrument,
    terms: &DatedTerms,
    executed: i64,
    margin_per_lot: Option<Decimal>,
) -> anyhow::Result<Decimal> {
    anyhow::ensure!(
        (0..order.lots()).contains(&executed),
        "invalid remaining class quantity"
    );

    if verified.manifest.family == InstrumentFamily::Future {
        order.verify_futures_tick(terms)?;
    }
    let price = order.native_price().context("missing scoped order limit")?;
    let units = Decimal::from(order.native_units(order.lots() - executed)?);
    if verified.manifest.family == InstrumentFamily::Bond {
        let cash = bond_economics(verified, terms, order.side(), units, price)?.cash_required;
        return Ok(Decimal::try_from_i128_with_scale(cash.amount_nanos, 9)?);
    }
    let notional = terms
        .money
        .consideration(price, units, QuantityUnit::Native)?;
    let notional = Decimal::try_from_i128_with_scale(notional.amount_nanos, 9)?.abs();
    // Closing either side consumes commission without opening new exposure.
    let principal =
        if (order.side() == OrderSide::Sell && !order.opens_short()) || order.covers_short() {
            Decimal::ZERO
        } else if verified.manifest.family == InstrumentFamily::Future {
            margin_per_lot
                .filter(|value| *value > Decimal::ZERO)
                .context("missing futures margin")?
                .checked_mul(Decimal::from(order.lots() - executed))
                .context("futures collateral overflow")?
        } else {
            notional
        };
    principal
        .checked_add(crate::risk::sandbox_commission_allowance(notional)?)
        .context("sandbox purchase cost overflow")
}

pub(crate) fn bond_economics(
    verified: &crate::provider::VerifiedInstrument,
    terms: &DatedTerms,
    side: OrderSide,
    quantity: Decimal,
    price: Decimal,
) -> anyhow::Result<BondOrderEconomics> {
    use nautilus_model::{
        financial::{ExactMoney, QuantityUnit},
        instruments::bond::BondOrderEconomics,
    };

    let accrued =
        live_instruments::money(&verified.source["instrument"]["aciValue"], Currency::RUB())?;
    anyhow::ensure!(
        accrued >= Decimal::ZERO
            && price > Decimal::ZERO
            && quantity > Decimal::ZERO
            && quantity.checked_rem(Decimal::from(verified.manifest.mapping.lot_size))
                == Some(Decimal::ZERO),
        "invalid broker bond quotation"
    );
    let consideration =
        terms
            .money
            .bond_consideration(price, quantity, QuantityUnit::Native, accrued)?;
    let dirty = consideration.dirty()?;
    // The sandbox charges 0.05%. Round reservation upward because the final debit is broker-owned.
    let fee = dirty
        .amount_nanos
        .checked_add(1_999_999)
        .context("bond fee bound overflow")?
        / 2_000_000
        * 1_000;
    let fee = ExactMoney {
        currency: dirty.currency,
        amount_nanos: fee,
    };
    Ok(BondOrderEconomics {
        consideration,
        cash_required: if side == OrderSide::Buy {
            dirty.checked_add(fee)?
        } else {
            fee
        },
        title_required: if side == OrderSide::Sell {
            quantity
        } else {
            Decimal::ZERO
        },
    })
}

enum ClassPublication {
    Submit(UUID4, Decimal),
    Query(UUID4, Box<OrderAny>),
    Existing(UUID4),
    Cancel(UUID4),
}

impl ClassPublication {
    fn request(&self) -> UUID4 {
        match self {
            Self::Submit(id, _) | Self::Query(id, _) | Self::Existing(id) | Self::Cancel(id) => *id,
        }
    }

    // A broker order-state read, never the CancelOrder reply, proves
    // termination. Trades and fees still require full settlement evidence.
    fn confirmed_empty_cancel(
        &self,
        journal: &crate::order_journal::OrderJournal,
        report: &OrderStatusReport,
    ) -> anyhow::Result<bool> {
        let Self::Cancel(request) = self else {
            return Ok(false);
        };

        if report.order_status != OrderStatus::Canceled || !report.filled_qty.is_zero() {
            return Ok(false);
        }
        journal.require_consistent_executions()?;
        let id = report
            .client_order_id
            .context("missing canceled client order")?;
        let observed = journal
            .latest(*request)
            .context("missing cancellation observation")?;
        anyhow::ensure!(
            journal.current_query_request(id, Some(report.venue_order_id))? == *request
                && observed.venue_order_id == report.venue_order_id.as_str(),
            "canceled class order outside current request"
        );
        Ok(
            observed.status == crate::orders::BrokerOrderStatus::Cancelled
                && observed.lots_executed == 0
                && observed
                    .actual_commission
                    .is_none_or(|fee| fee.amount_nanos == 0)
                && journal.has_complete_execution_prefix(*request)?,
        )
    }

    fn needs_acceptance(&self) -> bool {
        match self {
            Self::Submit(..) => true,
            Self::Query(_, order) => order.status() == OrderStatus::Submitted,
            Self::Existing(_) | Self::Cancel(_) => false,
        }
    }

    fn publish_partial(
        &self,
        journal: &crate::order_journal::OrderJournal,
        scope: &ClassScope,
        id: ClientId,
        report: OrderStatusReport,
        sender: &EventSender<ExecutionEvent>,
    ) -> anyhow::Result<()> {
        let request = self.request();
        // A sparse status can acknowledge the submission, but cannot supply
        // trades. A complete prefix still requires the retained price terms.
        if !journal.has_complete_execution_prefix(request)? {
            if let Self::Query(_, order) = self {
                crate::recovery::verify_order_report_identity(order, order.trader_id(), &report)?;
            }

            if self.needs_acceptance() {
                send(
                    sender,
                    ExecutionEvent::Report(ExecutionReport::Order(Box::new(report))),
                )?;
            }
            return Ok(());
        }
        self.publish_facts(journal, scope, id, report, false, sender)
    }

    fn publish_facts(
        &self,
        journal: &crate::order_journal::OrderJournal,
        scope: &ClassScope,
        id: ClientId,
        report: OrderStatusReport,
        status_sent: bool,
        sender: &EventSender<ExecutionEvent>,
    ) -> anyhow::Result<()> {
        let request = self.request();
        let facts = journal.class_execution_facts(
            request,
            scope.listing(report.instrument_id)?,
            &scope.book,
        )?;

        if let Self::Query(_, order) = self {
            crate::recovery::verify_active_fact_prefix(order, order.trader_id(), &report, &facts)?;
        }
        crate::execution_client::publish_partial(
            report,
            ExecutionFactBatch {
                client_id: id,
                facts,
            },
            !status_sent && self.needs_acceptance(),
            sender,
        )
    }
}

fn local_contract_report(
    journal: &crate::order_journal::OrderJournal,
    request: UUID4,
    orders: &[OrderStatusReport],
) -> anyhow::Result<OrderStatusReport> {
    let order = journal
        .order(request)
        .context("missing local contract intent")?;
    let mut matching = orders
        .iter()
        .filter(|row| row.client_order_id == Some(order.client_order_id()));
    let report = matching.next().context("missing local contract report")?;
    anyhow::ensure!(
        matching.next().is_none() && report.instrument_id == order.instrument(),
        "ambiguous local contract report"
    );
    Ok(report.clone())
}

// A broker cut can precede delivery to the native cache. Accept missing
// suffixes only after matching every execution already applied by the engine.
fn verify_contract_query_prefix(
    cached: &OrderAny,
    report: &OrderStatusReport,
    facts: &[ExecutionFillFact],
) -> anyhow::Result<()> {
    if report.order_status.is_open() {
        crate::recovery::verify_active_fact_prefix(cached, cached.trader_id(), report, facts)?;
    } else {
        let fills = facts
            .iter()
            .cloned()
            .map(ExecutionFillFact::into_final_report)
            .collect::<anyhow::Result<Vec<_>>>()?;
        crate::recovery::verify_report_prefix_with(
            cached,
            cached.trader_id(),
            report,
            &fills,
            |actual, expected| {
                // The original order event can precede fee settlement.
                // Only the engine can apply the final fee to the position.
                if actual.commission.is_none() {
                    crate::recovery::match_fill_identity(actual, expected)
                } else {
                    crate::recovery::match_fill(actual, expected)
                }
            },
        )?;
    }
    Ok(())
}

fn publish_contract_queries(
    journal: &crate::order_journal::OrderJournal,
    id: ClientId,
    requests: Vec<ClassPublication>,
    cut: &ClassCut,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<()> {
    let mut seen = HashSet::new();
    let mut ready = Vec::with_capacity(requests.len());

    // Validate the entire selection before publishing any member. The cut
    // can also contain unrelated contracts and their executions.
    for publication in requests {
        let ClassPublication::Query(request, cached) = publication else {
            anyhow::bail!("production contract recovery is read-only");
        };
        let report = local_contract_report(journal, request, &cut.orders)?;
        anyhow::ensure!(
            journal.is_production_contract(request) && seen.insert(report.venue_order_id),
            "duplicate or foreign contract query"
        );
        crate::recovery::retained_submission(journal, &cached, &report)?
            .context("missing local contract submission")?;
        let batch = ExecutionFactBatch {
            client_id: id,
            facts: cut
                .facts
                .iter()
                .filter(|fact| fact.venue_order_id == report.venue_order_id)
                .cloned()
                .collect(),
        };

        if !batch.facts.is_empty() {
            batch.validate()?;
        }
        let facts = batch.facts;

        verify_contract_query_prefix(&cached, &report, &facts)?;
        ready.push((cached, report, facts));
    }

    for (cached, report, facts) in ready {
        publish_contract_progress(id, &cached, report, facts, sender)?;
    }
    Ok(())
}

async fn publish_order(
    client: &TBankClient,
    owner: &mut SandboxOrderClient,
    scope: &ClassScope,
    account: AccountId,
    id: ClientId,
    publication: ClassPublication,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<()> {
    let request = publication.request();
    anyhow::ensure!(
        !owner.journal().is_production_contract(request),
        "production contract recovery requires a full account snapshot"
    );
    let resting = owner
        .journal()
        .order(request)
        .is_some_and(|order| order.instruction() == OrderInstruction::LimitDay);
    let mut observation = owner.recover(request).await?;
    for _ in 0..5 {
        if observation.status.is_terminal() || (resting && observation.lots_executed == 0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(350)).await;
        observation = owner.recover(request).await?;
    }
    let order = owner
        .journal()
        .order(request)
        .context("missing retained class order")?;
    let report = reports::order_report(account, order, &observation)?;
    if publication.confirmed_empty_cancel(owner.journal(), &report)? {
        return publish_confirmed_order(id, report, Vec::new(), sender);
    }

    // Multi-contract orders first publish after the account cut. Even a
    // resting order may partially fill between the status read and that cut.
    let mut status_sent = false;
    // An immediate limit can still be settling. Keep the command lane closed
    // until the canceled remainder, fees and both wallets reconcile.
    if !scope.multiple_contracts() && !order.is_production_delivery() {
        if report.order_status == OrderStatus::PartiallyFilled {
            let complete = owner.journal().has_complete_execution_prefix(request)?;
            publication.publish_partial(owner.journal(), scope, id, report.clone(), sender)?;

            if complete || !resting {
                return Ok(());
            }
            status_sent = publication.needs_acceptance();
            // The submission is acknowledged. A sparse DAY status may still
            // gain independently confirmed trades from the account operation.
        }

        if !observation.status.is_terminal() && order.instruction() != OrderInstruction::LimitDay {
            return send(
                sender,
                ExecutionEvent::Report(ExecutionReport::Order(Box::new(report))),
            );
        }
    }
    let mut last = None;

    for _ in 0..6 {
        match scope
            .reconcile(client, owner, account, ClassRefresh::Current)
            .await
        {
            Ok(cut) => {
                let state = cut.account_state(account, scope);
                let report = cut
                    .orders
                    .into_iter()
                    .find(|row| {
                        row.client_order_id == report.client_order_id
                            && row.venue_order_id == report.venue_order_id
                    })
                    .context("class order changed during publication")?;

                if report.order_status == OrderStatus::PartiallyFilled {
                    publication.publish_facts(
                        owner.journal(),
                        scope,
                        id,
                        report,
                        status_sent,
                        sender,
                    )?;
                    return send(sender, ExecutionEvent::Account(state));
                }

                let facts: Vec<_> = cut
                    .facts
                    .into_iter()
                    .filter(|fact| fact.client_order_id == report.client_order_id)
                    .collect();

                if let ClassPublication::Submit(_, units) = publication
                    && report.order_status == OrderStatus::Accepted
                {
                    anyhow::ensure!(
                        facts.is_empty() && cut.units == units,
                        "class position changed before acceptance"
                    );
                    return publish_resting_order(&report, None, state, sender);
                }
                publish_confirmed_order(id, report, facts, sender)?;
                return send(sender, ExecutionEvent::Account(state));
            }
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(last.context("class settlement evidence missing")?)
}

// A fresh valuation can have a new observation time even without any
// cash movement. Compare immutable lifecycle postings independently.
fn submission_wallet_applied(
    last: &AccountState,
    state: &AccountState,
    accepted_at: UnixNanos,
) -> bool {
    use crate::lifecycle::ACCOUNT_EVIDENCE;

    last.account_id == state.account_id
        && last.account_type == state.account_type
        && last.base_currency == state.base_currency
        && (accepted_at..=state.ts_event).contains(&last.ts_event)
        && last.balances == state.balances
        && last
            .info
            .as_ref()
            .and_then(|info| info.get(ACCOUNT_EVIDENCE))
            == state
                .info
                .as_ref()
                .and_then(|info| info.get(ACCOUNT_EVIDENCE))
}

// Only the pending command can advance its native venue ID. A later
// poll verifies the applied revision before publishing fills or balances.
fn pending_replacement_update(
    journal: &crate::order_journal::OrderJournal,
    cache: &Cache,
    trader: TraderId,
    client: ClientId,
    report: &OrderStatusReport,
    request: UUID4,
) -> anyhow::Result<Option<OrderUpdated>> {
    let id = report
        .client_order_id
        .context("missing replacement client ID")?;
    let order = cache.try_order_owned(&id)?;
    anyhow::ensure!(
        cache.client_id(&id) == Some(&client)
            && order.is_reduce_only() == report.reduce_only
            && journal.request_for_client(id) == Some(request),
        "class replacement recovery owner changed"
    );
    let updates = crate::execution_client::confirmed_updates(journal, &order, report, trader)?;
    let update = match updates.as_slice() {
        [] => return Ok(None),
        [update] if order.has_pending_command(OrderStatus::PendingUpdate, request) => *update,
        _ => anyhow::bail!("class replacement does not match pending native command"),
    };
    let mut projected = order;
    projected.apply(OrderEventAny::Updated(update))?;
    crate::recovery::verify_order_report_identity(&projected, trader, report)?;
    Ok(Some(update))
}

// Republish only a verified suffix of the original request. The next
// lifecycle pass must observe the applied result in the native cache.
fn recover_submission(
    cache: &Cache,
    trader: TraderId,
    client: ClientId,
    account: AccountId,
    report: &OrderStatusReport,
    facts: Vec<ExecutionFillFact>,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<bool> {
    let id = report
        .client_order_id
        .context("missing submission client order ID")?;
    let order = cache.try_order_owned(&id)?;
    anyhow::ensure!(
        cache.client_id(&id) == Some(&client)
            && report.account_id == account
            && order.is_reduce_only() == report.reduce_only
            && (matches!(
                order.status(),
                OrderStatus::Submitted | OrderStatus::Accepted | OrderStatus::PartiallyFilled
            ) || order.is_closed()),
        "class submission ownership or lifecycle conflict"
    );
    let complete = if report.order_status.is_open() {
        crate::recovery::verify_active_fact_prefix(&order, trader, report, &facts)?
    } else {
        let fills = facts
            .iter()
            .cloned()
            .map(ExecutionFillFact::into_final_report)
            .collect::<Result<Vec<_>, _>>()?;
        crate::recovery::verify_report_prefix_with(
            &order,
            trader,
            report,
            &fills,
            |actual, expected| crate::recovery::match_fill_with_cache(cache, actual, expected),
        )?
    };

    if !complete {
        if report.order_status == OrderStatus::PartiallyFilled {
            crate::execution_client::publish_partial(
                report.clone(),
                ExecutionFactBatch {
                    client_id: client,
                    facts,
                },
                order.status() == OrderStatus::Submitted,
                sender,
            )?;
        } else {
            publish_confirmed_order(client, report.clone(), facts, sender)?;
        }
    }
    Ok(complete)
}

// A strategy can act synchronously on OrderAccepted or OrderUpdated.
// Deliver the verified reservation first on the same execution channel.
fn publish_resting_order(
    report: &OrderStatusReport,
    update: Option<OrderUpdated>,
    state: AccountState,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        report.order_status == OrderStatus::Accepted
            && report.filled_qty.is_zero()
            && report.account_id == state.account_id
            && state.ts_event >= report.ts_accepted,
        "reservation differs from accepted order"
    );
    let event = if let Some(update) = update {
        anyhow::ensure!(
            update.account_id == Some(state.account_id)
                && update.instrument_id == report.instrument_id
                && Some(update.client_order_id) == report.client_order_id
                && update.venue_order_id == Some(report.venue_order_id)
                && update.price == report.price
                && update.quantity == report.quantity
                && state.ts_event >= update.ts_event,
            "reservation differs from confirmed replacement"
        );
        ExecutionEvent::Order(OrderEventAny::Updated(update))
    } else {
        ExecutionEvent::Report(ExecutionReport::Order(Box::new(report.clone())))
    };
    send(sender, ExecutionEvent::Account(state))?;
    send(sender, event)
}

#[derive(Debug, PartialEq, Eq)]
enum ContractReplay {
    Applied,
    Published,
    Waiting,
}

// The broker can accept or fill a purchase before the native event channel
// delivers its submission. Validate the entire cut before replaying a single
// transition, then wait for the execution engine to apply it.
fn publish_contract_replay(
    view: &CacheView,
    scope: &ClassScope,
    journal: &crate::order_journal::OrderJournal,
    (trader, client, account): (TraderId, ClientId, AccountId),
    cut: &ClassCut,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<ContractReplay> {
    let cache = view.try_borrow()?;
    let replay = verify_contract_replay(
        &cache,
        journal,
        trader,
        client,
        account,
        &cut.orders,
        &cut.facts,
    )?;
    let mut resting = None;
    let mut waiting = false;

    for (report, applied) in cut.orders.iter().zip(replay) {
        if applied.is_some() {
            continue;
        }
        let id = report.client_order_id.context("missing contract owner")?;
        let cached = cache.try_order_owned(&id)?;
        if matches!(
            cached.status(),
            OrderStatus::Initialized | OrderStatus::Released
        ) {
            let submitted = crate::recovery::retained_submission(journal, &cached, report)?
                .context("missing durable contract submission")?;
            send(
                sender,
                ExecutionEvent::Order(OrderEventAny::Submitted(submitted)),
            )?;
            return Ok(ContractReplay::Published);
        }

        if cached.status() == OrderStatus::PendingCancel
            && report.order_status.is_open()
            && cached.filled_qty() == report.filled_qty
        {
            // An unchanged working order does not resolve a cancellation.
            waiting = true;
            continue;
        }

        if report.order_status == OrderStatus::Accepted {
            anyhow::ensure!(
                cached.status() == OrderStatus::Submitted,
                "unexpected contract acceptance"
            );
            resting = Some(report);
            continue;
        }
        anyhow::ensure!(
            matches!(
                cached.status(),
                OrderStatus::Submitted
                    | OrderStatus::Accepted
                    | OrderStatus::PendingCancel
                    | OrderStatus::PartiallyFilled
                    | OrderStatus::Filled
                    | OrderStatus::Canceled
            ),
            "unexpected working contract transition"
        );
        let facts = cut
            .facts
            .iter()
            .filter(|fact| fact.venue_order_id == report.venue_order_id)
            .cloned()
            .collect();
        publish_contract_progress(client, &cached, report.clone(), facts, sender)?;
        return Ok(ContractReplay::Published);
    }
    drop(cache);

    if waiting {
        return Ok(ContractReplay::Waiting);
    }

    if let Some(report) = resting {
        let native = native_inventory(
            view,
            scope,
            account,
            trader,
            client,
            cut,
            InventoryCheck::ContractReservation(journal),
        )?;
        anyhow::ensure!(
            native
                .last_event()
                .is_some_and(|last| last.ts_event <= cut.at),
            "stale contract reservation"
        );
        publish_resting_order(report, None, cut.account_state(account, scope), sender)?;
        return Ok(ContractReplay::Published);
    }
    Ok(ContractReplay::Applied)
}

fn publish_contract_progress(
    id: ClientId,
    cached: &OrderAny,
    report: OrderStatusReport,
    facts: Vec<ExecutionFillFact>,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<()> {
    if cached.status() == OrderStatus::PendingCancel
        && report.order_status.is_open()
        && crate::recovery::verify_unsettled_fact_prefix(
            cached,
            cached.trader_id(),
            &report,
            &facts,
        )?
    {
        return Ok(());
    }

    if report.order_status == OrderStatus::PartiallyFilled {
        crate::recovery::verify_active_fact_prefix(cached, cached.trader_id(), &report, &facts)?;
        return crate::execution_client::publish_partial(
            report,
            ExecutionFactBatch {
                client_id: id,
                facts,
            },
            cached.status() == OrderStatus::Submitted,
            sender,
        );
    }
    publish_confirmed_order(id, report, facts, sender)
}

fn publish_confirmed_order(
    id: ClientId,
    report: OrderStatusReport,
    facts: Vec<ExecutionFillFact>,
    sender: &EventSender<ExecutionEvent>,
) -> anyhow::Result<()> {
    if report.order_status.is_open() {
        anyhow::ensure!(
            report.order_status == OrderStatus::Accepted
                && report.filled_qty.is_zero()
                && facts.is_empty(),
            "unexpected open class execution"
        );
        return send(
            sender,
            ExecutionEvent::Report(ExecutionReport::Order(Box::new(report))),
        );
    }
    let fills = facts
        .iter()
        .cloned()
        .map(ExecutionFillFact::into_final_report)
        .collect::<Result<Vec<_>, _>>()?;

    if !facts.is_empty() {
        let batch = ExecutionFactBatch {
            client_id: id,
            facts,
        };
        batch.validate()?;
        send(
            sender,
            ExecutionEvent::Report(ExecutionReport::Facts(Box::new(batch))),
        )?;
    }
    send(
        sender,
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(Box::new(report), fills)),
    )
}

fn send(sender: &EventSender<ExecutionEvent>, event: ExecutionEvent) -> anyhow::Result<()> {
    sender
        .send(event)
        .map_err(|_| anyhow::anyhow!("execution receiver closed"))
}

#[cfg(test)]
pub(crate) mod tests {
    use nautilus_model::instruments::{FuturesContract, OptionContract};
    use serde_json::json;

    use super::*;

    #[rstest::rstest]
    fn derivative_archives_check_every_terminal_order_and_cached_contract() {
        use nautilus_model::types::Price;

        use crate::{
            execution_client::{TBankReconciliationConfig, TBankSandboxDerivativeRecoveryConfig},
            order_journal::OrderJournal,
            orders::BrokerOrderObservation,
            provider::TBankInstrumentUniverse,
        };

        let mut future = crate::provider::tests::listing();
        future.as_object_mut().unwrap().remove("shareType");
        future["classCode"] = json!("SPBFUT");
        future["basicAssetSize"] = json!({"units":"1"});
        future["basicAsset"] = json!("SBER");
        future["assetType"] = json!("TYPE_SECURITY");
        future["buyAvailableFlag"] = json!(true);
        future["lot"] = json!(1);
        future["expirationDate"] = json!("1970-01-01T00:00:00.000000020Z");
        future["firstTradeDate"] = json!("1970-01-01T00:00:00.000000001Z");
        future["lastTradeDate"] = json!("1970-01-01T00:00:00.000000015Z");
        let mut option = future.clone();
        future["futuresType"] = json!("DELIVERY_TYPE_PHYSICAL_DELIVERY");
        future["minPriceIncrementAmount"] = json!({"nano":10_000_000});
        option["classCode"] = json!("SPBOPT");
        option["uid"] = json!("other");
        option["positionUid"] = json!("other-position");
        option["ticker"] = json!("OPT");
        option["paymentType"] = json!("OPTION_PAYMENT_TYPE_PREMIUM");
        option["settlementType"] = json!("OPTION_EXECUTION_TYPE_CASH_SETTLEMENT");
        option["settlementCurrency"] = json!("rub");
        option["direction"] = json!("OPTION_DIRECTION_PUT");
        option["style"] = json!("OPTION_STYLE_EUROPEAN");
        option["strikePrice"] = json!({"units":"270","currency":"rub"});
        let rows = [
            (InstrumentFamily::Future, future),
            (InstrumentFamily::Option, option),
        ];
        let provider = TBankInstrumentUniverse::from_listings(&rows, 5.into()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archive.jsonl");
        let account = TBankReconciliationConfig {
            broker_account: "account".into(),
            token: "fixture".into(),
            journal_path: path.clone(),
            timeout_secs: 1,
            max_operation_pages: 1,
            instruments: vec![],
        };
        let sources = rows
            .each_ref()
            .map(|(_, row)| serde_json::to_vec(row).unwrap());
        let archives = sources
            .each_ref()
            .map(|bytes| (&provider, bytes.as_slice()));
        let config = TBankSandboxDerivativeRecoveryConfig::from_archives(account, &archives, 100)
            .unwrap()
            .0;
        let scope = ClassScope::configured(&config.reconciliation, &config.terms, 100).unwrap();
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        crate::recovery::tests::retain_cash_baseline(&mut journal);
        let mut cache = Cache::default();
        for (index, item) in scope.instruments().iter().enumerate() {
            assert!(scope.retained_definitions(&cache).is_err());
            assert!(!item.api_trade_available && !item.buy_available && !item.sell_available);
            let margin = (index == 0).then_some(Decimal::new(1, 1));
            let native = live_instruments::definition(item, &scope.book, margin)
                .unwrap()
                .instrument;
            cache.add_instrument(native).unwrap();
            let id = item.manifest.mapping.instrument;
            let terms = scope.book.resolve(id, 11.into(), 11.into()).unwrap();
            let live = item
                .manifest
                .verify_reference(item.source.clone(), &scope.book, 10.into())
                .unwrap();
            let request = UUID4::new();
            let uid = item.manifest.mapping.uid.as_str();
            let order = PreparedOrder::prepare(
                "account",
                request,
                ClientOrderId::from(uid),
                &live,
                terms,
                OrderSide::Buy,
                OrderInstruction::LimitIoc,
                Decimal::ONE,
                Some(Decimal::from(11)),
                11.into(),
                5,
            )
            .unwrap();
            let state = BrokerOrderObservation::decode(&order, json!({
                "orderId":uid,"orderRequestId":request.to_string(),"instrumentUid":uid,
                "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL","lotsRequested":"1",
                "lotsExecuted":"1","direction":"ORDER_DIRECTION_BUY","orderType":"ORDER_TYPE_LIMIT",
                "executedCommission":{"currency":"rub","units":"0"}
            }),12.into()).unwrap();
            journal.admit_submit(order).unwrap();
            assert!(scope.check_retained_derivative(&journal).is_err());
            journal
                .observe_with_ioc_total(state, Some(10_000_000_000))
                .unwrap();
        }
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        scope.check_retained_derivative(&journal).unwrap();
        let mut definitions = scope.retained_definitions(&cache).unwrap();
        assert_eq!(definitions.len(), 2);
        let InstrumentAny::OptionContract(option) = &mut definitions[1] else {
            panic!("expected option");
        };
        option.strike_price = Price::from("271");
        cache.add_instrument(definitions.pop().unwrap()).unwrap();
        assert!(scope.retained_definitions(&cache).is_err());
        let mut missing = scope.clone();
        missing.listings = Arc::default();
        assert!(missing.check_retained_derivative(&journal).is_err());
        let mut changed = scope;
        Arc::make_mut(&mut changed.listings)[1].terms_id = "foreign".into();
        assert!(changed.check_retained_derivative(&journal).is_err());
    }

    #[rstest::rstest]
    fn command_refresh_preserves_bond_quote_age_and_identity() {
        let (mut verified, _) = crate::orders::tests::bond_fixture();
        let stale = verified.clone();
        let reference = RwLock::new(stale.clone());
        verified.observed_at = 21.into();
        verified.source["instrument"]["aciValue"]["nano"] = json!(1);
        retain_bond_reference(&reference, &verified).unwrap();
        assert!(retain_bond_reference(&reference, &stale).is_err());
        let mut conflicting = stale;
        conflicting.observed_at = verified.observed_at;
        assert!(retain_bond_reference(&reference, &conflicting).is_err());
        retain_bond_reference(&reference, &verified).unwrap();
        let mut other = verified.clone();
        other.manifest.mapping.uid = "other".into();
        assert!(retain_bond_reference(&reference, &other).is_err());
        let retained = reference.read().unwrap();
        assert_eq!(retained.observed_at, verified.observed_at);
        assert_eq!(
            retained.bond_accrued().unwrap(),
            Decimal::new(2_000_000_001, 9)
        );
    }

    fn check_replacement_group(
        verified: &VerifiedInstrument,
        terms: &DatedTerms,
        revised: &PreparedOrder,
        partial: bool,
    ) {
        use nautilus_model::{financial::ExactMoney, types::Money};

        use crate::{
            order_journal::OrderJournal,
            orders::{BrokerFillStage, BrokerOrderObservation, BrokerOrderStatus},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("group.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        crate::recovery::tests::retain_cash_baseline(&mut journal);
        let target = UUID4::new();
        let peer = UUID4::new();

        for (request, id) in [
            (target, revised.client_order_id()),
            (peer, ClientOrderId::from("peer")),
        ] {
            let lots = if request == peer && partial { 2 } else { 1 };
            let order = PreparedOrder::prepare(
                "account",
                request,
                id,
                verified,
                terms,
                revised.side(),
                OrderInstruction::LimitDay,
                Decimal::from(revised.native_units(lots).unwrap()),
                revised.native_price(),
                11.into(),
                5,
            )
            .unwrap();
            journal.admit_submit(order).unwrap();
            journal
                .observe(BrokerOrderObservation {
                    request_id: request,
                    venue_order_id: format!("venue-{id}"),
                    status: BrokerOrderStatus::New,
                    lots_requested: lots,
                    lots_executed: 0,
                    actual_commission: None,
                    stages: vec![],
                    observed_at: 13.into(),
                    order_date: Some(12.into()),
                })
                .unwrap();
        }

        if partial {
            let mut observed = journal.latest(peer).unwrap().clone();
            observed.status = BrokerOrderStatus::Partial;
            observed.lots_executed = 1;
            observed.observed_at = 15.into();
            journal.observe(observed.clone()).unwrap();
            assert!(journal.verify_class_replacement(target, revised).is_err());
            assert!(
                journal
                    .admit_class_replace(target, revised.clone())
                    .is_err()
            );
            let price = revised.native_price().unwrap();
            let unit_price = match terms.money.quotation {
                QuoteConvention::CleanPercent { nominal, .. } => {
                    price * nominal / Decimal::from(100)
                }
                QuoteConvention::CurrencyPerQuoteNominal { quote_nominal } => price / quote_nominal,
                QuoteConvention::CurrencyPerUnit => price,
                QuoteConvention::Points { tick_value } => {
                    price / terms.money.price_increment * tick_value
                }
            };
            observed.stages.push(BrokerFillStage {
                trade_id: "partial-peer".into(),
                lots: 1,
                price: ExactMoney {
                    currency: Currency::RUB(),
                    amount_nanos: (unit_price * Decimal::from(1_000_000_000))
                        .try_into()
                        .unwrap(),
                },
                execution_at: 14.into(),
            });
            observed.observed_at = 16.into();
            journal.observe(observed.clone()).unwrap();
            let mut changed = observed.clone();
            changed.lots_executed += 1;
            assert!(!crate::class_recovery::same_working_order(
                &observed, &changed
            ));
            assert!(journal.admit_replace(target, revised.clone()).is_err());
            let partial_revision = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("peer"),
                verified,
                terms,
                revised.side(),
                OrderInstruction::LimitDay,
                Decimal::from(revised.native_units(3).unwrap()),
                revised.native_price(),
                17.into(),
                10,
            )
            .unwrap();
            assert!(journal.admit_class_replace(peer, partial_revision).is_err());
        }
        let margin = (verified.manifest.family == InstrumentFamily::Future
            && revised.side() == OrderSide::Buy)
            .then_some(Decimal::from(150));
        let holdings = if partial { Decimal::ONE } else { Decimal::ZERO };
        let requirement = |order| class_cash_requirement(order, verified, terms, margin).unwrap();
        let proposed = requirement(revised);
        let other = requirement(journal.order(target).unwrap());
        let money = |v| Money::from_decimal_exact(v, Currency::RUB()).unwrap();
        let check_budget = |target, total, locked, working_surcharge| {
            let wallet = AccountBalance::new(money(total), money(locked), money(total - locked));
            verify_group_cash(
                &journal,
                target,
                revised,
                verified,
                terms,
                &ClassFunding {
                    delivery_scope: None,
                    max_short_lots: None,
                    balances: &[wallet],
                    holdings,
                    working_surcharge,
                    futures_surcharge: Decimal::ZERO,
                    margin_per_lot: margin,
                },
            )
        };
        let check = |target, total, locked| check_budget(target, total, locked, Decimal::ZERO);
        let total = proposed + other + margin.unwrap_or_default() * holdings;

        if matches!(
            verified.manifest.family,
            InstrumentFamily::Future | InstrumentFamily::Option
        ) {
            let remaining = working_derivatives(&journal, Some(target), revised, terms).unwrap();
            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0].0.request_id(), peer);
            assert_eq!(remaining[0].1, 1);
            assert_eq!(
                working_derivatives(&journal, None, revised, terms)
                    .unwrap()
                    .len(),
                2
            );
        }

        if verified.manifest.family == InstrumentFamily::Future && margin.is_none() {
            let extra = Decimal::new(1, 9);
            check_budget(Some(target), total + extra, Decimal::ZERO, extra).unwrap();
            assert!(check_budget(Some(target), total, Decimal::ZERO, extra).is_err());
            assert!(check_budget(Some(target), total + extra, extra, extra).is_err());
        }

        if margin.is_some() {
            let extra = Decimal::from(47);
            let block = total + extra - proposed;
            check_budget(Some(target), total + extra, block, extra).unwrap();
            let short = total + extra - Decimal::new(1, 9);
            assert!(check_budget(Some(target), short, short - proposed, extra).is_err());
        }
        check(Some(target), total, Decimal::ZERO).unwrap();

        if partial && margin.is_some() {
            assert!(check(Some(target), proposed + other, Decimal::ZERO).is_err());
        }
        assert!(check(Some(target), proposed, Decimal::ZERO).is_err());
        assert!(check(Some(target), total, proposed).is_err());
        assert!(check(None, total, Decimal::ZERO).is_err());
        check(None, total + other, Decimal::ZERO).unwrap();
        journal.verify_class_replacement(target, revised).unwrap();
        journal
            .admit_class_replace(target, revised.clone())
            .unwrap();
        drop(journal);

        let journal = OrderJournal::reopen(&path, "account").unwrap();
        assert_eq!(
            journal.unconfirmed_replacement(),
            Some(revised.request_id())
        );
        assert_eq!(
            journal.request_for_client(ClientOrderId::from("peer")),
            Some(peer)
        );
        assert_eq!(journal.pending().len(), 3);
        assert_eq!(
            journal.complete_execution_prefix(peer).unwrap().len(),
            usize::from(partial)
        );
    }

    #[rstest::rstest]
    #[case::future_buy(InstrumentFamily::Future, OrderSide::Buy, 30250)]
    #[case::future_close(InstrumentFamily::Future, OrderSide::Sell, 250)]
    #[case::option_buy(InstrumentFamily::Option, OrderSide::Buy, 20010)]
    #[case::option_close(InstrumentFamily::Option, OrderSide::Sell, 10)]
    fn derivative_limits_reserve_premium_or_margin_and_outstanding_fees(
        #[case] family: InstrumentFamily,
        #[case] side: OrderSide,
        #[case] expected_kopecks: i64,
    ) {
        let (mut verified, mut terms) = crate::orders::tests::bond_fixture();
        verified.manifest.family = family;
        terms.money.quotation = if family == InstrumentFamily::Future {
            QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            }
        } else {
            QuoteConvention::CurrencyPerUnit
        };
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("derivative"),
            &verified,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::from(2),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        let margin = (family == InstrumentFamily::Future && side == OrderSide::Buy)
            .then_some(Decimal::from(150));
        let required =
            |executed| remaining_cash_requirement(&order, &verified, &terms, executed, margin);
        let expected = Decimal::new(expected_kopecks, 2);
        assert_eq!(required(0).unwrap(), expected);
        assert_eq!(required(1).unwrap(), expected / Decimal::TWO);
        assert!(required(2).is_err());
        assert!(required(-1).is_err());

        if margin.is_some() {
            assert!(class_cash_requirement(&order, &verified, &terms, None).is_err());
            assert!(
                class_cash_requirement(&order, &verified, &terms, Some(Decimal::ZERO)).is_err()
            );
        }
        check_replacement_group(&verified, &terms, &order, false);
        check_replacement_group(&verified, &terms, &order, true);
    }

    #[rstest::rstest]
    #[case::currency(InstrumentFamily::Currency, 1000, 1)]
    #[case::scaled_currency(InstrumentFamily::Currency, 10000, 100)]
    #[case::metal(InstrumentFamily::Currency, 1, 1)]
    #[case::option(InstrumentFamily::Option, 1, 1)]
    fn pending_list_requires_cash_and_units_for_every_leg(
        #[case] family: InstrumentFamily,
        #[case] lot: u32,
        #[case] nominal: u32,
    ) {
        use nautilus_model::types::Money;

        use crate::order_journal::OrderJournal;

        let (mut verified, mut terms) = crate::orders::tests::fixture();
        verified.manifest.family = family;
        verified.manifest.mapping.lot_size = lot;
        terms.money.lot_size = Decimal::from(lot);
        terms.money.quotation = if family == InstrumentFamily::Currency {
            QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(nominal),
            }
        } else {
            QuoteConvention::CurrencyPerUnit
        };
        let dir = tempfile::tempdir().unwrap();
        let journal = OrderJournal::create(&dir.path().join("list.jsonl"), "account").unwrap();
        let units = Decimal::from(lot);

        for side in [OrderSide::Buy, OrderSide::Sell] {
            let make = |id: &str, price: i64| {
                PreparedOrder::prepare(
                    "account",
                    UUID4::new(),
                    ClientOrderId::from(id),
                    &verified,
                    &terms,
                    side,
                    OrderInstruction::LimitDay,
                    units,
                    Some(Decimal::from(price)),
                    11.into(),
                    5,
                )
                .unwrap()
            };
            let first = make("first", 100);
            let tail = [make("second", 101), make("third", 102)];
            let check = |cash, holdings| {
                let money = Money::from_decimal_exact(cash, Currency::RUB()).unwrap();
                let balances = [AccountBalance::new(
                    money,
                    Money::zero(Currency::RUB()),
                    money,
                )];
                verify_pending_cash(
                    &journal,
                    None,
                    &first,
                    &verified,
                    &terms,
                    &ClassFunding {
                        delivery_scope: None,
                        balances: &balances,
                        holdings,
                        max_short_lots: None,
                        working_surcharge: Decimal::ZERO,
                        futures_surcharge: Decimal::ZERO,
                        margin_per_lot: None,
                    },
                    &tail,
                )
            };
            let principal = Decimal::from(303) * units / Decimal::from(nominal);
            let fee = principal / Decimal::from(2000);
            let required = if side == OrderSide::Buy {
                principal + fee
            } else {
                fee
            };
            let held = units * Decimal::from(3);
            check(required, held).unwrap();
            assert!(check(required - Decimal::new(1, 9), held).is_err());

            if side == OrderSide::Sell {
                assert!(check(required, held - Decimal::ONE).is_err());
            }
        }
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, true)]
    #[case(InstrumentFamily::Future, false)]
    #[case(InstrumentFamily::Option, false)]
    fn sandbox_derivative_profile_checks_list_units_debit_and_free_balance(
        #[case] family: InstrumentFamily,
        #[case] short: bool,
    ) {
        use crate::production_risk::{CashPositionLimits, ProductionDerivativeRisk};
        let (mut verified, mut terms) = crate::orders::tests::bond_fixture();
        verified.manifest.family = family;
        verified.source["instrument"]["shortEnabledFlag"] = true.into();
        let future = family == InstrumentFamily::Future;
        terms.money.quotation = if future {
            QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            }
        } else {
            QuoteConvention::CurrencyPerUnit
        };
        let (mut profile, _, now) = crate::production_risk::tests::setup();
        let strategy = profile.strategy_id;
        let id = verified.manifest.mapping.instrument;
        profile.limits = HashMap::from([(
            id,
            CashPositionLimits {
                max_order_units: 1,
                max_position_units: 3,
            },
        )]);
        let make = |name| {
            let mut leg = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from(name),
                &verified,
                &terms,
                if short {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                },
                OrderInstruction::LimitDay,
                Decimal::ONE,
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap();
            leg.short_strategy = short.then_some(strategy);
            leg
        };
        let first = make("one");
        let tail = [make("two")];
        let held = if short { -Decimal::ONE } else { Decimal::ONE };
        let locked = if future {
            Decimal::from(150)
        } else {
            Decimal::ZERO
        };
        let debit = if future {
            Decimal::new(3025, 1)
        } else {
            Decimal::new(2001, 1)
        };
        let rub = |value| Money::from_decimal_exact(value, Currency::RUB()).unwrap();
        let free = debit + Decimal::TEN;
        let balances =
            [AccountBalance::new_checked(rub(free + locked), rub(locked), rub(free)).unwrap()];
        let dir = tempfile::tempdir().unwrap();
        let journal =
            crate::order_journal::OrderJournal::create(&dir.path().join("risk.journal"), "account")
                .unwrap();
        let funding = ClassFunding {
            delivery_scope: None,
            max_short_lots: short.then_some(3),
            balances: &balances,
            holdings: held,
            margin_per_lot: future.then_some(locked),
            futures_surcharge: Decimal::ZERO,
            working_surcharge: Decimal::ZERO,
        };
        let budget =
            verify_pending_cash(&journal, None, &first, &verified, &terms, &funding, &tail)
                .unwrap();
        assert_eq!(budget.debit, debit);
        assert_eq!(budget.remaining, Decimal::TEN);
        let mut risk = ProductionDerivativeRisk {
            profile,
            max_short_units: if short {
                HashMap::from([(id, 3)])
            } else {
                HashMap::new()
            },
            max_batch_debit_rub_nanos: crate::execution::money_nanos(rub(debit)).unwrap(),
            min_free_rub_nanos: 10_000_000_000,
        };
        risk.validate("account", strategy, std::slice::from_ref(&verified), now)
            .unwrap();
        let check =
            |risk: &ProductionDerivativeRisk| budget.check_profile(risk, &first, &tail, held);
        check(&risk).unwrap();
        risk.max_batch_debit_rub_nanos -= 1;
        assert!(check(&risk).is_err());
        risk.max_batch_debit_rub_nanos += 1;
        risk.min_free_rub_nanos += 1;
        assert!(check(&risk).is_err());
        risk.min_free_rub_nanos -= 1;
        if short {
            risk.max_short_units.insert(id, 2);
        } else {
            risk.profile.limits.get_mut(&id).unwrap().max_position_units = 2;
        }
        assert!(check(&risk).is_err());
    }

    #[rstest::rstest]
    fn short_futures_cap_cash_and_cover_include_the_entire_list() {
        use nautilus_model::{identifiers::StrategyId, types::Money};

        use crate::order_journal::OrderJournal;

        let (mut verified, mut terms) = crate::orders::tests::bond_fixture();
        verified.manifest.family = InstrumentFamily::Future;
        verified.source["instrument"]["shortEnabledFlag"] = true.into();
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::new(25, 2),
        };
        let strategy = StrategyId::from("SHORT-001");
        let prepare = |id: &str, side, price: i64| {
            let mut order = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from(id),
                &verified,
                &terms,
                side,
                OrderInstruction::LimitDay,
                Decimal::ONE,
                Some(Decimal::from(price)),
                11.into(),
                5,
            )
            .unwrap();
            order.short_strategy = Some(strategy);
            order.validate().unwrap();
            order
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("short.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let sell = prepare("sell", OrderSide::Sell, 100);
        let peer = prepare("peer", OrderSide::Sell, 100);
        let buy = prepare("buy", OrderSide::Buy, 100);
        let second = prepare("second", OrderSide::Buy, 100);
        let money = |v| Money::from_decimal_exact(v, Currency::RUB()).unwrap();
        let check = |order: &PreparedOrder, tail: &[PreparedOrder], held: i64, cap, free| {
            let locked = Decimal::from(held.abs() * 150);
            let balances = [AccountBalance::new(
                money(locked + free),
                money(locked),
                money(free),
            )];
            verify_pending_cash(
                &journal,
                None,
                order,
                &verified,
                &terms,
                &ClassFunding {
                    delivery_scope: None,
                    balances: &balances,
                    holdings: Decimal::from(held),
                    max_short_lots: cap,
                    working_surcharge: Decimal::ZERO,
                    futures_surcharge: Decimal::ZERO,
                    margin_per_lot: order.opens_short().then_some(Decimal::from(150)),
                },
                tail,
            )
        };
        let margin_and_fees = Decimal::new(3025, 1);
        let tail = std::slice::from_ref(&peer);
        check(&sell, tail, -1, Some(3), margin_and_fees).unwrap();
        assert!(check(&sell, tail, -1, Some(2), margin_and_fees).is_err());
        assert!(
            check(
                &sell,
                tail,
                -1,
                Some(3),
                margin_and_fees - Decimal::new(1, 9)
            )
            .is_err()
        );
        assert!(check(&sell, &[], 0, None, margin_and_fees).is_err());
        assert!(check(&sell, &[], 1, Some(3), margin_and_fees).is_err());
        assert!(check(&buy, tail, -2, Some(3), margin_and_fees).is_err());
        let covers = std::slice::from_ref(&second);
        let fees = Decimal::new(25, 1);
        check(&buy, covers, -2, None, fees).unwrap();
        assert!(check(&buy, covers, -1, Some(3), fees).is_err());
        assert!(check(&buy, covers, -2, Some(3), fees - Decimal::new(1, 9)).is_err());
        let extra = Decimal::new(1, 9);
        let cover_budget = |free: Decimal| {
            let locked = Decimal::from(300);
            let balances = [AccountBalance::new(
                money(locked + free),
                money(locked),
                money(free),
            )];
            verify_pending_cash(
                &journal,
                None,
                &buy,
                &verified,
                &terms,
                &ClassFunding {
                    delivery_scope: None,
                    balances: &balances,
                    holdings: -Decimal::TWO,
                    max_short_lots: None,
                    working_surcharge: Decimal::ZERO,
                    futures_surcharge: extra,
                    margin_per_lot: None,
                },
                covers,
            )
        };
        assert!(cover_budget(fees).is_err());
        cover_budget(fees + extra).unwrap();
        let mut replacement = prepare("sell", OrderSide::Sell, 101);
        replacement.validate_replacement(&sell).unwrap();
        replacement.short_strategy = None;
        assert!(replacement.validate_replacement(&sell).is_err());
        let request = sell.request_id();
        journal.admit_submit(sell.clone()).unwrap();
        drop(journal);
        let reopened = OrderJournal::reopen(&path, "account").unwrap();
        assert_eq!(reopened.order(request).unwrap(), &sell);
        let replacement = prepare("sell", OrderSide::Sell, 101);
        let balances = [AccountBalance::new(
            money(Decimal::from(450)),
            money(Decimal::from(150)),
            money(Decimal::from(300)),
        )];
        let replace = |cap| {
            verify_pending_cash(
                &reopened,
                Some(request),
                &replacement,
                &verified,
                &terms,
                &ClassFunding {
                    delivery_scope: None,
                    balances: &balances,
                    holdings: -Decimal::ONE,
                    max_short_lots: cap,
                    working_surcharge: Decimal::ZERO,
                    futures_surcharge: Decimal::ZERO,
                    margin_per_lot: Some(Decimal::from(150)),
                },
                &[],
            )
        };
        replace(Some(2)).unwrap();
        assert!(replace(Some(1)).is_err());
        assert!(replace(None).is_err());
    }

    #[rstest::rstest]
    #[case(OrderSide::Buy)]
    #[case(OrderSide::Sell)]
    fn futures_order_surcharge_covers_list_and_cannot_inflate_replacement_credit(
        #[case] side: OrderSide,
    ) {
        use nautilus_model::{identifiers::StrategyId, types::Money};

        use crate::order_journal::OrderJournal;

        let (mut verified, mut terms) = crate::orders::tests::bond_fixture();
        verified.manifest.family = InstrumentFamily::Future;
        verified.source["instrument"]["shortEnabledFlag"] = true.into();
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::new(25, 2),
        };
        let prepare = |id: &str| {
            let mut order = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from(id),
                &verified,
                &terms,
                side,
                OrderInstruction::LimitDay,
                Decimal::ONE,
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap();

            if side == OrderSide::Sell {
                order.short_strategy = Some(StrategyId::from("SHORT-001"));
            }
            order
        };
        let dir = tempfile::tempdir().unwrap();
        let mut journal =
            OrderJournal::create(&dir.path().join("margin.jsonl"), "account").unwrap();
        let head = prepare("first");
        let tail = [prepare("second")];
        let money = |v| Money::from_decimal_exact(v, Currency::RUB()).unwrap();
        let check = |journal: &OrderJournal,
                     replacing: Option<UUID4>,
                     free: Decimal,
                     pending: &[PreparedOrder]| {
            let locked = if replacing.is_some() {
                Decimal::from(300)
            } else {
                Decimal::ZERO
            };
            let balances = [AccountBalance::new(
                money(locked + free),
                money(locked),
                money(free),
            )];
            verify_pending_cash(
                journal,
                replacing,
                &head,
                &verified,
                &terms,
                &ClassFunding {
                    delivery_scope: None,
                    balances: &balances,
                    holdings: Decimal::ZERO,
                    max_short_lots: Some(2),
                    margin_per_lot: Some(Decimal::from(150)),
                    working_surcharge: Decimal::ZERO,
                    futures_surcharge: Decimal::from(100),
                },
                pending,
            )
        };
        let total = Decimal::new(4025, 1);
        let nano = Decimal::new(1, 9);
        check(&journal, None, total, &tail).unwrap();
        assert!(check(&journal, None, total - nano, &tail).is_err());
        let original = prepare("first");
        let target = original.request_id();
        journal.admit_submit(original).unwrap();
        let replacement = check(&journal, Some(target), Decimal::from(100), &[]).unwrap();
        assert_eq!(replacement.lots, 1);
        assert_eq!(replacement.debit, Decimal::new(25125, 2));
        assert_eq!(replacement.remaining, Decimal::ZERO);
        assert!(check(&journal, Some(target), Decimal::from(100) - nano, &[]).is_err());
    }

    #[rstest::rstest]
    fn futures_replacement_never_spends_collateral_for_held_contracts() {
        use nautilus_model::types::Money;

        use crate::order_journal::OrderJournal;

        let (mut verified, mut terms) = crate::orders::tests::bond_fixture();
        verified.manifest.family = InstrumentFamily::Future;
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::new(25, 2),
        };
        let prepare = |units: u32| {
            PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("future"),
                &verified,
                &terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::from(units),
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let mut journal =
            OrderJournal::create(&dir.path().join("future.jsonl"), "account").unwrap();
        let original = prepare(1);
        let target = original.request_id();
        journal.admit_submit(original).unwrap();
        let revised = prepare(2);
        let money = |v| Money::from_decimal_exact(v, Currency::RUB()).unwrap();
        let check = |holdings, free| {
            let locked = Decimal::from(300);
            let wallet = AccountBalance::new(money(locked + free), money(locked), money(free));
            verify_group_cash(
                &journal,
                Some(target),
                &revised,
                &verified,
                &terms,
                &ClassFunding {
                    delivery_scope: None,
                    max_short_lots: None,
                    balances: &[wallet],
                    holdings,
                    working_surcharge: Decimal::ZERO,
                    futures_surcharge: Decimal::ZERO,
                    margin_per_lot: Some(Decimal::from(150)),
                },
            )
        };
        // One existing contract, two working contracts and 2.50 RUB in fees.
        let free = Decimal::new(1525, 1);
        check(Decimal::ONE, free).unwrap();
        assert!(check(Decimal::ONE, free - Decimal::new(1, 9)).is_err());
        assert!(check(Decimal::new(5, 1), free).is_err());
        assert!(check(-Decimal::ONE, free).is_err());
        assert!(check(Decimal::ZERO, Decimal::from(100)).is_err());
    }

    #[rstest::rstest]
    #[case::buy(OrderSide::Buy)]
    #[case::sell(OrderSide::Sell)]
    fn delivery_replacement_respects_free_units_and_commission_budget(#[case] side: OrderSide) {
        use nautilus_model::types::Money;

        use crate::production_cash::{OrderFunding, ProductionOrderPreview};

        let (mut verified, mut terms) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Currency;
        verified.manifest.mapping.lot_size = 10_000;
        terms.money.lot_size = Decimal::from(10_000);
        terms.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
            quote_nominal: Decimal::from(100),
        };
        let prepare = |lots: i64| {
            PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("delivery"),
                &verified,
                &terms,
                side,
                OrderInstruction::LimitDay,
                Decimal::from(lots * 10_000),
                Some(Decimal::from(20)),
                11.into(),
                5,
            )
            .unwrap()
        };
        let original = prepare(2);
        let revised = prepare(3);
        let rub = |value| Money::from_decimal_exact(value, Currency::RUB()).unwrap();
        let budget = |extra| {
            let fee = Decimal::from(3) + extra;
            let principal = Decimal::from(6000);
            let preview = ProductionOrderPreview {
                funding: OrderFunding::OwnFunds,
                lots: 3,
                max_lots: 3,
                principal: rub(principal),
                accrued_interest: None,
                commission: rub(fee),
                estimated_cash_movement: rub(if side == OrderSide::Buy {
                    principal + fee
                } else {
                    principal - fee
                }),
            };
            verify_delivery_budget(&revised, &verified, &terms, &preview)
        };
        budget(Decimal::ZERO).unwrap();
        assert!(budget(Decimal::new(1, 9)).is_err());

        let limits = |free: i64| {
            json!({"currency":"rub","sellLimits":{"sellMaxLots":free.to_string()},
            "sellMarginLimits":{"sellMaxLots":"100"}})
        };
        let capacity =
            |free| crate::risk::delivery_sale_capacity(&revised, &original, limits(free));
        let wallet = |locked, free| {
            let money = |v: i64| {
                Money::from_decimal_exact(Decimal::from(v), Currency::from("KZT")).unwrap()
            };
            AccountBalance::new(money(locked + free), money(locked), money(free))
        };

        if side == OrderSide::Sell {
            assert_eq!(capacity(1).unwrap(), 3);
            assert!(capacity(0).is_err());
            assert!(capacity(i64::MAX).is_err());
            assert!(replacement_delivery_units(&original, &wallet(19_999, 20_000)).is_err());
            // A sibling reserves 10,000 more units. Only this target's 20,000
            // units can be added back to the free balance.
            assert_eq!(
                replacement_delivery_units(&original, &wallet(30_000, 10_000)).unwrap(),
                Decimal::from(30_000)
            );
            assert_eq!(
                replacement_delivery_units(&original, &wallet(30_000, 0)).unwrap(),
                Decimal::from(20_000)
            );
        } else {
            assert!(capacity(1).is_err());
            assert_eq!(
                replacement_delivery_units(&original, &wallet(0, 10_000)).unwrap(),
                Decimal::from(10_000)
            );
        }
    }

    #[rstest::rstest]
    #[case::yuan("CNY", 1, 1000, 12)]
    #[case::gold("XAU", 1, 1, 12000)]
    #[case::non_unit_nominal("CNY", 100, 1000, 1200)]
    fn deliverable_modification_checks_both_wallets(
        #[case] code: &str,
        #[case] nominal: i64,
        #[case] lot: u32,
        #[case] price: i64,
    ) {
        use nautilus_model::types::Money;
        let (mut verified, mut terms) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Currency;
        verified.manifest.mapping.lot_size = lot;
        verified.source = json!({"instrument":{"nominal":{"currency":code,"units":nominal.to_string(),"nano":0}}});
        terms.money.lot_size = Decimal::from(lot);
        terms.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
            quote_nominal: Decimal::from(nominal),
        };
        let asset = Currency::from(code);
        let balance = |currency, total: u32, locked: u32| {
            let money = |v| Money::from_decimal_exact(Decimal::from(v), currency).unwrap();
            AccountBalance::new(money(total), money(locked), money(total - locked))
        };

        for side in [OrderSide::Buy, OrderSide::Sell] {
            let order = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("delivery"),
                &verified,
                &terms,
                side,
                OrderInstruction::LimitDay,
                Decimal::from(lot * 2),
                Some(Decimal::from(price)),
                11.into(),
                5,
            )
            .unwrap();
            check_replacement_group(&verified, &terms, &order, false);
            check_replacement_group(&verified, &terms, &order, true);
            let check = |cash, locked, qty, reserved, units| {
                verify_deliverable_replacement(
                    &order,
                    &verified,
                    &terms,
                    asset,
                    &[
                        balance(Currency::RUB(), cash, locked),
                        balance(asset, qty, reserved),
                    ],
                    Decimal::from(units),
                )
            };
            // Two lots cost RUB 24,000 with a RUB 12 commission ceiling.
            if side == OrderSide::Buy {
                check(24012, 12000, 0, 0, 0).unwrap();
                assert!(check(24011, 12000, 0, 0, 0).is_err());
            } else {
                check(12, 0, 2 * lot, lot, 2 * lot).unwrap();
                assert!(check(11, 0, 2 * lot, lot, 2 * lot).is_err());
                assert!(check(12, 0, lot, lot, lot).is_err());
                assert!(check(12, 0, lot, lot, 2 * lot).is_err());
            }
            let mut other = verified.clone();
            other.source["instrument"]["nominal"]["units"] = json!("2");
            assert!(
                verify_deliverable_replacement(
                    &order,
                    &other,
                    &terms,
                    asset,
                    &[
                        balance(Currency::RUB(), 25000, 0),
                        balance(asset, 2 * lot, 0)
                    ],
                    Decimal::from(2 * lot),
                )
                .is_err()
            );
        }
    }

    #[rstest::rstest]
    fn bond_modification_reuses_only_verified_cash_and_checks_title_and_accrual() {
        use nautilus_model::types::Money;

        use crate::orders::tests::bond_fixture;

        let (verified, terms) = bond_fixture();
        let qty = Decimal::from(2);
        let price = Decimal::from(100);
        let wallet = |total, locked| {
            let rub =
                |units| Money::from_decimal_exact(Decimal::from(units), Currency::RUB()).unwrap();
            AccountBalance::new(rub(total), rub(locked), rub(total - locked))
        };

        for side in [OrderSide::Buy, OrderSide::Sell] {
            let revised = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("bond"),
                &verified,
                &terms,
                side,
                OrderInstruction::LimitDay,
                qty,
                Some(price),
                11.into(),
                5,
            )
            .unwrap();
            check_replacement_group(&verified, &terms, &revised, false);
            check_replacement_group(&verified, &terms, &revised, true);
            let admitted = bond_economics(&verified, &terms, side, qty, price).unwrap();
            let check = |reference: &VerifiedInstrument, balance, units| {
                verify_bond_replacement(&revised, reference, &terms, &admitted, &[balance], units)
            };
            check(&verified, wallet(2006, 1000), qty).unwrap();
            let mut changed = verified.clone();
            changed.source["instrument"]["aciValue"]["nano"] = json!(1);
            assert!(check(&changed, wallet(5000, 0), qty).is_err());

            if side == OrderSide::Buy {
                // Clean 2000, accrued 4, commission 1.002.
                assert!(check(&verified, wallet(2005, 1000), qty).is_err());
                check(&verified, wallet(2006, 1000), Decimal::ZERO).unwrap();
            } else {
                assert!(check(&verified, wallet(2006, 0), Decimal::ONE).is_err());
                assert!(check(&verified, wallet(2006, 2005), qty).is_err());
            }
        }
    }

    #[rstest::rstest]
    fn class_list_shares_the_command_permit_only_with_cancellations() {
        let commands = Arc::default();
        let cancellations = ClassCancellations::default();
        let active = Arc::new(reserve_command(&commands).unwrap());
        cancellations.share_list(&active);
        let id = ClientOrderId::from("first");
        let cancel = cancellations.reserve(&commands, [id].into_iter()).unwrap();
        assert!(Arc::ptr_eq(&active, &cancel));
        assert!(reserve_command(&commands).is_err());
        assert!(cancellations.reserve(&commands, [id].into_iter()).is_err());
        drop(active);
        assert!(reserve_command(&commands).is_err());
        drop(cancel);
        let single = reserve_command(&commands).unwrap();
        assert!(cancellations.reserve(&commands, [id].into_iter()).is_err());
        drop(single);
        assert!(cancellations.reserve(&commands, [id].into_iter()).is_ok());
    }

    #[rstest::rstest]
    fn class_cancel_all_holds_one_permit_for_distinct_targets() {
        let commands = Arc::default();
        let cancellations = ClassCancellations::default();
        let a = ClientOrderId::from("first");
        let b = ClientOrderId::from("second");
        let first = cancellations.reserve(&commands, [a].into_iter()).unwrap();
        assert!(
            cancellations
                .reserve(&commands, [b, a].into_iter())
                .is_err()
        );
        let second = cancellations.reserve(&commands, [b].into_iter()).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        drop(first);
        assert!(reserve_command(&commands).is_err());
        assert!(cancellations.reserve(&commands, [a].into_iter()).is_err());
        drop(second);
        let submit = reserve_command(&commands).unwrap();
        assert!(cancellations.reserve(&commands, [b].into_iter()).is_err());
        drop(submit);
        assert!(cancellations.reserve(&commands, [a, b].into_iter()).is_ok());
    }

    #[rstest::rstest]
    fn distinct_class_orders_get_independent_status_probes() {
        let queries = ClassQueries::default();
        let a = ClientOrderId::from("first");
        let b = ClientOrderId::from("second");
        let first = queries.reserve(ClassQuery(a, None)).unwrap().unwrap();
        let second = queries.reserve(ClassQuery(b, None)).unwrap().unwrap();
        assert!(queries.reserve(ClassQuery(a, None)).unwrap().is_none());
        assert!(queries.reserve(ClassQuery(b, None)).unwrap().is_none());
        drop(first);
        assert!(queries.reserve(ClassQuery(a, None)).unwrap().is_some());
        assert!(queries.reserve(ClassQuery(b, None)).unwrap().is_none());
        drop(second);
        assert!(queries.reserve(ClassQuery(b, None)).unwrap().is_some());
    }

    #[rstest::rstest]
    fn only_identical_probes_share_a_pending_class_read() {
        let slot = RefCell::default();
        let id = ClientOrderId::from("first");
        let probe = || ClassQuery(id, None).reserve(&slot);
        let pending = probe().unwrap().unwrap();
        assert!(probe().unwrap().is_none());
        assert!(
            ClassQuery(id, Some(VenueOrderId::from("venue")))
                .reserve(&slot)
                .is_err()
        );
        assert!(
            ClassQuery(ClientOrderId::from("other"), None)
                .reserve(&slot)
                .is_err()
        );
        drop(pending);
        assert!(probe().unwrap().is_some());
    }

    #[rstest::rstest]
    #[case("cny")]
    #[case("xau")]
    fn covered_delivery_sale_keeps_its_native_order_flags(#[case] asset: &str) {
        use nautilus_common::cache::netting_position_id;
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            identifiers::{StrategyId, TradeId},
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Price, Quantity},
        };

        let (mut verified, mut terms) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Currency;
        verified.source = json!({"instrument":{"nominal":{"currency":asset,"units":"1"}}});
        terms.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
            quote_nominal: Decimal::ONE,
        };
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let instrument = live_instruments::definition(&verified, &book, None)
            .unwrap()
            .instrument;
        let id = terms.instrument;
        let client = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let mut cache = Cache::default();
        cache.add_instrument(instrument.clone()).unwrap();
        cache.add_client_account(client, account);
        let make = |name: &str, side, qty: u64| {
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(id)
                .client_order_id(ClientOrderId::from(name))
                .side(side)
                .quantity(Quantity::from(qty))
                .price(Price::from("100.00"))
                .time_in_force(TimeInForce::Day)
                .build()
        };
        let mut entry = make("entry", OrderSide::Buy, 20);
        let strategy = entry.strategy_id();
        let target = netting_position_id(id, strategy);
        let sale = make("exit", OrderSide::Sell, 10);
        let command = |order: &OrderAny| {
            SubmitOrder::new(
                order.trader_id(),
                Some(client),
                strategy,
                id,
                order.client_order_id(),
                order.init_event().clone(),
                None,
                Some(target),
                None,
                UUID4::new(),
                11.into(),
                None,
                None,
            )
        };
        cache
            .add_order(sale.clone(), Some(target), Some(client), false)
            .unwrap();
        assert!(
            resolve_class_target(&mut command(&sale), &sale, &cache, client, account, &[]).is_err()
        );
        assert!(delivery_sale_entry(&cache, client, account, &sale, Decimal::ZERO).is_err());
        cache
            .add_order(entry.clone(), Some(target), Some(client), false)
            .unwrap();
        let submitted = TestOrderEventStubs::submitted(&entry, account);
        cache.update_order(&submitted).unwrap();
        entry.apply(submitted).unwrap();
        let accepted = TestOrderEventStubs::accepted(&entry, account, VenueOrderId::from("V1"));
        cache.update_order(&accepted).unwrap();
        entry.apply(accepted).unwrap();
        let fill = TestOrderEventStubs::filled(
            &entry,
            &instrument,
            Some(TradeId::from("T1")),
            Some(target),
            Some(Price::from("100.00")),
            Some(Quantity::from(20)),
            None,
            Some("0.01 RUB".parse().unwrap()),
            Some(14.into()),
            Some(account),
        );
        cache.update_order(&fill).unwrap();
        let position = Position::new(&instrument, fill.into());
        cache.add_position(&position, OmsType::Netting).unwrap();
        let units = Decimal::from(20);
        let opening = delivery_sale_entry(&cache, client, account, &sale, units)
            .unwrap()
            .unwrap();
        assert_eq!(opening.client_order_id(), entry.client_order_id());
        assert!(delivery_sale_entry(&cache, client, account, &sale, units + Decimal::ONE).is_err());
        assert!(
            delivery_sale_entry(&cache, ClientId::from("OTHER"), account, &sale, units).is_err()
        );
        let oversized = make("oversized", OrderSide::Sell, 30);
        assert!(delivery_sale_entry(&cache, client, account, &oversized, units).is_err());
        let mut external_fill = position.events[0].clone();
        external_fill.position_id = Some(nautilus_common::cache::external_netting_position_id(
            id, account,
        ));
        external_fill.strategy_id = StrategyId::from("EXTERNAL");
        external_fill.trade_id = TradeId::from("external-trade");
        external_fill.client_order_id = ClientOrderId::from("external-order");
        external_fill.reconciliation = true;
        let external = Position::new(&instrument, external_fill);
        cache
            .add_position_without_order(&external, OmsType::Netting)
            .unwrap();
        let combined = Decimal::from(40);
        assert!(delivery_sale_entry(&cache, client, account, &sale, combined).is_ok());
        assert!(delivery_sale_entry(&cache, client, account, &oversized, combined).is_err());
        assert!(delivery_sale_entry(&cache, client, account, &sale, units).is_err());

        let mut cmd = command(&sale);
        assert!(
            resolve_class_target(&mut cmd, &sale, &cache, client, account, &[])
                .unwrap()
                .is_none()
        );
        assert!(!cmd.order_init.reduce_only && cmd.position_id.is_none());
        let prepared =
            PreparedOrder::from_command("account", &cmd, &verified, &terms, 12.into(), 10).unwrap();
        assert!(prepared.reduction.is_none() && !prepared.opens_short());
    }

    #[rstest::rstest]
    fn class_reduction_requires_an_owned_net_position_and_matching_broker_entry() {
        use nautilus_common::cache::netting_position_id;
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            identifiers::TradeId,
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            position::Position,
            types::{Price, Quantity},
        };

        use crate::{
            order_journal::OrderJournal,
            orders::{BrokerOrderObservation, BrokerOrderStatus, tests::fixture},
        };

        let (verified, terms) = fixture();
        let instrument =
            live_instruments::spot_instrument(&verified, Currency::RUB(), None).unwrap();
        let id = terms.instrument;
        let client = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let mut cache = Cache::default();
        cache.add_instrument(instrument.clone()).unwrap();
        cache.add_client_account(client, account);
        let make = |name: &str, side, qty: u64| {
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(id)
                .client_order_id(ClientOrderId::from(name))
                .side(side)
                .quantity(Quantity::from(qty))
                .price(Price::from("100.00"))
                .time_in_force(TimeInForce::Day)
                .reduce_only(side == OrderSide::Sell)
                .build()
        };
        let mut entry = make("entry", OrderSide::Buy, 20);
        let strategy = entry.strategy_id();
        let trader = entry.trader_id();
        let target = netting_position_id(id, strategy);
        let command = |order: &OrderAny| {
            SubmitOrder::new(
                trader,
                Some(client),
                strategy,
                id,
                order.client_order_id(),
                order.init_event().clone(),
                None,
                Some(target),
                None,
                UUID4::new(),
                11.into(),
                None,
                None,
            )
        };
        cache
            .add_order(entry.clone(), Some(target), Some(client), false)
            .unwrap();
        let mut buy = command(&entry);
        assert!(
            resolve_class_target(&mut buy, &entry, &cache, client, account, &[])
                .unwrap()
                .is_none()
        );
        assert!(buy.position_id.is_none());
        let intent =
            PreparedOrder::from_command("account", &buy, &verified, &terms, 12.into(), 10).unwrap();
        let submitted = TestOrderEventStubs::submitted(&entry, account);
        cache.update_order(&submitted).unwrap();
        entry.apply(submitted).unwrap();
        let accepted = TestOrderEventStubs::accepted(&entry, account, VenueOrderId::from("V1"));
        cache.update_order(&accepted).unwrap();
        entry.apply(accepted).unwrap();
        let mut group = Cache::default();
        group.add_instrument(instrument.clone()).unwrap();
        group.add_client_account(client, account);
        let next = make("peer", OrderSide::Buy, 10);

        for item in [&entry, &next] {
            group
                .add_order(item.clone(), Some(target), Some(client), false)
                .unwrap();
        }
        let mut next_cmd = command(&next);
        assert!(resolve_class_target(&mut next_cmd, &next, &group, client, account, &[]).is_err());
        assert!(
            resolve_class_target(
                &mut next_cmd,
                &next,
                &group,
                client,
                account,
                std::slice::from_ref(&entry)
            )
            .unwrap()
            .is_none()
        );
        assert!(next_cmd.position_id.is_none());
        let fill = TestOrderEventStubs::filled(
            &entry,
            &instrument,
            Some(TradeId::from("T1")),
            Some(target),
            Some(Price::from("100.00")),
            Some(Quantity::from(20)),
            None,
            Some("0.01 RUB".parse().unwrap()),
            Some(14.into()),
            Some(account),
        );
        cache.update_order(&fill).unwrap();
        let position = Position::new(&instrument, fill.into());
        cache.add_position(&position, OmsType::Netting).unwrap();
        let sale = make("exit", OrderSide::Sell, 10);
        cache
            .add_order(sale.clone(), Some(target), Some(client), false)
            .unwrap();
        let resolve =
            |cmd: &mut SubmitOrder| resolve_class_target(cmd, &sale, &cache, client, account, &[]);
        let mut missing = command(&sale);
        missing.position_id = None;
        assert!(resolve(&mut missing).is_err());
        missing.position_id = Some(PositionId::from("FOREIGN"));
        assert!(resolve(&mut missing).is_err());
        let mut oversized = command(&sale);
        oversized.order_init.quantity = Quantity::from(30);
        assert!(resolve(&mut oversized).is_err());
        assert!(class_reduction_entry(&sale, &cache, client, account, target).is_ok());
        assert!(
            class_reduction_entry(&sale, &cache, ClientId::from("OTHER"), account, target).is_err()
        );
        assert!(
            class_reduction_entry(&sale, &cache, client, account, PositionId::from("FOREIGN"))
                .is_err()
        );
        let mut sell = command(&sale);
        let opening = resolve(&mut sell).unwrap().unwrap();
        assert!(sell.position_id.is_none() && !sell.order_init.reduce_only);
        assert!(
            cache
                .try_order_owned(&sale.client_order_id())
                .unwrap()
                .is_reduce_only()
        );
        let obs = BrokerOrderObservation {
            request_id: intent.request_id(),
            venue_order_id: "V1".into(),
            status: BrokerOrderStatus::Filled,
            lots_requested: 2,
            lots_executed: 2,
            actual_commission: None,
            stages: vec![],
            observed_at: 15.into(),
            order_date: Some(13.into()),
        };
        let mut report = reports::order_report(account, &intent, &obs).unwrap();
        verify_class_entry(&opening, std::slice::from_ref(&report)).unwrap();
        let mut conflicting = report.clone();
        conflicting.order_status = OrderStatus::Canceled;
        assert!(verify_class_entry(&opening, &[conflicting]).is_err());
        let mut alias = report.clone();
        alias.client_order_id = Some(ClientOrderId::from("other"));
        assert!(verify_class_entry(&opening, &[report.clone(), alias]).is_err());
        report.filled_qty = Quantity::from(10);
        assert!(verify_class_entry(&opening, &[report]).is_err());
        assert!(verify_class_entry(&opening, &[]).is_err());
        let mut exit =
            PreparedOrder::from_command("account", &sell, &verified, &terms, 16.into(), 10)
                .unwrap();
        exit.reduction = Some((strategy, target));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("class.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(exit).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        verify_class_reductions(&cache, &journal, trader, client, account).unwrap();
        assert!(
            verify_class_reductions(&cache, &journal, trader, ClientId::from("OTHER"), account)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case::sales(OrderSide::Sell)]
    #[case::purchases(OrderSide::Buy)]
    fn working_class_peers_require_matching_native_orders_and_free_title(#[case] side: OrderSide) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            events::OrderPendingUpdate,
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
        };

        use crate::{
            order_journal::OrderJournal,
            orders::{BrokerOrderObservation, BrokerOrderStatus, tests::bond_fixture},
        };

        let (verified, terms) = bond_fixture();
        let account = AccountId::from("TBANK_SANDBOX-account");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("group.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let prepare = |id: &str, side, instruction| {
            PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from(id),
                &verified,
                &terms,
                side,
                instruction,
                Decimal::from(2),
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap()
        };
        let mut peers = Vec::new();
        let mut reports = Vec::new();

        for id in ["first", "second"] {
            let order = prepare(id, side, OrderInstruction::LimitDay);
            let obs = BrokerOrderObservation {
                request_id: order.request_id(),
                venue_order_id: format!("venue-{id}"),
                status: BrokerOrderStatus::New,
                lots_requested: 2,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 13.into(),
                order_date: Some(12.into()),
            };
            let report = reports::order_report(account, &order, &obs).unwrap();
            let mut peer = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(order.instrument())
                .client_order_id(order.client_order_id())
                .side(side)
                .quantity(report.quantity)
                .price(report.price.unwrap())
                .time_in_force(TimeInForce::Day)
                .build();
            peer.apply(TestOrderEventStubs::submitted(&peer, account))
                .unwrap();
            peer.apply(TestOrderEventStubs::accepted(
                &peer,
                account,
                report.venue_order_id,
            ))
            .unwrap();
            peers.push(peer);
            reports.push(report);
            journal.admit_submit(order).unwrap();
            journal.observe(obs).unwrap();
        }
        drop(journal);

        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        let trader = peers[0].trader_id();
        let target = journal.pending()[0];
        let next = prepare("third", side, OrderInstruction::LimitDay);
        let opposite = if side == OrderSide::Sell {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        reports.reverse();
        let verify =
            |journal: &OrderJournal, order: &PreparedOrder, native: &[OrderAny], held: i32| {
                verify_class_peers(
                    journal,
                    trader,
                    order,
                    native,
                    &[],
                    (&reports, &[]),
                    Decimal::from(held),
                    None,
                )
            };
        let revised = prepare("first", side, OrderInstruction::LimitDay);
        assert!(verify(&journal, &revised, &peers, 6).is_err());
        let mut changing = peers.clone();
        let marker = OrderPendingUpdate::new(
            trader,
            peers[0].strategy_id(),
            revised.instrument(),
            revised.client_order_id(),
            Some(account),
            UUID4::new(),
            14.into(),
            14.into(),
            false,
            peers[0].venue_order_id(),
            None,
            Some(revised.request_id()),
        );
        changing[0]
            .apply(OrderEventAny::PendingUpdate(marker))
            .unwrap();
        verify(&journal, &revised, &changing, 4).unwrap();
        assert_eq!(
            verify(&journal, &revised, &changing, 3).is_ok(),
            side == OrderSide::Buy
        );
        assert!(
            verify(
                &journal,
                &prepare("first", side, OrderInstruction::LimitDay),
                &changing,
                6
            )
            .is_err()
        );
        verify(&journal, &next, &peers, 6).unwrap();
        assert_eq!(
            verify(&journal, &next, &peers, 5).is_ok(),
            side == OrderSide::Buy
        );
        assert!(verify(&journal, &next, &peers[..1], 6).is_err());
        assert!(
            verify(
                &journal,
                &prepare("third", opposite, OrderInstruction::LimitDay),
                &peers,
                6
            )
            .is_err()
        );
        assert!(
            verify(
                &journal,
                &prepare("third", side, OrderInstruction::LimitIoc),
                &peers,
                6
            )
            .is_err()
        );
        journal
            .admit_cancel(UUID4::new(), target, 15.into())
            .unwrap();
        assert!(verify(&journal, &next, &peers, 6).is_err());
    }

    #[rstest::rstest]
    fn only_the_current_submission_can_resume_class_admission() {
        let gate = ClassGate::default();
        let pending = ClassAdmission::Recovering(UUID4::new());
        let stale = ClassAdmission::Recovering(UUID4::new());
        assert!(gate.transition(ClassAdmission::Offline, ClassAdmission::Ready));
        assert!(gate.transition(ClassAdmission::Ready, pending));
        assert!(!gate.transition(ClassAdmission::Offline, ClassAdmission::Ready));
        assert!(!gate.transition(stale, ClassAdmission::Ready));
        assert_eq!(gate.state(), pending);
        gate.close();
        assert!(!gate.transition(pending, ClassAdmission::Ready));
        assert_eq!(gate.state(), ClassAdmission::Offline);
        assert!(gate.transition(ClassAdmission::Offline, ClassAdmission::Ready));
        assert!(gate.transition(ClassAdmission::Ready, stale));
        assert!(gate.transition(stale, ClassAdmission::Ready));
        assert!(gate.transition(ClassAdmission::Ready, ClassAdmission::Halted));
        assert!(!gate.transition(stale, ClassAdmission::Ready));
        assert_eq!(gate.state(), ClassAdmission::Halted);
    }

    #[rstest::rstest]
    fn class_readmission_requires_post_acceptance_balances_and_lifecycle_postings() {
        use nautilus_model::types::Money;

        use crate::lifecycle::ACCOUNT_EVIDENCE;

        let state = |ts: u64, lock: i32| {
            let rub = Currency::RUB();
            let money = |v: i32| Money::from_decimal_exact(Decimal::from(v), rub).unwrap();
            AccountState::new(
                AccountId::from("TBANK_SANDBOX-account"),
                AccountType::Cash,
                vec![AccountBalance::new(
                    money(1000),
                    money(lock),
                    money(1000 - lock),
                )],
                vec![],
                true,
                UUID4::new(),
                ts.into(),
                ts.into(),
                Some(rub),
            )
        };
        let expected = state(20, 500);
        let at = 12.into();
        assert!(submission_wallet_applied(&state(15, 500), &expected, at));
        assert!(!submission_wallet_applied(&state(11, 500), &expected, at));
        assert!(!submission_wallet_applied(&state(21, 500), &expected, at));
        assert!(!submission_wallet_applied(&state(15, 499), &expected, at));
        let changed = expected.with_info(Some(Params::new(
            [(ACCOUNT_EVIDENCE.to_owned(), json!({"operation":"new"}))]
                .into_iter()
                .collect(),
        )));
        assert!(!submission_wallet_applied(&state(15, 500), &changed, at));
    }

    fn verify_revision_publication(report: &OrderStatusReport, update: OrderUpdated) {
        use nautilus_model::types::Money;

        let rub = Currency::RUB();
        let money = |v: i32| Money::from_decimal_exact(Decimal::from(v), rub).unwrap();
        let balance = AccountBalance::new(money(3000), money(2000), money(1000));
        let at = update.ts_event.max(report.ts_accepted);
        let state = AccountState::new(
            report.account_id,
            AccountType::Cash,
            vec![balance],
            vec![],
            true,
            UUID4::new(),
            at,
            at,
            Some(rub),
        );
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        let mut stale = state.clone();
        stale.ts_event = 0.into();
        assert!(publish_resting_order(report, Some(update), stale, &sender).is_err());
        let mut other = state.clone();
        other.account_id = AccountId::from("TBANK_SANDBOX-other");
        assert!(publish_resting_order(report, Some(update), other, &sender).is_err());
        let mut wrong = update;
        wrong.venue_order_id = Some(VenueOrderId::from("previous"));
        assert!(publish_resting_order(report, Some(wrong), state.clone(), &sender).is_err());
        let mut partial = report.clone();
        partial.order_status = OrderStatus::PartiallyFilled;
        assert!(publish_resting_order(&partial, Some(update), state.clone(), &sender).is_err());
        assert!(rx.try_recv().is_err());

        publish_resting_order(report, None, state.clone(), &sender).unwrap();
        assert!(
            matches!(rx.try_recv().unwrap(), ExecutionEvent::Account(wallet)
            if wallet.balances == [balance])
        );
        assert!(
            matches!(rx.try_recv().unwrap(), ExecutionEvent::Report(ExecutionReport::Order(row))
            if row.client_order_id == report.client_order_id)
        );

        publish_resting_order(report, Some(update), state, &sender).unwrap();
        assert!(
            matches!(rx.try_recv().unwrap(), ExecutionEvent::Account(wallet)
            if wallet.balances == [balance])
        );
        assert!(
            matches!(rx.try_recv().unwrap(), ExecutionEvent::Order(OrderEventAny::Updated(event))
            if event.event_id == update.event_id)
        );
        assert!(rx.try_recv().is_err());
    }

    #[rstest::rstest]
    fn class_recovery_only_publishes_the_confirmed_pending_replacement_once(
        #[values(false, true)] grouped: bool,
        #[values(false, true)] retained: bool,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            events::OrderPendingUpdate,
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Price, Quantity},
        };

        use crate::{
            order_journal::OrderJournal,
            orders::{BrokerOrderObservation, BrokerOrderStatus, tests::bond_fixture},
        };
        let (verified, terms) = bond_fixture();
        let client = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let id = ClientOrderId::from("working");
        let target = UUID4::new();
        let revision = UUID4::new();
        let prepare = |request, id, price, at: u64| {
            PreparedOrder::prepare(
                "account",
                request,
                id,
                &verified,
                &terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::from(2),
                Some(Decimal::from(price)),
                at.into(),
                5,
            )
            .unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let mut journal =
            OrderJournal::create(&dir.path().join("replace.jsonl"), "account").unwrap();
        let mut original = prepare(target, id, 100_i32, 11);
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(original.instrument())
            .client_order_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(2))
            .price(Price::from("100.00"))
            .time_in_force(TimeInForce::Day)
            .build();
        let trader = order.trader_id();
        let submitted = if retained {
            let cmd =
                SubmitOrder::from_order(&order, trader, Some(client), None, target, 10.into());
            OrderEventAny::Submitted(original.initial_submission_event(
                &cmd,
                account,
                None,
                12.into(),
            ))
        } else {
            TestOrderEventStubs::submitted(&order, account)
        };
        order.apply(submitted).unwrap();
        order
            .apply(TestOrderEventStubs::accepted(
                &order,
                account,
                VenueOrderId::from("original"),
            ))
            .unwrap();
        let pending = |command| {
            let mut cached = order.clone();
            let marker = OrderPendingUpdate::new(
                trader,
                cached.strategy_id(),
                cached.instrument_id(),
                id,
                Some(account),
                UUID4::new(),
                14.into(),
                14.into(),
                false,
                cached.venue_order_id(),
                None,
                Some(command),
            );
            cached.apply(OrderEventAny::PendingUpdate(marker)).unwrap();
            cached
        };
        crate::recovery::tests::retain_cash_baseline(&mut journal);
        journal.admit_submit(original).unwrap();
        let working = BrokerOrderObservation {
            request_id: target,
            venue_order_id: "original".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 2,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 13.into(),
            order_date: Some(12.into()),
        };
        journal.observe(working.clone()).unwrap();
        let venue = order.venue_order_id().unwrap();
        assert!(journal.modify_undispatched(id, venue, revision));
        assert!(!journal.modify_undispatched(id, venue, target));
        assert!(!journal.modify_undispatched(ClientOrderId::from("unknown"), venue, revision));
        assert!(!journal.modify_undispatched(id, VenueOrderId::from("wrong"), revision));
        let peer = UUID4::new();
        let revised = prepare(revision, id, 99, 15);

        if grouped {
            journal
                .admit_submit(prepare(peer, ClientOrderId::from("other"), 98, 11))
                .unwrap();
            journal
                .observe(BrokerOrderObservation {
                    request_id: peer,
                    venue_order_id: "peer".into(),
                    ..working.clone()
                })
                .unwrap();
            journal.verify_class_replacement(target, &revised).unwrap();
            journal.admit_replace(target, revised).unwrap();
            drop(journal);
            journal = OrderJournal::reopen(&dir.path().join("replace.jsonl"), "account").unwrap();
        } else {
            journal.admit_replace(target, revised).unwrap();
        }
        assert!(!journal.modify_undispatched(id, venue, revision));
        assert!(!journal.modify_undispatched(id, venue, UUID4::new()));
        journal
            .observe(BrokerOrderObservation {
                request_id: revision,
                venue_order_id: "replacement".into(),
                observed_at: 17.into(),
                order_date: Some(16.into()),
                ..working.clone()
            })
            .unwrap();
        let report = reports::order_report(
            account,
            journal.order(revision).unwrap(),
            journal.latest(revision).unwrap(),
        )
        .unwrap();
        let recover = |journal: &OrderJournal, cached, source, row: &OrderStatusReport| {
            let mut cache = Cache::default();
            cache.add_order(cached, None, Some(source), false).unwrap();
            pending_replacement_update(journal, &cache, trader, client, row, revision)
        };
        let mut cached = pending(revision);
        assert!(recover(&journal, cached.clone(), client, &report).is_err());
        journal
            .observe(BrokerOrderObservation {
                status: BrokerOrderStatus::Cancelled,
                observed_at: 18.into(),
                ..working
            })
            .unwrap();
        journal.confirm_replace(revision).unwrap();

        if grouped {
            drop(journal);
            journal = OrderJournal::reopen(&dir.path().join("replace.jsonl"), "account").unwrap();
            assert_eq!(
                journal.pending().into_iter().collect::<HashSet<_>>(),
                HashSet::from([peer, revision])
            );
            assert_eq!(journal.latest(peer).unwrap().venue_order_id, "peer");
        }

        if retained {
            let mut events = cached.events_ref().to_vec();
            let OrderEventAny::Submitted(submission) = &mut events[1] else {
                panic!("expected original submission");
            };
            submission.event_id = UUID4::new();
            let conflicting = OrderAny::from_events(events).unwrap();
            assert!(recover(&journal, conflicting, client, &report).is_err());
        }
        assert!(recover(&journal, pending(UUID4::new()), client, &report).is_err());
        assert!(recover(&journal, cached.clone(), ClientId::from("OTHER"), &report).is_err());
        let mut conflict = report.clone();
        conflict.price = Some(Price::from("98.00"));
        assert!(recover(&journal, cached.clone(), client, &conflict).is_err());
        let update = recover(&journal, cached.clone(), client, &report)
            .unwrap()
            .unwrap();
        verify_revision_publication(&report, update);
        cached.apply(OrderEventAny::Updated(update)).unwrap();
        assert_eq!(cached.venue_order_id(), Some(report.venue_order_id));
        assert_eq!(cached.price(), report.price);
        assert!(
            recover(&journal, cached, client, &report)
                .unwrap()
                .is_none()
        );
    }

    #[rstest::rstest]
    fn class_restart_matches_submitted_and_accepted_orders_to_the_retained_request() {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Price, Quantity},
        };

        use crate::{
            order_journal::OrderJournal,
            orders::{BrokerOrderObservation, BrokerOrderStatus, tests::bond_fixture},
        };

        let (verified, terms) = bond_fixture();
        let client = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let request = UUID4::new();
        let id = ClientOrderId::from("working");
        let order = PreparedOrder::prepare(
            "account",
            request,
            id,
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(2),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("working.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order).unwrap();
        drop(journal);

        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        let active = std::collections::HashSet::from([request.to_string()]);
        assert_eq!(
            ClassScope::working_intent(&journal, &active)
                .unwrap()
                .request_id(),
            request
        );
        assert!(
            ClassScope::working_intent(
                &journal,
                &std::collections::HashSet::from([UUID4::new().to_string()])
            )
            .is_err()
        );
        let mut foreign = active.clone();
        foreign.insert(UUID4::new().to_string());
        assert!(ClassScope::working_intent(&journal, &foreign).is_err());
        journal
            .observe(BrokerOrderObservation {
                request_id: request,
                venue_order_id: "venue".into(),
                status: BrokerOrderStatus::New,
                lots_requested: 2,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 13.into(),
                order_date: Some(12.into()),
            })
            .unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        let intent = ClassScope::working_intent(&journal, &active).unwrap();
        let report =
            reports::order_report(account, intent, journal.latest(request).unwrap()).unwrap();
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(intent.instrument())
            .client_order_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(2))
            .price(Price::from("100.00"))
            .time_in_force(TimeInForce::Day)
            .build();
        order
            .apply(TestOrderEventStubs::submitted(&order, account))
            .unwrap();

        for accepted in [false, true] {
            if accepted {
                order
                    .apply(TestOrderEventStubs::accepted(
                        &order,
                        account,
                        report.venue_order_id,
                    ))
                    .unwrap();
            }
            let mut cache = Cache::default();
            cache
                .add_order(order.clone(), None, Some(client), false)
                .unwrap();
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
            let sender = EventSender::from(tx);
            let recover = |source, row| {
                recover_submission(
                    &cache,
                    order.trader_id(),
                    source,
                    account,
                    row,
                    vec![],
                    &sender,
                )
            };
            assert!(recover(ClientId::from("OTHER"), &report).is_err());
            assert!(rx.try_recv().is_err());
            assert_eq!(recover(client, &report).unwrap(), accepted);

            if !accepted {
                assert!(matches!(
                    rx.try_recv().unwrap(),
                    ExecutionEvent::Report(ExecutionReport::Order(_))
                ));
            }
            assert!(rx.try_recv().is_err());
            let mut cancelled = report.clone();
            cancelled.order_status = OrderStatus::Canceled;
            assert!(!recover(client, &cancelled).unwrap());
            assert!(
                matches!(rx.try_recv().unwrap(), ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, fills)) if fills.is_empty())
            );
            assert!(rx.try_recv().is_err());
            let verify = |client, report| {
                verify_class_working_orders(
                    &cache,
                    order.trader_id(),
                    client,
                    account,
                    &[report],
                    &[],
                    None,
                )
            };
            verify(client, report.clone()).unwrap();
            assert!(verify(ClientId::from("OTHER"), report.clone()).is_err());
            let mut changed = report.clone();
            changed.price = Some(Price::from("100.01"));
            assert!(verify(client, changed).is_err());
            let mut changed = report.clone();
            changed.quantity = Quantity::from(3);
            assert!(verify(client, changed).is_err());
            if accepted {
                let mut changed = report.clone();
                changed.venue_order_id = VenueOrderId::from("other");
                assert!(verify(client, changed).is_err());
            }
        }
        assert_eq!(journal.pending(), vec![request]);
        let mut journal = journal;
        let cancel = ClassPublication::Cancel(request);
        let mut canceled = report;
        canceled.order_status = OrderStatus::Canceled;
        assert!(!cancel.confirmed_empty_cancel(&journal, &canceled).unwrap());
        let mut observed = journal.latest(request).unwrap().clone();
        observed.status = BrokerOrderStatus::Cancelled;
        observed.observed_at = 18.into();
        journal.observe(observed).unwrap();
        assert!(cancel.confirmed_empty_cancel(&journal, &canceled).unwrap());
        assert!(
            !ClassPublication::Existing(request)
                .confirmed_empty_cancel(&journal, &canceled)
                .unwrap()
        );
        canceled.filled_qty = Quantity::from(1);
        assert!(!cancel.confirmed_empty_cancel(&journal, &canceled).unwrap());
        canceled.filled_qty = Quantity::from(0);
        canceled.venue_order_id = VenueOrderId::from("other");
        assert!(cancel.confirmed_empty_cancel(&journal, &canceled).is_err());
    }

    #[rstest::rstest]
    #[case::bond(InstrumentFamily::Bond, 1, 990_000_000_000, OrderSide::Buy, false)]
    #[case::future(InstrumentFamily::Future, 1, 9_900_000_000_000, OrderSide::Buy, false)]
    #[case::yuan(InstrumentFamily::Currency, 10, 990_000_000, OrderSide::Buy, false)]
    #[case::option(InstrumentFamily::Option, 1, 99_000_000_000, OrderSide::Buy, false)]
    #[case::short_future(InstrumentFamily::Future, 1, 9_900_000_000_000, OrderSide::Sell, false)]
    #[case::direct_bond(InstrumentFamily::Bond, 1, 990_000_000_000, OrderSide::Buy, true)]
    #[case::direct_option(InstrumentFamily::Option, 1, 99_000_000_000, OrderSide::Buy, true)]
    #[case::direct_short(InstrumentFamily::Future, 1, 9_900_000_000_000, OrderSide::Sell, true)]
    fn class_partial_stages_survive_restart_before_final_fee(
        #[case] family: InstrumentFamily,
        #[case] lot: u32,
        #[case] amount_nanos: i128,
        #[case] side: OrderSide,
        #[case] direct: bool,
    ) {
        use nautilus_model::{financial::ExactMoney, reports::FillCommission};

        use crate::{
            order_journal::OrderJournal,
            orders::{
                BrokerFillStage, BrokerOrderObservation, BrokerOrderStatus, tests::bond_fixture,
            },
        };

        let (mut verified, mut terms) = bond_fixture();
        verified.manifest.family = family;
        verified.manifest.mapping.lot_size = lot;
        terms.money.lot_size = Decimal::from(lot);
        terms.money.quotation = match family {
            InstrumentFamily::Currency => QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(100),
            },
            InstrumentFamily::Option => QuoteConvention::CurrencyPerUnit,
            InstrumentFamily::Future => QuoteConvention::Points {
                tick_value: Decimal::ONE,
            },
            InstrumentFamily::Bond => terms.money.quotation,
            _ => unreachable!(),
        };
        let lots = if side == OrderSide::Sell { 4 } else { 3 };
        let request = UUID4::new();
        let mut order = PreparedOrder::prepare(
            "account",
            request,
            ClientOrderId::from("partial"),
            &verified,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::from(lots * lot),
            Some(Decimal::from(if side == OrderSide::Buy { 100 } else { 99 })),
            11.into(),
            5,
        )
        .unwrap();
        let scope = ClassScope {
            listings: Arc::default(),
            max_short_lots: None,
            verified,
            book: Arc::new(TermsBook::new(vec![terms]).unwrap()),
            asset_wallet: None,
            max_age_ns: 100,
            max_pages: 1,
        };
        let stage = BrokerFillStage {
            trade_id: "one".into(),
            lots: 1,
            execution_at: 13.into(),
            price: ExactMoney {
                currency: Currency::RUB(),
                amount_nanos,
            },
        };
        let mut partial = BrokerOrderObservation {
            request_id: request,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: i64::from(lots),
            lots_executed: 1,
            actual_commission: None,
            stages: vec![stage.clone()],
            observed_at: 14.into(),
            order_date: Some(12.into()),
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("partial.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let initialized = direct.then(|| {
            use nautilus_model::{
                enums::{OrderType, TimeInForce},
                orders::OrderTestBuilder,
            };

            let account = AccountId::from("TBANK_SANDBOX-account");
            let report = reports::order_report(account, &order, &partial).unwrap();
            let build = || {
                OrderTestBuilder::new(OrderType::Limit)
                    .instrument_id(report.instrument_id)
                    .client_order_id(report.client_order_id.unwrap())
                    .side(side)
                    .quantity(report.quantity)
                    .price(report.price.unwrap())
                    .time_in_force(TimeInForce::Day)
                    .build()
            };
            let native = build();
            let cmd = SubmitOrder::new(
                native.trader_id(),
                Some(ClientId::from("TBANK")),
                native.strategy_id(),
                native.instrument_id(),
                native.client_order_id(),
                native.init_event().clone(),
                None,
                None,
                None,
                request,
                11.into(),
                None,
                None,
            );

            if side == OrderSide::Sell {
                order.short_strategy = Some(native.strategy_id());
            }
            let event = order.initial_submission_event(&cmd, account, None, 12.into());
            assert_eq!(event.causation_id, Some(native.init_id()));
            assert!(order.retained_event(&build()).is_err());
            (native, event)
        });
        journal.admit_submit(order.clone()).unwrap();
        if matches!(family, InstrumentFamily::Option | InstrumentFamily::Future) {
            let mut invalid = partial.clone();
            if side == OrderSide::Buy {
                invalid.stages[0].price.amount_nanos *= 2;
            } else {
                invalid.stages[0].price.amount_nanos /= 2;
            }
            assert!(journal.observe(invalid).is_err());
            assert!(journal.latest(request).is_none());
        }
        journal.observe(partial.clone()).unwrap();
        drop(journal);
        let mut manifest = scope.verified.manifest.clone();
        if matches!(family, InstrumentFamily::Option | InstrumentFamily::Future) {
            manifest.expected_activation = Some(1.into());
            manifest.expected_expiry = Some(100.into());
            manifest.expected_underlying_units = Some(Decimal::ONE);
        }
        let provider =
            crate::provider::TBankInstrumentUniverse::new(vec![manifest], scope.book.clone())
                .unwrap();
        let query = GenerateFillReports::new(
            UUID4::new(),
            15.into(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let offline =
            OrderJournal::read_local_execution_facts(&path, "account", None, &query, &provider)
                .unwrap();
        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        partial.stages.clear();
        partial.observed_at = 15.into();
        journal.observe(partial.clone()).unwrap();
        let facts = journal
            .class_execution_facts(request, &scope.verified, &scope.book)
            .unwrap();
        assert_eq!(offline.len(), 1);
        assert_eq!(offline[0].trade_id, facts[0].trade_id);
        assert_eq!(offline[0].last_px, facts[0].last_px);
        assert_eq!(offline[0].last_qty, facts[0].last_qty);
        assert_eq!(offline[0].commission, FillCommission::Unknown);
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].commission, FillCommission::Unknown);
        assert_eq!(facts[0].last_px.as_decimal(), Decimal::from(99));
        assert_eq!(facts[0].last_qty.as_decimal(), Decimal::from(lot));
        assert_eq!(facts[0].ts_event, nautilus_core::UnixNanos::from(13_u64));
        verify_partial_publication(&journal, &scope, &order, &partial);

        if matches!(
            family,
            InstrumentFamily::Bond | InstrumentFamily::Future | InstrumentFamily::Option
        ) {
            // Exercise a second fill while an existing short still has a pending fee.
            if side == OrderSide::Sell {
                let mut second = stage.clone();
                second.trade_id = "two".into();
                second.execution_at = 15.into();
                partial.stages = vec![stage.clone(), second];
                partial.lots_executed = 2;
                partial.observed_at = 16.into();
                journal.observe(partial.clone()).unwrap();
                partial.stages.clear();
            }
            let facts = journal
                .class_execution_facts(request, &scope.verified, &scope.book)
                .unwrap();
            assert_eq!(facts.len(), if side == OrderSide::Sell { 2 } else { 1 });
            let report = reports::order_report(facts[0].account_id, &order, &partial).unwrap();
            drop(journal);
            let native = replay_working_order(&path, &scope, report.clone(), &facts, initialized);
            journal = OrderJournal::reopen(&path, "account").unwrap();

            if family == InstrumentFamily::Bond {
                let next = PreparedOrder::prepare(
                    "account",
                    UUID4::new(),
                    ClientOrderId::from("additional"),
                    &scope.verified,
                    scope
                        .book
                        .resolve(scope.instrument(), 11.into(), 11.into())
                        .unwrap(),
                    OrderSide::Buy,
                    OrderInstruction::LimitDay,
                    Decimal::ONE,
                    Some(Decimal::from(100)),
                    11.into(),
                    5,
                )
                .unwrap();
                let check = |prefix| {
                    verify_class_peers(
                        &journal,
                        native.trader_id(),
                        &next,
                        std::slice::from_ref(&native),
                        &[],
                        (std::slice::from_ref(&report), prefix),
                        Decimal::ONE,
                        None,
                    )
                };
                check(&facts).unwrap();
                assert!(check(&[]).is_err());
            }
        }

        let mut invalid = stage.clone();
        if side == OrderSide::Buy {
            invalid.price.amount_nanos *= 2;
        } else {
            invalid.price.amount_nanos /= 2;
        }
        let check = |value| {
            reports::sandbox_class_facts(
                facts[0].account_id,
                &order,
                &partial,
                &[value],
                &scope.verified,
                scope
                    .book
                    .resolve(order.instrument(), 11.into(), 11.into())
                    .unwrap(),
            )
        };
        assert!(check(invalid).is_err());
        let mut invalid = stage.clone();
        invalid.price.currency = Currency::USD();
        assert!(check(invalid).is_err());
        let mut invalid = stage;
        invalid.price.amount_nanos += 1;
        assert!(check(invalid).is_err());
        partial.lots_executed += 1;
        partial.observed_at = 17.into();
        journal.observe(partial.clone()).unwrap();
        assert!(
            journal
                .class_execution_facts(request, &scope.verified, &scope.book)
                .is_err()
        );
        verify_partial_publication(&journal, &scope, &order, &partial);
    }

    fn record_working_contract(
        journal: &mut crate::order_journal::OrderJournal,
        instrument: InstrumentId,
        id: ClientOrderId,
        lots: i64,
        family: InstrumentFamily,
    ) -> (
        VerifiedInstrument,
        DatedTerms,
        crate::orders::BrokerOrderObservation,
    ) {
        use nautilus_model::financial::ExactMoney;

        use crate::orders::{
            BrokerFillStage, BrokerOrderObservation, BrokerOrderStatus, tests::bond_fixture,
        };

        let key = id.as_str();
        let (mut item, mut dated) = bond_fixture();
        item.manifest.family = family;
        item.manifest.mapping.instrument = instrument;
        item.manifest.mapping.uid = format!("uid-{key}");
        item.manifest.position_uid = format!("position-{key}");
        item.terms_id = format!("terms-{key}");
        dated.id = item.terms_id.clone();
        dated.instrument = instrument;
        dated.money.quotation = match family {
            InstrumentFamily::Future => QuoteConvention::Points {
                tick_value: Decimal::ONE,
            },
            InstrumentFamily::Option => QuoteConvention::CurrencyPerUnit,
            _ => unreachable!(),
        };
        let request = UUID4::new();
        let intent = PreparedOrder::prepare(
            "account",
            request,
            id,
            &item,
            &dated,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(3),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        journal.admit_submit(intent).unwrap();
        let mut obs = BrokerOrderObservation {
            request_id: request,
            venue_order_id: format!("venue-{key}"),
            status: BrokerOrderStatus::New,
            lots_requested: 3,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 13.into(),
            order_date: Some(12.into()),
        };
        journal.observe(obs.clone()).unwrap();
        obs.status = BrokerOrderStatus::Partial;
        obs.lots_executed = lots;
        obs.observed_at = 15.into();
        obs.stages.push(BrokerFillStage {
            trade_id: format!("trade-{key}"),
            lots,
            execution_at: 14.into(),
            price: ExactMoney {
                currency: Currency::RUB(),
                amount_nanos: if family == InstrumentFamily::Future {
                    9_900_000_000_000
                } else {
                    99_000_000_000
                },
            },
        });
        (item, dated, obs)
    }

    #[rstest::rstest]
    fn mixed_class_reconciliation_commits_partial_and_terminal_together(
        #[values(true, false)] sparse: bool,
    ) {
        use nautilus_model::{financial::ExactMoney, reports::FillCommission};

        use crate::{order_journal::OrderJournal, orders::BrokerOrderStatus};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mixed.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let (option, premium, mut closed) = record_working_contract(
            &mut journal,
            InstrumentId::from("OPTION.MOEX"),
            ClientOrderId::from("option"),
            1,
            InstrumentFamily::Option,
        );
        let (future, margin, mut partial) = record_working_contract(
            &mut journal,
            InstrumentId::from("FUTURE.MOEX"),
            ClientOrderId::from("future"),
            2,
            InstrumentFamily::Future,
        );
        let working = vec![(partial.request_id, partial.stages.clone())];
        if sparse {
            partial.stages.clear();
        }
        closed.status = BrokerOrderStatus::Cancelled;
        closed.actual_commission = Some(ExactMoney {
            currency: Currency::RUB(),
            amount_nanos: 0,
        });
        journal.observe(closed.clone()).unwrap();
        journal.observe(partial.clone()).unwrap();

        let proof = |payment: &str| {
            let row = serde_json::json!({
                "id":"venue-option","brokerAccountId":"account","instrumentUid":"uid-option",
                "positionUid":"position-option","state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BUY",
                "quantity":"3","quantityDone":"1","quantityRest":"2",
                "commission":{"currency":"rub","units":"0"},"payment":{"currency":"rub","units":payment},
                "tradesInfo":{"trades":[{"num":"trade-option","quantity":"1",
                    "date":"1970-01-01T00:00:00.000000014Z","price":{"currency":"rub","units":"99"}}]}
            });
            vec![(
                closed.request_id,
                reports::SandboxSettlementEvidence::new(&option, &premium, row, None).unwrap(),
            )]
        };
        let before = std::fs::read(&path).unwrap();
        let mut invalid = working.clone();
        invalid[0].1[0].lots = 1;
        assert!(
            journal
                .retain_sandbox_reconciliation(invalid, proof("-99"))
                .is_err()
        );
        assert!(
            journal
                .retain_sandbox_reconciliation(working.clone(), proof("-98"))
                .is_err()
        );
        assert!(
            journal
                .retain_sandbox_reconciliation(working.clone(), vec![])
                .is_err()
        );
        assert!(journal.retain_sandbox_settlements(proof("-99")).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(journal.stages(partial.request_id).unwrap(), partial.stages);
        journal
            .retain_sandbox_reconciliation(working.clone(), proof("-99"))
            .unwrap();
        drop(journal);

        let after = std::fs::read(&path).unwrap();
        let record: serde_json::Value = serde_json::from_slice(&after[before.len()..]).unwrap();
        assert_eq!(
            record["SandboxReconciliation"]["working"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            record["SandboxReconciliation"]["settlements"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        journal
            .retain_sandbox_reconciliation(working, proof("-99"))
            .unwrap();
        assert_eq!(journal.pending(), vec![partial.request_id]);
        drop(journal);
        assert_eq!(std::fs::read(&path).unwrap(), after);

        let query = GenerateFillReports::new(
            UUID4::new(),
            30.into(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let book = TermsBook::new(vec![premium, margin]).unwrap();
        let facts = OrderJournal::read_sandbox_execution_facts(
            &path,
            "account",
            &query,
            &[option, future],
            false,
            &book,
        )
        .unwrap();
        assert_eq!(facts.len(), 2);
        let fee = |id: &str| {
            facts
                .iter()
                .find(|f| f.trade_id.as_str() == id)
                .unwrap()
                .commission
        };
        assert_eq!(fee("trade-future"), FillCommission::Unknown);
        assert_eq!(
            fee("trade-option"),
            FillCommission::Final(Money::zero(Currency::RUB()))
        );
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    fn reconciled_partial_establishes_venue_before_facts(
        #[case] family: InstrumentFamily,
        #[values(false, true)] status_sent: bool,
    ) {
        use crate::order_journal::OrderJournal;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("partial.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let instrument = InstrumentId::from("SECOND.MOEX");
        let (item, dated, partial) = record_working_contract(
            &mut journal,
            instrument,
            ClientOrderId::from("second"),
            1,
            family,
        );
        let (first, terms, _) = record_working_contract(
            &mut journal,
            InstrumentId::from("FIRST.MOEX"),
            ClientOrderId::from("first"),
            1,
            InstrumentFamily::Future,
        );
        let scope = ClassScope {
            listings: Arc::from([first.clone(), item]),
            max_short_lots: None,
            verified: first,
            book: Arc::new(TermsBook::new(vec![terms, dated]).unwrap()),
            asset_wallet: None,
            max_age_ns: 100,
            max_pages: 1,
        };
        let request = partial.request_id;
        let account = Environment::Sandbox.account_id("account").unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        let source = ClassPublication::Submit(request, Decimal::ZERO);
        let client = ClientId::from("TBANK");

        if status_sent {
            let mut sparse = partial.clone();
            sparse.stages.clear();
            journal.observe(sparse.clone()).unwrap();
            let report =
                reports::order_report(account, journal.order(request).unwrap(), &sparse).unwrap();
            source
                .publish_partial(&journal, &scope, client, report, &sender)
                .unwrap();
            assert!(matches!(
                rx.try_recv().unwrap(),
                ExecutionEvent::Report(ExecutionReport::Order(_))
            ));
            assert!(rx.try_recv().is_err());
        }
        journal.observe(partial).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        let report = reports::order_report(
            account,
            journal.order(request).unwrap(),
            journal.latest(request).unwrap(),
        )
        .unwrap();
        source
            .publish_facts(
                &journal,
                &scope,
                client,
                report.clone(),
                status_sent,
                &sender,
            )
            .unwrap();

        if !status_sent {
            let ExecutionEvent::Report(ExecutionReport::Order(observed)) = rx.try_recv().unwrap()
            else {
                panic!("expected broker status before executions");
            };
            assert_eq!(observed.order_status, OrderStatus::PartiallyFilled);
            assert_eq!(observed.venue_order_id, report.venue_order_id);
            assert_eq!(observed.client_order_id, report.client_order_id);
        }
        let ExecutionEvent::Report(ExecutionReport::Facts(batch)) = rx.try_recv().unwrap() else {
            panic!("expected confirmed partial execution");
        };
        assert_eq!(batch.client_id, client);
        assert_eq!(batch.facts.len(), 1);
        assert_eq!(batch.facts[0].instrument_id, instrument);
        assert_eq!(batch.facts[0].venue_order_id, report.venue_order_id);
        assert_eq!(batch.facts[0].last_qty, report.filled_qty);
        assert!(rx.try_recv().is_err());
    }

    #[rstest::rstest]
    #[case::future(InstrumentFamily::Future)]
    #[case::option(InstrumentFamily::Option)]
    fn sparse_derivative_trades_are_checked_before_journal_replay(
        #[case] family: InstrumentFamily,
    ) {
        use nautilus_model::financial::ExactMoney;

        use crate::order_journal::OrderJournal;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("partial.journal");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let (item, terms, mut partial) = record_working_contract(
            &mut journal,
            InstrumentId::from("TEST.MOEX"),
            ClientOrderId::from("day"),
            1,
            family,
        );
        let book = TermsBook::new(vec![terms]).unwrap();
        let request = partial.request_id;
        let first = partial.stages[0].clone();
        partial.lots_executed = 2;
        let before = std::fs::read(&path).unwrap();
        let mut adverse = first.clone();
        adverse.price.amount_nanos = first.price.amount_nanos / 99 * 101;
        let mut off_grid = first.clone();
        off_grid.price.amount_nanos += 1;
        let mut foreign = first.clone();
        foreign.price.currency = Currency::USD();
        let mut invalid_id = first.clone();
        invalid_id.trade_id = "x".repeat(37);

        for stage in [adverse, off_grid, foreign, invalid_id] {
            let mut bad = partial.clone();
            bad.stages = vec![stage];
            assert!(journal.observe(bad).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), before);
            assert!(journal.stages(request).unwrap().is_empty());
            journal.require_consistent_executions().unwrap();
        }

        for (currency, amount_nanos) in [(Currency::USD(), 1), (Currency::RUB(), -1)] {
            let mut bad = partial.clone();
            bad.stages.clear();
            bad.actual_commission = Some(ExactMoney {
                currency,
                amount_nanos,
            });
            assert!(journal.observe(bad).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
        partial.actual_commission = Some(ExactMoney {
            currency: Currency::RUB(),
            amount_nanos: 1,
        });
        journal.observe(partial.clone()).unwrap();
        assert!(!journal.has_complete_execution_prefix(request).unwrap());
        drop(journal);
        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        let mut second = first.clone();
        second.trade_id = "next".into();
        second.execution_at = 16.into();
        partial.stages = vec![second.clone()];
        partial.observed_at = 17.into();
        journal.observe(partial.clone()).unwrap();
        journal.observe(partial.clone()).unwrap();
        assert_eq!(
            journal.complete_execution_prefix(request).unwrap(),
            vec![first, second]
        );
        let facts = journal
            .class_execution_facts(request, &item, &book)
            .unwrap();
        assert!(
            facts
                .iter()
                .all(|fact| fact.commission == FillCommission::Unknown)
        );
        assert_eq!(facts.len(), 2);
        assert!(
            facts
                .iter()
                .all(|fact| fact.last_px.as_decimal() == Decimal::from(99))
        );

        // A changed price for an already recorded trade must still fence
        // recovery, even when the new price violates the limit.
        partial.stages[0].price.amount_nanos *= 2;
        assert!(journal.observe(partial).is_err());
        assert!(journal.require_consistent_executions().is_err());
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        assert!(journal.require_consistent_executions().is_err());
    }

    #[rstest::rstest]
    #[case::two_futures(2, AccountType::Margin)]
    #[case::two_options(0, AccountType::Cash)]
    #[case::future_and_option(1, AccountType::Margin)]
    fn multi_contract_partial_fills_settle_independent_fees(
        #[case] futures: usize,
        #[case] account_type: AccountType,
    ) {
        use nautilus_common::clock::VirtualClock;
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::{
            data::InstrumentClose,
            enums::{InstrumentCloseType, OrderType, TimeInForce},
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            reports::{FillCommission, mass_status::OptionDelivery},
            types::{Money, Price, Quantity},
        };

        use crate::{
            execution_client::TBankReconciliationConfig,
            order_journal::OrderJournal,
            orders::tests::bond_fixture,
            production_risk::{CashPositionLimits, ProductionDerivativeRisk},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("contracts.journal");
        let account = Environment::Sandbox.account_id("account").unwrap();
        let client = ClientId::from("TBANK");
        let mut cache = Cache::default();
        let total = Money::from("4000 RUB");
        let state = AccountState::new(
            account,
            account_type,
            vec![AccountBalance::new_checked(total, total, Money::zero(Currency::RUB())).unwrap()],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(Currency::RUB()),
        );
        cache.add_account(AccountAny::from(state)).unwrap();
        cache.add_client_account(client, account);
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let (mut option, mut premium) = bond_fixture();
        option.manifest.family = InstrumentFamily::Option;
        premium.money.quotation = QuoteConvention::CurrencyPerUnit;
        let option_id = premium.instrument;
        let mut items = vec![option];
        let mut terms = vec![premium];
        let mut observations = Vec::new();
        let (mut profile, _, _) = crate::production_risk::tests::setup();
        let contracts = [
            ("FIRST.MOEX", "buy-1", 1, "1 RUB"),
            ("SECOND.MOEX", "buy-2", 2, "2 RUB"),
        ];

        for (index, (symbol, key, lots, _)) in contracts.into_iter().enumerate() {
            let instrument = InstrumentId::from(symbol);
            let id = ClientOrderId::from(key);
            let (family, definition) = if index < futures {
                (
                    InstrumentFamily::Future,
                    InstrumentAny::FuturesContract(replay_future(instrument)),
                )
            } else {
                (
                    InstrumentFamily::Option,
                    InstrumentAny::OptionContract(replay_option(instrument)),
                )
            };
            let (item, dated, obs) =
                record_working_contract(&mut journal, instrument, id, lots, family);
            observations.push(obs);
            cache.add_instrument(definition).unwrap();
            let mut native = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(instrument)
                .client_order_id(id)
                .side(OrderSide::Buy)
                .quantity(Quantity::from(3))
                .price(Price::from("100.00"))
                .time_in_force(TimeInForce::Day)
                .build();
            native
                .apply(TestOrderEventStubs::submitted(&native, account))
                .unwrap();
            profile.strategy_id = native.strategy_id();
            profile.limits.insert(
                instrument,
                CashPositionLimits {
                    max_order_units: 3,
                    max_position_units: 3,
                },
            );
            cache.set_strategy_oms_type(native.strategy_id(), OmsType::Netting);
            cache.add_order(native, None, Some(client), false).unwrap();
            items.push(item);
            terms.push(dated);
        }

        for obs in observations {
            journal.observe(obs).unwrap();
        }
        drop(journal);

        let trader = cache
            .order(&ClientOrderId::from("buy-1"))
            .unwrap()
            .trader_id();
        let cache = Rc::new(RefCell::new(cache));
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".into(),
                journal_path: path,
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: items,
            },
            terms,
            max_age_ns: 100,
        };
        let adapter = ClassExecutionClient::new(
            client,
            trader,
            CacheView::new(cache.clone()),
            clock.clone(),
            ClassMode::Sandbox(&config),
        )
        .unwrap();

        for (symbol, ..) in contracts {
            let instrument = InstrumentId::from(symbol);
            assert!(!adapter.supports_deferred_futures_fill(instrument));
            assert!(!adapter.supports_deferred_cash_fill(instrument));
            assert!(!adapter.supports_deferred_margin_option_fill(instrument));
        }
        let risk = ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 0,
        };
        let adapter = adapter
            .with_order_policy(None, Some(risk), DerivativeMode::Day, true, None)
            .unwrap();
        assert!(adapter.deferred_futures_fill_instrument().is_none());
        assert!(!adapter.supports_deferred_futures_fill(option_id));
        assert!(!adapter.supports_deferred_futures_fill(InstrumentId::from("OTHER.MOEX")));
        assert_eq!(adapter.scope.account_type(), account_type);
        let scope = adapter.reported_option_instruments().unwrap();
        assert_eq!(scope.len(), contracts.len() - futures + 1);
        assert!(scope.contains(&option_id));
        assert!(adapter.reported_option_instrument().is_none());
        let outside = InstrumentId::from("OTHER.MOEX");
        assert!(!adapter.supports_deferred_cash_fill(outside));
        assert!(!adapter.supports_deferred_margin_option_fill(outside));
        let mut reports = Vec::new();
        let mut facts = Vec::new();
        {
            let owner = adapter.owner().unwrap().try_lock().unwrap();
            let journal = owner.journal();
            for id in journal.pending() {
                let order = journal.order(id).unwrap();
                let instrument = order.instrument();
                let option = order.family() == Some(InstrumentFamily::Option);
                assert_eq!(adapter.supports_deferred_futures_fill(instrument), !option);
                assert_eq!(
                    adapter.supports_deferred_cash_fill(instrument),
                    option && account_type == AccountType::Cash
                );
                assert_eq!(
                    adapter.supports_deferred_margin_option_fill(instrument),
                    option && account_type == AccountType::Margin
                );
                reports.push(
                    reports::order_report(account, order, journal.latest(id).unwrap()).unwrap(),
                );
                facts.extend(
                    journal
                        .class_execution_facts(
                            id,
                            adapter.scope.listing(order.instrument()).unwrap(),
                            &adapter.scope.book,
                        )
                        .unwrap(),
                );
            }
        }
        assert_eq!(reports.len(), 2);
        assert_eq!(facts.len(), 2);
        {
            let owner = adapter.owner().unwrap().try_lock().unwrap();
            let cache = cache.borrow();
            let verify = |prefix: &[ExecutionFillFact]| {
                verify_class_working_orders(
                    &cache,
                    trader,
                    client,
                    account,
                    &reports,
                    prefix,
                    Some(owner.journal()),
                )
            };
            verify(&facts).unwrap();
            assert!(verify(&facts[..1]).is_err());
            let mut mismatched = facts.clone();
            mismatched[0].instrument_id = facts[1].instrument_id;
            assert!(verify(&mismatched).is_err());
        }
        let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
        engine.register_client(Box::new(adapter)).unwrap();

        for finalized in 0..=contracts.len() {
            if finalized > 0 {
                let (symbol, _, _, fee) = contracts[finalized - 1];
                let instrument = InstrumentId::from(symbol);

                for report in reports
                    .iter_mut()
                    .filter(|row| row.instrument_id == instrument)
                {
                    report.order_status = OrderStatus::Canceled;
                    report.ts_last = 20.into();
                    report.ts_init = 20.into();
                }
                assert!(
                    engine
                        .recover_retained_order_terminal(client, &reports)
                        .is_err()
                );

                for fact in facts
                    .iter_mut()
                    .filter(|row| row.instrument_id == instrument)
                {
                    fact.commission = FillCommission::Final(Money::from(fee));
                    fact.ts_init = 20.into();
                }
            }

            for _ in 0..2 {
                facts.reverse();
                engine
                    .recover_retained_order_acceptance(client, &reports, &facts)
                    .unwrap();
                engine
                    .recover_retained_execution_source(client, facts.clone())
                    .unwrap();
                engine
                    .recover_retained_order_terminal(client, &reports)
                    .unwrap();
                let cache = cache.borrow();
                verify_class_working_orders(
                    &cache, trader, client, account, &reports, &facts, None,
                )
                .unwrap();

                for (index, (symbol, key, lots, fee)) in contracts.into_iter().enumerate() {
                    let settled = index < finalized;
                    let id = ClientOrderId::from(key);
                    let native = cache.order(&id).unwrap();
                    let position = cache.position(cache.position_id(&id).unwrap()).unwrap();
                    assert_eq!(
                        native.status(),
                        if settled {
                            OrderStatus::Canceled
                        } else {
                            OrderStatus::PartiallyFilled
                        }
                    );
                    assert_eq!(native.filled_qty().as_decimal(), Decimal::from(lots));
                    assert_eq!(native.trade_ids().len(), 1);
                    assert_eq!(position.instrument_id, InstrumentId::from(symbol));
                    assert_eq!(position.signed_qty, Decimal::from(lots));
                    assert_eq!(position.events.len(), 1);
                    assert_eq!(position.events[0].last_px, Price::from("99.00"));
                    assert_eq!(
                        position.events[0].commission,
                        settled.then(|| Money::from(fee))
                    );

                    if settled {
                        let original = native
                            .events()
                            .into_iter()
                            .find_map(|event| match event {
                                OrderEventAny::Filled(fill) => Some(fill.clone()),
                                _ => None,
                            })
                            .unwrap();
                        assert!(original.commission.is_none());
                        let mut expected = facts
                            .iter()
                            .find(|row| row.client_order_id == Some(id))
                            .unwrap()
                            .clone()
                            .into_final_report()
                            .unwrap();
                        crate::recovery::match_fill_with_cache(&cache, &original, &expected)
                            .unwrap();
                        expected.commission = Money::from("3 RUB");
                        assert!(
                            crate::recovery::match_fill_with_cache(&cache, &original, &expected)
                                .is_err()
                        );
                    }
                }
                assert_eq!(
                    cache
                        .account(&account)
                        .unwrap()
                        .balance(None)
                        .unwrap()
                        .total,
                    total
                );
            }
        }
        engine.verify_recovered_execution_facts().unwrap();

        let deliveries = contracts
            .iter()
            .enumerate()
            .skip(futures)
            .rev()
            .map(|(index, (symbol, _, lots, _))| OptionDelivery {
                close: InstrumentClose::new(
                    InstrumentId::from(*symbol),
                    Price::from(if index == 0 { "0.00" } else { "1.25" }),
                    InstrumentCloseType::ContractExpired,
                    1_010.into(),
                    1_020.into(),
                ),
                signed_qty: Decimal::from(*lots),
            })
            .collect::<Vec<_>>();

        if let [first, second] = deliveries.as_slice() {
            let mut wrong = second.clone();
            wrong.signed_qty += Decimal::ONE;
            for conflict in [first.clone(), wrong] {
                assert!(
                    engine
                        .recover_reported_option_deliveries(
                            client,
                            account,
                            &[first.clone(), conflict]
                        )
                        .is_err()
                );
                let cache = cache.borrow();

                for (_, key, _, _) in contracts {
                    assert!(
                        cache.is_position_open(
                            cache.position_id(&ClientOrderId::from(key)).unwrap()
                        )
                    );
                }
            }
        }
        engine
            .recover_reported_option_deliveries(client, account, &deliveries)
            .unwrap();

        // Deliver non-anchor contracts in reverse order after all fees settle.
        for (index, (symbol, key, lots, _)) in contracts.into_iter().enumerate().rev() {
            let instrument = InstrumentId::from(symbol);
            let mut delivery = OptionDelivery {
                close: InstrumentClose::new(
                    instrument,
                    Price::from(if index == 0 { "0.00" } else { "1.25" }),
                    InstrumentCloseType::ContractExpired,
                    1_010.into(),
                    1_020.into(),
                ),
                signed_qty: Decimal::from(lots),
            };
            let id = *cache
                .borrow()
                .position_id(&ClientOrderId::from(key))
                .unwrap();

            if index < futures {
                assert!(!scope.contains(&instrument));
                assert!(
                    engine
                        .recover_reported_option_delivery(client, account, &delivery)
                        .is_err()
                );
                assert!(cache.borrow().is_position_open(&id));
                continue;
            }
            assert!(scope.contains(&instrument));

            for _ in 0..2 {
                engine
                    .recover_reported_option_delivery(client, account, &delivery)
                    .unwrap();
                let cache = cache.borrow();
                assert!(delivery.matches_settled_position(account, &cache.position(&id).unwrap()));
                assert_eq!(
                    cache
                        .account(&account)
                        .unwrap()
                        .balance(None)
                        .unwrap()
                        .total,
                    total
                );
            }
            delivery.close.close_price = Price::from("1.26");
            assert!(
                engine
                    .recover_reported_option_delivery(client, account, &delivery)
                    .is_err()
            );
        }
    }

    pub(super) fn replay_option(instrument: InstrumentId) -> OptionContract {
        use nautilus_model::{
            enums::{AssetClass, OptionKind, OptionPremiumStyle, SettlementType},
            types::{Price, Quantity},
        };

        OptionContract::builder()
            .instrument_id(instrument)
            .raw_symbol(instrument.symbol)
            .asset_class(AssetClass::Equity)
            .underlying("TEST".into())
            .option_kind(OptionKind::Call)
            .premium_style(OptionPremiumStyle::Upfront)
            .settlement_type(SettlementType::Cash)
            .strike_price(Price::from("100"))
            .strike_currency(Currency::RUB())
            .settlement_currency(Currency::RUB())
            .quote_currency(Currency::RUB())
            .activation_ns(1.into())
            .expiration_ns(1_000.into())
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .multiplier(Quantity::from(1))
            .lot_size(Quantity::from(1))
            .ts_event(1.into())
            .ts_init(1.into())
            .build()
            .unwrap()
    }

    #[rstest::rstest]
    fn retained_moex_option_preserves_trading_window() {
        let mut option = replay_option(InstrumentId::from("OPT-SPBOPT.MOEX"));
        let original = InstrumentAny::OptionContract(option.clone());
        option.info = Some(Params::new(
            [(OptionContract::MOEX_LAST_TRADE_NS.to_owned(), json!(900))].into(),
        ));
        let archived = InstrumentAny::OptionContract(option);
        check_retained_derivative(&archived, &archived).unwrap();
        assert!(check_retained_derivative(&original, &archived).is_err());
    }

    pub(super) fn replay_future(instrument: InstrumentId) -> FuturesContract {
        use nautilus_model::{
            enums::AssetClass,
            types::{Price, Quantity},
        };

        FuturesContract::builder()
            .instrument_id(instrument)
            .raw_symbol(instrument.symbol)
            .asset_class(AssetClass::Index)
            .underlying("TEST".into())
            .activation_ns(1.into())
            .expiration_ns(100.into())
            .currency(Currency::RUB())
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .multiplier(Quantity::from(100))
            .lot_size(Quantity::from(1))
            .ts_event(2.into())
            .ts_init(2.into())
            .build()
            .unwrap()
    }

    pub(crate) fn check_working_day_readiness(
        owner: &SandboxOrderClient,
        scope: &ClassScope,
        original: &Cache,
        cmd: &SubmitOrder,
        balance: AccountBalance,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::Quantity,
        };

        let client = cmd.client_id.unwrap();
        let account = owner.account_id().unwrap();
        let journal = owner.journal();
        let candidate = original.try_order_owned(&cmd.client_order_id).unwrap();
        let check = |cache: &Cache, order: &OrderAny| {
            submission::check_direct_contract(
                cache,
                order,
                owner,
                client,
                account,
                scope.instruments(),
                cmd.ts_init,
            )
        };
        let build = |change: &str| {
            let mut cache = Cache::default();
            let wallet = if change == "balance" {
                AccountBalance::new(balance.total, Money::zero(Currency::RUB()), balance.total)
            } else {
                balance
            };
            let state = AccountState::new(
                account,
                AccountType::Margin,
                vec![wallet],
                vec![],
                true,
                UUID4::new(),
                cmd.ts_init,
                cmd.ts_init,
                Some(Currency::RUB()),
            );
            cache.add_account(AccountAny::from(state)).unwrap();
            cache.add_client_account(client, account);
            cache.set_strategy_oms_type(cmd.strategy_id, OmsType::Netting);

            for request in journal.production_contract_requests().unwrap() {
                let prior = journal.order(request).unwrap();
                let id = prior.client_order_id();
                let observation = journal.latest(request).unwrap();
                let mut peer = original.try_order_owned(&id).unwrap();
                let mut submitted = prior.direct_submission().unwrap();
                if change == "submission" {
                    submitted.event_id = UUID4::new();
                }
                peer.apply(OrderEventAny::Submitted(submitted)).unwrap();
                let venue = if change == "alias" {
                    VenueOrderId::from(format!("foreign-{id}").as_str())
                } else {
                    VenueOrderId::from(observation.venue_order_id.as_str())
                };
                let OrderEventAny::Accepted(mut accepted) =
                    TestOrderEventStubs::accepted(&peer, account, venue)
                else {
                    unreachable!();
                };
                accepted.ts_event = observation.order_date.unwrap();
                accepted.ts_init = observation.observed_at;
                if change == "time" {
                    accepted.ts_event = cmd.ts_init;
                }
                peer.apply(OrderEventAny::Accepted(accepted)).unwrap();
                if change == "cancel" {
                    crate::command_outcomes::tests::cancellation(&mut peer);
                }
                let route = if change == "route" {
                    ClientId::from("OTHER")
                } else {
                    client
                };
                cache.add_order(peer, None, Some(route), false).unwrap();
                assert_eq!(cache.venue_order_id(&id), Some(&venue));
            }
            cache
        };
        let cache = build("valid");
        check(&cache, &candidate).unwrap();
        assert!(!cache.order_exists(&cmd.client_order_id));
        assert!(check(&Cache::default(), &candidate).is_err());
        for case in ["submission", "balance", "route", "time", "cancel", "alias"] {
            assert!(check(&build(case), &candidate).is_err(), "{case}");
        }

        // A twenty-unit purchase fits alone but exceeds the limit alongside
        // an earlier ten-unit purchase of the same contract.
        let full = OrderTestBuilder::new(OrderType::Limit)
            .client_order_id(ClientOrderId::from("FULL-LIMIT"))
            .instrument_id(cmd.instrument_id)
            .side(OrderSide::Buy)
            .time_in_force(TimeInForce::Day)
            .quantity(Quantity::from(20))
            .price(cmd.order_init.price.unwrap())
            .ts_init(cmd.ts_init)
            .build();
        let same =
            cache.orders_open_count(None, Some(&cmd.instrument_id), None, Some(&account), None);
        let result = check(&cache, &full);
        assert_eq!(result.is_ok(), same == 0, "{result:?}");
    }

    pub(crate) fn check_production_cancel_targets(
        owner: &mut SandboxOrderClient,
        scope: &ClassScope,
        cache: &Cache,
        at: UnixNanos,
    ) {
        use nautilus_model::identifiers::TradeId;

        let journal = owner.journal();
        let mut snapshots = HashMap::new();

        for request in journal.pending() {
            let client = journal.order(request).unwrap().client_order_id();
            snapshots.insert(client, cache.try_order_owned(&client).unwrap());
        }
        assert_eq!(snapshots.len(), 2);

        if let Some(request) = journal
            .pending()
            .into_iter()
            .find(|id| journal.has_cancel_intent(*id))
        {
            // The new sibling still requires today's authority.
            assert!(
                scope
                    .validate_derivative_cancels(owner, &snapshots, at)
                    .is_err()
            );
            let retained = journal.order(request).unwrap().client_order_id();
            let sent = journal.cancel_intent_at(request).unwrap();
            scope
                .validate_derivative_cancels(owner, &snapshots, sent)
                .unwrap();
            let original = snapshots[&retained].events_ref().to_vec();
            let mut prefix = original.clone();
            assert!(matches!(prefix.pop(), Some(OrderEventAny::Filled(_))));
            snapshots.insert(retained, OrderAny::from_events(prefix).unwrap());
            scope
                .validate_derivative_cancels(owner, &snapshots, sent)
                .unwrap();

            // A previously sent cancellation must not mask a conflicting
            // fill when a sibling is still eligible for dispatch.
            for change in ["trade", "fee", "time"] {
                let mut events = original.clone();
                let Some(OrderEventAny::Filled(fill)) = events.last_mut() else {
                    unreachable!();
                };

                match change {
                    "trade" => fill.trade_id = TradeId::from("foreign"),
                    "fee" => fill.commission = Some(Money::from("1 RUB")),
                    _ => fill.ts_event = (fill.ts_event.as_u64() + 1).into(),
                }
                let changed = OrderAny::from_events(events).unwrap();
                snapshots.insert(retained, changed.clone());
                assert!(
                    scope
                        .validate_derivative_cancels(owner, &snapshots, sent)
                        .is_err(),
                    "{change}"
                );
                let retry = HashMap::from([(retained, changed)]);
                assert!(
                    scope
                        .validate_derivative_cancels(owner, &retry, at)
                        .is_err()
                );
            }
            snapshots.insert(retained, OrderAny::from_events(original).unwrap());
            snapshots.retain(|client, _| *client == retained);
            scope
                .validate_derivative_cancels(owner, &snapshots, at)
                .unwrap();
            let before = sent.as_u64() - 1;
            assert!(
                scope
                    .validate_derivative_cancels(owner, &snapshots, before.into())
                    .is_err()
            );
            return;
        }
        scope
            .validate_derivative_cancels(owner, &snapshots, at)
            .unwrap();
        for request in journal.pending() {
            let client = journal.order(request).unwrap().client_order_id();
            let working = HashMap::from([(client, snapshots[&client].clone())]);
            let observed = journal.latest(request).unwrap().observed_at;
            scope
                .validate_derivative_cancels(owner, &working, observed)
                .unwrap();
            let before = (observed.as_u64() - 1).into();
            assert!(
                scope
                    .validate_derivative_cancels(owner, &working, before)
                    .is_err()
            );
        }
        let closed = journal.production_contract_requests().unwrap()[2];
        let client = journal.order(closed).unwrap().client_order_id();
        snapshots.insert(client, cache.try_order_owned(&client).unwrap());
        assert!(
            scope
                .validate_derivative_cancels(owner, &snapshots, at)
                .is_err()
        );

        let mut stale = HashMap::new();

        for order in snapshots.values() {
            let events = order
                .events_ref()
                .iter()
                .take_while(|event| !matches!(event, OrderEventAny::Filled(_)))
                .cloned()
                .collect();
            let accepted = OrderAny::from_events(events).unwrap();
            assert_eq!(accepted.status(), OrderStatus::Accepted);
            stale.insert(order.client_order_id(), accepted);
        }
        scope
            .validate_derivative_cancels(owner, &stale, at)
            .unwrap();
        let tomorrow = (at.as_u64() + 86_400_000_000_000).into();
        assert!(
            scope
                .validate_derivative_cancels(owner, &stale, tomorrow)
                .is_err()
        );
        let completed = stale.remove(&client).unwrap();
        let terminal = HashMap::from([(client, completed.clone())]);
        scope
            .validate_derivative_cancels(owner, &terminal, tomorrow)
            .unwrap();
        let before = journal.latest(closed).unwrap().observed_at.as_u64() - 1;
        assert!(
            scope
                .validate_derivative_cancels(owner, &terminal, before.into())
                .is_err()
        );

        // Preserve the first genuine fill, even if its final fee has not
        // reached the order yet. A conflicting trade invalidates the batch.
        let mut partial = snapshots[&client].events_ref().to_vec();
        assert!(matches!(partial.pop(), Some(OrderEventAny::Filled(_))));
        let Some(OrderEventAny::Filled(fill)) = partial.last_mut() else {
            panic!("expected two actual trades on the completed contract");
        };
        fill.commission = None;
        stale.insert(client, OrderAny::from_events(partial.clone()).unwrap());
        scope
            .validate_derivative_cancels(owner, &stale, at)
            .unwrap();
        let Some(OrderEventAny::Filled(fill)) = partial.last_mut() else {
            unreachable!();
        };
        fill.trade_id = TradeId::from("foreign");
        stale.insert(client, OrderAny::from_events(partial).unwrap());
        assert!(
            scope
                .validate_derivative_cancels(owner, &stale, at)
                .is_err()
        );
        stale.remove(&client);
        let working = stale
            .into_values()
            .find(|row| row.instrument_id() == completed.instrument_id())
            .unwrap();
        crate::command_outcomes::tests::check_completed_contract(owner, completed, working);
    }

    fn check_contract_publication(
        scope: &ClassScope,
        journal: &crate::order_journal::OrderJournal,
        original: &Cache,
        cut: &ClassCut,
        (trader, client, account): (TraderId, ClientId, AccountId),
    ) {
        let mut cache = Cache::default();

        for row in &cut.orders {
            let native = original
                .try_order_owned(&row.client_order_id.unwrap())
                .unwrap();

            if !matches!(
                native.status(),
                OrderStatus::Initialized | OrderStatus::Released
            ) {
                return;
            }
            cache.set_strategy_oms_type(native.strategy_id(), OmsType::Netting);
            let target = original.position_id(&native.client_order_id()).copied();
            cache
                .add_order(native, target, Some(client), false)
                .unwrap();
        }
        cache
            .add_account(AccountAny::from(cut.account_state(account, scope)))
            .unwrap();
        cache.add_client_account(client, account);
        let cache = Rc::new(RefCell::new(cache));
        let view = CacheView::new(cache.clone());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        let publish = |route| {
            publish_contract_replay(
                &view,
                scope,
                journal,
                (trader, route, account),
                cut,
                &sender,
            )
        };
        assert!(publish(ClientId::from("OTHER")).is_err());
        assert!(rx.try_recv().is_err());

        // The first event must be the exact original submission. A broker
        // response must never synthesize another command or event identity.
        assert_eq!(publish(client).unwrap(), ContractReplay::Published);
        let ExecutionEvent::Order(OrderEventAny::Submitted(event)) = rx.try_recv().unwrap() else {
            panic!("expected retained submission before broker progress");
        };
        let row = &cut.orders[0];
        let id = row.client_order_id.unwrap();
        let original = original.try_order_owned(&id).unwrap();
        assert_eq!(
            Some(event),
            crate::recovery::retained_submission(journal, &original, row).unwrap()
        );
        assert!(rx.try_recv().is_err());
        cache
            .borrow_mut()
            .update_order(&OrderEventAny::Submitted(event))
            .unwrap();

        if cut
            .orders
            .iter()
            .all(|report| report.order_status == OrderStatus::Accepted)
        {
            for _ in &cut.orders[1..] {
                assert_eq!(publish(client).unwrap(), ContractReplay::Published);
                let ExecutionEvent::Order(OrderEventAny::Submitted(event)) = rx.try_recv().unwrap()
                else {
                    panic!("expected another original submission");
                };
                cache
                    .borrow_mut()
                    .update_order(&OrderEventAny::Submitted(event))
                    .unwrap();
            }
            assert_eq!(publish(client).unwrap(), ContractReplay::Published);
            let ExecutionEvent::Account(state) = rx.try_recv().unwrap() else {
                panic!("expected reservation before contract acceptance");
            };
            assert_eq!(state.balances, cut.balances);
            let ExecutionEvent::Report(ExecutionReport::Order(accepted)) = rx.try_recv().unwrap()
            else {
                panic!("expected working contract");
            };
            assert_eq!(*accepted, *cut.orders.last().unwrap());
            assert!(rx.try_recv().is_err());
        } else if row.order_status == OrderStatus::PartiallyFilled {
            assert_eq!(publish(client).unwrap(), ContractReplay::Published);
            assert!(matches!(
                rx.try_recv().unwrap(),
                ExecutionEvent::Report(ExecutionReport::Order(_))
            ));
            assert!(matches!(
                rx.try_recv().unwrap(),
                ExecutionEvent::Report(ExecutionReport::Facts(_))
            ));
            assert!(rx.try_recv().is_err());
        } else if cut.orders.len() == 1 && row.order_status.is_closed() {
            assert_eq!(publish(client).unwrap(), ContractReplay::Published);

            if !cut.facts.is_empty() {
                assert!(matches!(
                    rx.try_recv().unwrap(),
                    ExecutionEvent::Report(ExecutionReport::Facts(_))
                ));
            }
            assert!(matches!(
                rx.try_recv().unwrap(),
                ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
            ));
            assert!(rx.try_recv().is_err());
        }
    }

    fn check_pending_contract_cancel(
        scope: &ClassScope,
        journal: &crate::order_journal::OrderJournal,
        cut: &ClassCut,
        client: ClientId,
        mut order: OrderAny,
    ) {
        use nautilus_model::events::OrderPendingCancel;

        let report = &cut.orders[0];
        let trader = order.trader_id();
        let marker = OrderPendingCancel::new(
            trader,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.account_id(),
            UUID4::new(),
            cut.at,
            cut.at,
            false,
            order.venue_order_id(),
            None,
        );
        order.apply(OrderEventAny::PendingCancel(marker)).unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        publish_contract_progress(client, &order, report.clone(), cut.facts.clone(), &sender)
            .unwrap();
        let mut cache = Cache::default();
        cache.set_strategy_oms_type(order.strategy_id(), OmsType::Netting);
        cache.add_order(order, None, Some(client), false).unwrap();
        assert_eq!(
            publish_contract_replay(
                &CacheView::new(Rc::new(RefCell::new(cache))),
                scope,
                journal,
                (trader, client, report.account_id),
                cut,
                &sender,
            )
            .unwrap(),
            ContractReplay::Waiting,
        );
        assert!(rx.try_recv().is_err());
    }

    pub(crate) fn check_long_only_exit(
        source: &std::path::Path,
        scope: &ClassScope,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        cache: Cache,
        at: UnixNanos,
        reentry: Option<UUID4>,
        triggered: bool,
    ) {
        use nautilus_common::{cache::netting_position_id, clock::VirtualClock};
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            orders::OrderTestBuilder,
            types::{Price, Quantity},
        };

        use crate::execution_client::{TBankProductionExecutionConfig, TBankReconciliationConfig};

        let client = ClientId::from("TBANK");
        let id = scope.instrument();
        let target = netting_position_id(id, risk.profile.strategy_id);
        let trader = cache.position(&target).unwrap().trader_id;
        let exit = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(trader)
            .strategy_id(risk.profile.strategy_id)
            .instrument_id(id)
            .client_order_id(ClientOrderId::from("NEXT-EXIT"))
            .side(OrderSide::Sell)
            .price(Price::from("1.25"))
            .quantity(Quantity::from(5))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .ts_init(at)
            .build();
        let mut cmd =
            SubmitOrder::from_order(&exit, trader, Some(client), Some(target), UUID4::new(), at);
        let mut cause = cmd.order_init.event_id;
        let direct = exit.clone();
        let exit = if triggered {
            let released = crate::execution::tests::released_contract(&exit, at, at);
            let trigger = crate::orders::DerivativeRelease::capture(&released).unwrap();
            cause = trigger.release.event_id;
            cmd.order_init = trigger.limit;
            released
        } else {
            exit
        };
        let path = source.with_file_name("long-only.jsonl");
        std::fs::copy(source, &path).unwrap();
        let config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "fixture".into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: scope.instruments().to_vec(),
            },
            instrument: id,
            terms: scope.book.ordered_versions(),
            max_age_ns: 30_000_000_000,
            additional_instruments: vec![],
        };
        let storage = Rc::new(RefCell::new(cache));
        let cache = CacheView::new(storage.clone());
        let paired = crate::order_journal::OrderJournal::reopen_scoped(&path, "account", Some(id))
            .unwrap()
            .has_protective_exit();
        let create = |protective: bool| {
            let client = ClassExecutionClient::new(
                client,
                trader,
                cache.clone(),
                Rc::new(RefCell::new(VirtualClock::new())),
                ClassMode::ProductionDerivative(&config),
            )
            .unwrap();

            if paired {
                assert!(protective);
                client
                    .with_contract_trigger_long_only(risk.clone())
                    .unwrap()
            } else if protective {
                client.with_contract_trigger_exit(risk.clone()).unwrap()
            } else if reentry.is_some() {
                client.with_contract_cycles(risk.clone(), 2).unwrap()
            } else {
                client.with_contract_long_only(risk.clone()).unwrap()
            }
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            nautilus_common::live::runner::replace_exec_event_sender(tx);
            let before = std::fs::read(&path).unwrap();

            {
                let adapter = create(triggered);
                let owner = adapter.owner().unwrap().try_lock().unwrap();
                let ready = submission::check_direct_contract(
                    &cache.try_borrow().unwrap(),
                    &direct,
                    &owner,
                    client,
                    adapter.account,
                    scope.instruments(),
                    at,
                );
                assert_eq!(ready.is_ok(), !triggered, "{ready:?}");
                assert_eq!(std::fs::read(&path).unwrap(), before);
            }
            storage
                .borrow_mut()
                .add_order(exit, Some(target), Some(client), false)
                .unwrap();

            if reentry.is_none() && !paired {
                let other = create(!triggered);
                assert!(
                    other
                        .admission
                        .transition(ClassAdmission::Offline, ClassAdmission::Ready)
                );
                assert!(other.submit_order(cmd.clone()).is_err());
            }
            let mut adapter = create(triggered);
            assert!(
                adapter
                    .admission
                    .transition(ClassAdmission::Offline, ClassAdmission::Ready)
            );
            let mut wrong = cmd.clone();
            wrong.position_id = None;
            assert!(adapter.submit_order(wrong).is_err());
            let mut wrong = cmd.clone();
            wrong.order_init.reduce_only = false;
            assert!(adapter.submit_order(wrong).is_err());
            let mut wrong = cmd.clone();
            wrong.order_init.order_side = OrderSide::Buy;
            assert!(adapter.submit_order(wrong).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), before);
            // The original historical clock must deny before the first RPC.
            adapter.submit_order(cmd.clone()).unwrap();
            let event = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap();
            let ExecutionEvent::Order(OrderEventAny::Denied(denied)) = event else {
                panic!("expected stale reduction denial");
            };
            assert_eq!(denied.causation_id, Some(cause));
            assert_eq!(denied.client_order_id, cmd.client_order_id);
            let fenced = std::fs::read(&path).unwrap();
            assert!(fenced.starts_with(&before) && fenced.len() > before.len());

            if let Some(request) = reentry {
                let receipts: Vec<_> =
                    serde_json::Deserializer::from_slice(&fenced[before.len()..])
                        .into_iter::<serde_json::Value>()
                        .collect::<Result<_, _>>()
                        .unwrap();
                assert_eq!(
                    receipts[0]["DirectAdmission"]["reduction"]["purchases"],
                    serde_json::json!([request])
                );
            }
            // Receiving the denial does not mean the submitting worker
            // has released its journal owner. Drain it before restart.
            adapter.disconnect().await.unwrap();
            drop(adapter);
            let resumed = create(triggered);
            assert!(
                resumed
                    .admission
                    .transition(ClassAdmission::Offline, ClassAdmission::Ready)
            );
            assert!(resumed.submit_order(cmd.clone()).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), fenced);
            assert!(rx.try_recv().is_err());
        });
    }

    fn check_group_queries(
        journal: &crate::order_journal::OrderJournal,
        client: ClientId,
        cache: &Cache,
        cut: &ClassCut,
    ) {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        let query = |report: &OrderStatusReport| {
            let id = report.client_order_id.unwrap();
            let request = journal.request_for_client(id).unwrap();
            ClassPublication::Query(request, Box::new(cache.try_order_owned(&id).unwrap()))
        };
        let publish = |requests| publish_contract_queries(journal, client, requests, cut, &sender);
        let first = &cut.orders[0];
        let last = cut.orders.last().unwrap();
        assert_ne!(first.client_order_id, last.client_order_id);
        assert!(publish(vec![query(first), query(first)]).is_err());
        let wrong = ClassPublication::Query(
            query(last).request(),
            Box::new(
                cache
                    .try_order_owned(&first.client_order_id.unwrap())
                    .unwrap(),
            ),
        );
        assert!(publish(vec![query(first), wrong]).is_err());
        assert!(rx.try_recv().is_err());

        if let Some(done) = cut
            .orders
            .iter()
            .find(|row| row.order_status == OrderStatus::Filled)
            && let Some(partial) = cut.orders.iter().find(|row| {
                row.instrument_id == done.instrument_id
                    && row.order_status == OrderStatus::PartiallyFilled
            })
        {
            let pending = |row: &OrderStatusReport| {
                let id = row.client_order_id.unwrap();
                let native = cache.try_order_owned(&id).unwrap();
                let events = native
                    .events_ref()
                    .iter()
                    .take_while(|event| !matches!(event, OrderEventAny::Filled(_)))
                    .cloned()
                    .collect();
                let mut stale = OrderAny::from_events(events).unwrap();
                crate::command_outcomes::tests::cancellation(&mut stale);
                assert!(stale.is_pending_cancel());
                ClassPublication::Query(journal.request_for_client(id).unwrap(), Box::new(stale))
            };
            publish(vec![pending(done), pending(partial)]).unwrap();
            let ExecutionEvent::Report(ExecutionReport::Facts(completed)) = rx.try_recv().unwrap()
            else {
                panic!("expected settled executions before terminal report");
            };
            crate::recovery::broker_fact_prefix(done, &completed.facts).unwrap();
            let ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) =
                rx.try_recv().unwrap()
            else {
                panic!("expected terminal order with actual fills");
            };
            assert_eq!(*report, *done);
            assert_eq!(fills.len(), completed.facts.len());
            let ExecutionEvent::Report(ExecutionReport::Facts(working)) = rx.try_recv().unwrap()
            else {
                panic!("expected partial executions without a terminal order");
            };
            crate::recovery::broker_fact_prefix(partial, &working.facts).unwrap();
            assert!(rx.try_recv().is_err());
        }

        publish(cut.orders.iter().rev().map(query).collect()).unwrap();
        for report in cut.orders.iter().rev() {
            if !report.filled_qty.is_zero() {
                let ExecutionEvent::Report(ExecutionReport::Facts(batch)) = rx.try_recv().unwrap()
                else {
                    panic!("expected executions for the selected contract");
                };
                assert_eq!(batch.client_id, client);
                crate::recovery::broker_fact_prefix(report, &batch.facts).unwrap();
            }

            if report.order_status == OrderStatus::PartiallyFilled {
                continue;
            }
            let ExecutionEvent::Report(event) = rx.try_recv().unwrap() else {
                panic!("expected contract status");
            };

            match event {
                ExecutionReport::Order(row) => assert_eq!(*row, *report),
                ExecutionReport::OrderWithFills(row, fills) => {
                    assert_eq!(*row, *report);
                    assert!(
                        fills
                            .iter()
                            .all(|fill| fill.venue_order_id == row.venue_order_id)
                    );
                }
                _ => panic!("unexpected contract publication"),
            }
        }
        assert!(rx.try_recv().is_err());
    }

    fn check_day_cancels(adapter: &ClassExecutionClient, cut: &ClassCut, last: UUID4) {
        use ClassAdmission::{Halted, Offline, Ready, Recovering};

        let owner = adapter.owner().unwrap().try_lock().unwrap();
        let profile = adapter.derivative_cancel_profile.as_ref().unwrap();

        for item in adapter.scope.instruments() {
            let instrument = item.manifest.mapping.instrument;
            let open: Vec<_> = cut
                .orders
                .iter()
                .filter(|row| row.instrument_id == instrument && row.order_status.is_open())
                .collect();

            if open.is_empty() {
                continue;
            }
            let cmd = CancelAllOrders::new(
                adapter.trader,
                Some(adapter.id),
                profile.strategy_id,
                instrument,
                Some(OrderSide::Buy),
                UUID4::new(),
                cut.at,
                None,
                None,
                None,
            );
            let targets =
                cancel_all_targets(&adapter.cache, adapter.id, adapter.account, &cmd).unwrap();
            assert_eq!(targets.len(), open.len());
            assert!(adapter.cancel_snapshots(&targets).is_err());
            for (from, to) in [(Offline, Ready), (Ready, Recovering(last))] {
                assert!(adapter.admission.transition(from, to));
                let snapshots = adapter.cancel_snapshots(&targets).unwrap().unwrap();
                for report in &open {
                    let cached = &snapshots[&report.client_order_id.unwrap()];
                    assert_eq!(cached.venue_order_id(), Some(report.venue_order_id));
                    assert_eq!(cached.filled_qty(), report.filled_qty);
                }
                adapter
                    .scope
                    .validate_derivative_cancels(&owner, &snapshots, cut.at)
                    .unwrap();
                let plan = crate::execution_client::TBankReconciliationClient::cancel_plan(
                    &owner,
                    targets.clone(),
                )
                .unwrap();
                assert_eq!(plan.len(), open.len());
            }
            let mut foreign = targets.clone();
            foreign.last_mut().unwrap().venue_order_id = Some(VenueOrderId::from("foreign"));
            assert!(adapter.cancel_snapshots(&foreign).is_err());
            assert!(adapter.admission.transition(Recovering(last), Halted));
            assert!(adapter.cancel_snapshots(&targets).is_err());
            adapter.admission.close();
        }
    }

    pub(crate) fn check_contract_engine(
        path: &std::path::Path,
        scope: &ClassScope,
        journal: &crate::order_journal::OrderJournal,
        original: &Cache,
        cut: &ClassCut,
    ) -> Cache {
        use nautilus_common::{clock::VirtualClock, factories::ExecutionClientFactory};
        use nautilus_execution::engine::{ExecutionEngine, config::ExecutionEngineConfig};

        use crate::execution_client::{
            TBankProductionExecutionConfig, TBankProductionExecutionFactory,
            TBankReconciliationConfig,
        };

        let report = &cut.orders[0];
        let client = ClientId::from("TBANK");
        let account = report.account_id;
        let id = report.client_order_id.unwrap();
        let order = original.try_order_owned(&id).unwrap();
        let order_facts: Vec<_> = cut
            .facts
            .iter()
            .filter(|fact| fact.venue_order_id == report.venue_order_id)
            .cloned()
            .collect();

        if report.order_status == OrderStatus::PartiallyFilled {
            let mut submitted = order.clone();
            if matches!(
                submitted.status(),
                OrderStatus::Initialized | OrderStatus::Released
            ) {
                let event = crate::recovery::retained_submission(journal, &submitted, report)
                    .unwrap()
                    .unwrap();
                submitted.apply(OrderEventAny::Submitted(event)).unwrap();
            }
            assert_eq!(submitted.status(), OrderStatus::Submitted);
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
            let sender = EventSender::from(tx);
            let mut wrong = report.clone();
            wrong.quantity = report.filled_qty;
            assert!(
                publish_contract_progress(client, &submitted, wrong, order_facts.clone(), &sender)
                    .is_err()
            );
            assert!(rx.try_recv().is_err());
            publish_contract_progress(
                client,
                &submitted,
                report.clone(),
                order_facts.clone(),
                &sender,
            )
            .unwrap();
            assert!(matches!(
                rx.try_recv().unwrap(),
                ExecutionEvent::Report(ExecutionReport::Order(_))
            ));
            let ExecutionEvent::Report(ExecutionReport::Facts(batch)) = rx.try_recv().unwrap()
            else {
                panic!("expected partial contract executions");
            };
            assert_eq!(batch.facts, order_facts);
            assert!(rx.try_recv().is_err());
        }
        let trader = order.trader_id();
        check_contract_publication(scope, journal, original, cut, (trader, client, account));
        let instrument = scope.instrument();
        let contract = if scope.verified.manifest.family == InstrumentFamily::Future {
            InstrumentAny::FuturesContract(replay_future(instrument))
        } else {
            InstrumentAny::OptionContract(replay_option(instrument))
        };
        let mut cache = Cache::default();
        cache.add_instrument(contract.clone()).unwrap();

        for item in &scope.instruments()[1..] {
            let other = item.manifest.mapping.instrument;
            let native = if item.manifest.family == InstrumentFamily::Future {
                InstrumentAny::FuturesContract(replay_future(other))
            } else {
                InstrumentAny::OptionContract(replay_option(other))
            };
            cache.add_instrument(native).unwrap();
        }

        for row in &cut.orders[1..] {
            let other = row.client_order_id.unwrap();
            let request = journal.request_for_client(other).unwrap();
            let selected = local_contract_report(journal, request, &cut.orders).unwrap();
            assert_eq!(selected, *row);
            assert!(local_contract_report(journal, request, &[row.clone(), row.clone()]).is_err());
            let order = original.try_order_owned(&other).unwrap();
            let target = order.position_id();
            cache
                .add_order(
                    order,
                    original.position_id(&other).copied(),
                    Some(client),
                    false,
                )
                .unwrap();

            if let Some(position) = target {
                if row.instrument_id != instrument && cache.position(&position).is_none() {
                    cache
                        .add_position(&original.position(&position).unwrap(), OmsType::Netting)
                        .unwrap();
                }
                cache
                    .add_venue_order_id(&other, &row.venue_order_id, false)
                    .unwrap();
            }
        }
        cache
            .add_account(AccountAny::from(cut.account_state(account, scope)))
            .unwrap();
        cache.add_client_account(client, account);
        cache.set_strategy_oms_type(order.strategy_id(), OmsType::Netting);
        let target = order.position_id();
        cache.add_order(order, target, Some(client), false).unwrap();
        if let Some(position) = target {
            cache
                .add_position(&original.position(&position).unwrap(), OmsType::Netting)
                .unwrap();
            cache
                .add_venue_order_id(&id, &report.venue_order_id, false)
                .unwrap();
        }
        let cache = Rc::new(RefCell::new(cache));
        let applied = || {
            verify_contract_applied(
                &cache.borrow(),
                journal,
                trader,
                client,
                account,
                (&cut.orders, &cut.facts),
                false,
            )
        };
        assert!(applied().is_err());
        if journal.day_group().is_some() && journal.pending().is_empty() && !cut.facts.is_empty() {
            assert!(
                verify_settled_group_cache(&cache.borrow(), journal, trader, client, account)
                    .is_err()
            );
        }

        let copy = path.with_file_name("engine.jsonl");
        std::fs::copy(path, &copy).unwrap();
        let config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "fixture".into(),
                journal_path: copy.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: scope.instruments().to_vec(),
            },
            instrument,
            terms: scope.book.ordered_versions(),
            max_age_ns: 30_000_000_000,
            additional_instruments: scope.instruments()[1..]
                .iter()
                .map(|item| item.manifest.mapping.instrument)
                .collect(),
        };
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let group = journal.day_group().map(|policy| {
            let configure = |limit| {
                if policy.reductions {
                    config
                        .clone()
                        .with_derivative_day_long_only(policy.risk.clone(), limit)
                        .unwrap()
                } else {
                    config
                        .clone()
                        .with_derivative_day_orders(policy.risk.clone(), limit)
                        .unwrap()
                }
            };
            let changed = configure(policy.max_orders + 1);
            assert!(
                TBankProductionExecutionFactory
                    .create(
                        trader,
                        "TBANK",
                        changed.as_ref(),
                        CacheView::new(cache.clone()),
                        clock.clone(),
                    )
                    .is_err()
            );
            configure(policy.max_orders)
        });
        let adapter = TBankProductionExecutionFactory
            .create(
                trader,
                "TBANK",
                group.as_deref().unwrap_or(&config),
                CacheView::new(cache.clone()),
                clock.clone(),
            )
            .unwrap();
        // Preserve the live node's replay log when a later purchase
        // reuses the same netting position ID.
        let engine_config = (journal.purchase_count() > 1
            && cut.orders.iter().any(|row| row.reduce_only))
        .then(|| {
            ExecutionEngineConfig::builder()
                .carry_replay_events_on_reopen(true)
                .build()
                .unwrap()
        });
        let mut engine = ExecutionEngine::new(clock, cache.clone(), engine_config);
        engine.register_client(adapter).unwrap();

        for _ in 0..2 {
            engine
                .recover_retained_order_acceptance(client, &cut.orders, &cut.facts)
                .unwrap();
            engine
                .recover_retained_execution_source(client, cut.facts.clone())
                .unwrap();
            engine
                .recover_retained_order_terminal(client, &cut.orders)
                .unwrap();
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
            assert_eq!(
                publish_contract_replay(
                    &CacheView::new(cache.clone()),
                    scope,
                    journal,
                    (trader, client, account),
                    cut,
                    &EventSender::from(tx),
                )
                .unwrap(),
                ContractReplay::Applied
            );
            assert!(rx.try_recv().is_err());
            applied().unwrap();

            if journal.day_group().is_some() && journal.pending().is_empty() {
                verify_settled_group_cache(&cache.borrow(), journal, trader, client, account)
                    .unwrap();
            }
            let native_account = native_inventory(
                &CacheView::new(cache.clone()),
                scope,
                account,
                trader,
                client,
                cut,
                InventoryCheck::LocalContract(journal),
            )
            .unwrap();
            assert_eq!(
                native_account.balances().get(&Currency::RUB()),
                Some(&cut.balances[0])
            );
            let cache = cache.borrow();

            for row in &cut.orders {
                assert_eq!(
                    cache.order(&row.client_order_id.unwrap()).unwrap().status(),
                    row.order_status
                );
            }

            if journal.day_group().is_some()
                && cut
                    .orders
                    .iter()
                    .all(|row| row.order_status == OrderStatus::Accepted)
            {
                let item = &scope.verified;
                let at = item.observed_at;
                let next = PreparedOrder::prepare(
                    journal.account(),
                    UUID4::new(),
                    ClientOrderId::from("NEXT-DAY"),
                    item,
                    scope.book.resolve(instrument, at, at).unwrap(),
                    OrderSide::Buy,
                    OrderInstruction::LimitDay,
                    Decimal::from(item.manifest.mapping.lot_size),
                    Some(Decimal::new(125, 2)),
                    at,
                    scope.max_age_ns,
                )
                .unwrap();
                let mut peers: Vec<_> = cut
                    .orders
                    .iter()
                    .map(|row| {
                        cache
                            .try_order_owned(&row.client_order_id.unwrap())
                            .unwrap()
                    })
                    .collect();
                peers.reverse();
                let verify = |peers: &[OrderAny], reports: &[OrderStatusReport]| {
                    verify_class_peers(
                        journal,
                        trader,
                        &next,
                        peers,
                        &[],
                        (reports, &cut.facts),
                        Decimal::ZERO,
                        Some(scope),
                    )
                };
                verify(&peers, &cut.orders).unwrap();
                assert!(verify(&peers[1..], &cut.orders).is_err());
                let mut changed = cut.orders.clone();
                changed[0].venue_order_id = VenueOrderId::from("wrong");
                assert!(verify(&peers, &changed).is_err());
                let mut duplicate = peers.clone();
                duplicate[0] = duplicate[1].clone();
                assert!(verify(&duplicate, &cut.orders).is_err());
            }

            if cut.orders.len() == 1 && report.order_status.is_open() {
                check_pending_contract_cancel(
                    scope,
                    journal,
                    cut,
                    client,
                    cache.try_order_owned(&id).unwrap(),
                );
            }
            let native = cache.order(&id).unwrap();
            assert_eq!(native.status(), report.order_status);
            assert_eq!(native.trade_ids().len(), order_facts.len());

            if cut.facts.is_empty() {
                assert!(
                    cache
                        .positions(None, None, None, Some(&account), None)
                        .is_empty()
                );
            } else {
                let position = cache.position(cache.position_id(&id).unwrap()).unwrap();
                assert_eq!(
                    position.events.len()
                        + position
                            .replay_closed_cycles()
                            .unwrap()
                            .iter()
                            .map(|prior| prior.events.len())
                            .sum::<usize>(),
                    cut.facts
                        .iter()
                        .filter(|fact| fact.instrument_id == instrument)
                        .count()
                );
                assert_eq!(position.signed_qty, cut.units);
            }
        }

        if journal.day_group().is_some() && cut.orders.len() > 1 {
            check_group_queries(journal, client, &cache.borrow(), cut);
        }

        if let Some(policy) = journal.day_group() {
            let mut config = config;
            let copy = path.with_file_name("day-cancels.jsonl");
            std::fs::copy(path, &copy).unwrap();
            config.reconciliation.journal_path = copy.clone();
            let adapter = ClassExecutionClient::new(
                client,
                trader,
                CacheView::new(cache.clone()),
                Rc::new(RefCell::new(VirtualClock::new())),
                ClassMode::ProductionDerivative(&config),
            )
            .unwrap()
            .with_contract_day_group(policy.risk.clone(), policy.max_orders, policy.reductions)
            .unwrap();
            let last = *journal
                .production_contract_requests()
                .unwrap()
                .last()
                .unwrap();

            if cut.orders.iter().any(|row| row.order_status.is_open()) {
                check_day_cancels(&adapter, cut, last);
            }

            let mut cache = cache.borrow_mut();
            let positions: Vec<_> = cache
                .positions_open(None, None, None, Some(&account), None)
                .iter()
                .map(|position| position.id)
                .collect();

            for target in positions {
                use nautilus_model::{
                    enums::{OrderType, TimeInForce},
                    orders::OrderTestBuilder,
                    types::{Price, Quantity},
                };
                let position = cache.position(&target).unwrap().clone();
                let exit = OrderTestBuilder::new(OrderType::Limit)
                    .instrument_id(position.instrument_id)
                    .strategy_id(position.strategy_id)
                    .trader_id(trader)
                    .client_order_id(ClientOrderId::from("GROUP-EXIT"))
                    .side(OrderSide::Sell)
                    .time_in_force(TimeInForce::Ioc)
                    .reduce_only(true)
                    .price(Price::from("1.25"))
                    .quantity(Quantity::from(5))
                    .ts_init(cut.at)
                    .build();
                let owner = adapter.owner().unwrap().try_lock().unwrap();
                let check = |cache: &Cache| {
                    submission::check_direct_contract(
                        cache,
                        &exit,
                        &owner,
                        client,
                        account,
                        scope.instruments(),
                        cut.at,
                    )
                };
                let ready = check(&cache);
                assert_eq!(
                    ready.is_ok(),
                    policy.reductions && journal.pending().is_empty(),
                    "{ready:?}"
                );

                // The selected position and its quantity are unchanged.
                // A missing final fee on a different contract must still stop the exit,
                // including when that other position is already closed.
                if ready.is_ok() {
                    let other = cut
                        .orders
                        .iter()
                        .find(|row| row.instrument_id != position.instrument_id)
                        .unwrap();
                    let peer_id = cache.position_id(&other.client_order_id.unwrap()).unwrap();
                    let peer = cache.position(peer_id).unwrap().clone();
                    let mut changed = peer.clone();
                    assert!(
                        changed
                            .events
                            .last_mut()
                            .unwrap()
                            .commission
                            .take()
                            .is_some()
                    );
                    cache.update_position(&changed).unwrap();
                    assert!(check(&cache).is_err());
                    cache.update_position(&peer).unwrap();
                    check(&cache).unwrap();
                }
            }
            assert_eq!(std::fs::read(path).unwrap(), std::fs::read(copy).unwrap());
        }

        // Rebuild separately from the native events for a subsequent
        // restart with a terminal report and the original unpaid fees.
        let mut retained = Cache::default();

        let partial = report.order_status == OrderStatus::PartiallyFilled;
        if partial
            || (scope.instruments().len() == 1
                && cut.units > Decimal::ZERO
                && cut
                    .orders
                    .iter()
                    .all(|row| row.filled_qty.as_decimal() > Decimal::ZERO))
        {
            let cache = cache.borrow();
            let order = cache.try_order_owned(&id).unwrap();
            let target = order.position_id().unwrap();
            let position = cache.position(&target).unwrap();

            if partial {
                assert!(
                    position
                        .events
                        .iter()
                        .filter(|fill| fill.client_order_id == id)
                        .all(|fill| fill.commission.is_none())
                );
            }
            retained.add_client_account(client, account);
            retained.add_instrument(contract.clone()).unwrap();
            retained
                .add_account(AccountAny::from(cut.account_state(account, scope)))
                .unwrap();
            retained
                .add_order(order, Some(target), Some(client), false)
                .unwrap();
            retained.add_position(&position, OmsType::Netting).unwrap();
            retained
                .add_venue_order_id(&id, &report.venue_order_id, false)
                .unwrap();
            retained.set_strategy_oms_type(position.strategy_id, OmsType::Netting);
            for item in &scope.instruments()[1..] {
                retained
                    .add_instrument(
                        cache
                            .instrument(&item.manifest.mapping.instrument)
                            .unwrap()
                            .clone(),
                    )
                    .unwrap();
            }

            for row in &cut.orders[1..] {
                let other = row.client_order_id.unwrap();
                let order = cache.try_order_owned(&other).unwrap();
                let position = order.position_id().unwrap();
                retained
                    .add_order(order, Some(position), Some(client), false)
                    .unwrap();

                if retained.position(&position).is_none() {
                    retained
                        .add_position(&cache.position(&position).unwrap(), OmsType::Netting)
                        .unwrap();
                }
                retained
                    .add_venue_order_id(&other, &row.venue_order_id, false)
                    .unwrap();
            }
        }

        if !cut.facts.is_empty() {
            let mut inconsistent = {
                let cache = cache.borrow();
                cache
                    .position(cache.position_id(&id).unwrap())
                    .unwrap()
                    .clone()
            };
            inconsistent.events[0].commission = Some(Money::zero(Currency::RUB()));
            cache
                .borrow_mut()
                .replace_position(&inconsistent, OmsType::Netting, false, false)
                .unwrap();
            assert!(applied().is_err());

            let mut position = Position::new(&contract, inconsistent.events[0].clone());
            for event in &inconsistent.events[1..] {
                position.apply(event);
            }
            cache
                .borrow_mut()
                .replace_position(&position, OmsType::Netting, false, false)
                .unwrap();
            assert!(applied().is_err());
        }
        assert_eq!(std::fs::read(path).unwrap(), std::fs::read(copy).unwrap());
        retained
    }

    fn replay_working_order(
        path: &std::path::Path,
        scope: &ClassScope,
        report: OrderStatusReport,
        facts: &[ExecutionFillFact],
        initialized: Option<(OrderAny, OrderSubmitted)>,
    ) -> OrderAny {
        use nautilus_common::clock::VirtualClock;
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            instruments::Bond,
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Money, Price, Quantity},
        };

        use crate::execution_client::TBankReconciliationConfig;

        let instrument = scope.instrument();
        let account = report.account_id;
        let client = ClientId::from("TBANK");
        let id = report.client_order_id.unwrap();
        let (order, expected) = if let Some((native, event)) = initialized {
            (native, Some(event))
        } else {
            let mut order = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(instrument)
                .client_order_id(id)
                .side(report.order_side.unwrap())
                .quantity(report.quantity)
                .price(report.price.unwrap())
                .time_in_force(TimeInForce::Day)
                .build();
            order
                .apply(TestOrderEventStubs::submitted(&order, account))
                .unwrap();
            (order, None)
        };
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let mut cache = Cache::default();

        if scope.verified.manifest.family == InstrumentFamily::Future {
            let future = replay_future(instrument);
            cache
                .add_instrument(InstrumentAny::FuturesContract(future))
                .unwrap();
        } else if scope.verified.manifest.family == InstrumentFamily::Option {
            cache
                .add_instrument(InstrumentAny::OptionContract(replay_option(instrument)))
                .unwrap();
        } else {
            let bond = Bond::new(
                instrument,
                instrument.symbol,
                1.into(),
                100.into(),
                2.into(),
                2.into(),
                2,
                &scope.book,
            )
            .unwrap();
            cache.add_bond_definition(bond, &scope.book).unwrap();
        }
        let total = Money::from("4000 RUB");
        let state = AccountState::new(
            account,
            scope.account_type(),
            vec![AccountBalance::new_checked(total, total, Money::zero(Currency::RUB())).unwrap()],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(Currency::RUB()),
        );
        cache.add_account(AccountAny::from(state)).unwrap();
        cache.add_client_account(client, account);
        cache
            .add_order(order.clone(), None, Some(client), false)
            .unwrap();

        if expected.is_some() {
            cache.set_strategy_oms_type(order.strategy_id(), OmsType::Netting);
            let journal = crate::order_journal::OrderJournal::reopen(path, "account").unwrap();
            verify_class_reductions(&cache, &journal, order.trader_id(), client, account).unwrap();
            verify_class_working_orders(
                &cache,
                order.trader_id(),
                client,
                account,
                std::slice::from_ref(&report),
                facts,
                Some(&journal),
            )
            .unwrap();
            assert_eq!(cache.order(&id).unwrap().status(), OrderStatus::Initialized);
        }
        let cache = Rc::new(RefCell::new(cache));
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".to_owned(),
                token: "test-token".to_owned().into(),
                journal_path: path.to_owned(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![scope.verified.clone()],
            },
            terms: vec![
                scope
                    .book
                    .resolve(instrument, 11.into(), 11.into())
                    .unwrap()
                    .clone(),
            ],
            max_age_ns: 100,
        };
        let adapter = ClassExecutionClient::new(
            client,
            order.trader_id(),
            CacheView::new(cache.clone()),
            clock.clone(),
            ClassMode::Sandbox(&config),
        )
        .unwrap();
        let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
        engine.register_client(Box::new(adapter)).unwrap();
        let signed_qty = if report.order_side.unwrap() == OrderSide::Buy {
            Decimal::ONE
        } else {
            Decimal::from(-2)
        };

        if expected.is_some() {
            let mut conflict = report.clone();
            conflict.venue_order_id = VenueOrderId::from("unrelated");
            assert!(
                engine
                    .recover_retained_order_acceptance(client, &[conflict], facts)
                    .is_err()
            );
            assert_eq!(cache.borrow().order(&id).unwrap().events_ref().len(), 1);
        }
        let reports = [report];

        for _ in 0..2 {
            engine
                .recover_retained_order_acceptance(client, &reports, facts)
                .unwrap();
            engine
                .recover_retained_execution_source(client, facts.to_vec())
                .unwrap();
            engine
                .recover_retained_order_terminal(client, &reports)
                .unwrap();
            let cache = cache.borrow();
            let native = cache.order(&id).unwrap();
            if let Some(event) = expected {
                assert_eq!(native.events_ref()[1], OrderEventAny::Submitted(event));
            }
            assert_eq!(native.status(), OrderStatus::PartiallyFilled);
            assert_eq!(native.leaves_qty().as_decimal(), Decimal::from(2));
            assert_eq!(native.trade_ids().len(), facts.len());
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
            let sender = EventSender::from(tx);
            assert!(
                recover_submission(
                    &cache,
                    native.trader_id(),
                    client,
                    account,
                    &reports[0],
                    facts.to_vec(),
                    &sender
                )
                .unwrap()
            );
            assert!(rx.try_recv().is_err());
            let position = cache.position(cache.position_id(&id).unwrap()).unwrap();
            assert_eq!(position.signed_qty, signed_qty);
            assert_eq!(position.events.len(), facts.len());
            assert!(
                position
                    .events
                    .iter()
                    .all(|event| event.commission.is_none())
            );
        }

        let working = cache.borrow().order(&id).unwrap().clone();
        let mut canceled = reports;
        canceled[0].order_status = OrderStatus::Canceled;
        canceled[0].ts_last = 20.into();
        canceled[0].ts_init = 20.into();
        assert!(
            engine
                .recover_retained_order_terminal(client, &canceled)
                .is_err()
        );
        let fee = Money::from("1 RUB");
        let mut settled = facts.to_vec();
        for fact in &mut settled {
            fact.commission = FillCommission::Final(fee);
            fact.ts_init = 20.into();
        }

        for _ in 0..2 {
            engine
                .recover_retained_order_acceptance(client, &canceled, &settled)
                .unwrap();
            engine
                .recover_retained_execution_source(client, settled.clone())
                .unwrap();
            engine
                .recover_retained_order_terminal(client, &canceled)
                .unwrap();
            engine.verify_recovered_execution_facts().unwrap();
            let cache = cache.borrow();
            assert_eq!(cache.order(&id).unwrap().status(), OrderStatus::Canceled);
            let position = cache.position(cache.position_id(&id).unwrap()).unwrap();
            assert_eq!(position.signed_qty, signed_qty);
            assert_eq!(position.events.len(), facts.len());
            assert!(
                position
                    .events
                    .iter()
                    .all(|event| event.commission == Some(fee))
            );
            let original = cache
                .order(&id)
                .unwrap()
                .events()
                .into_iter()
                .find_map(|event| match event {
                    OrderEventAny::Filled(fill) => Some(fill.clone()),
                    _ => None,
                })
                .unwrap();
            crate::recovery::match_fill_with_cache(
                &cache,
                &original,
                &settled[0].clone().into_final_report().unwrap(),
            )
            .unwrap();
            assert_eq!(
                cache
                    .account(&account)
                    .unwrap()
                    .balance(None)
                    .unwrap()
                    .total,
                total
            );
        }

        if signed_qty < Decimal::ZERO {
            let mut cache = cache.borrow_mut();
            let target = *cache.position_id(&id).unwrap();
            let strategy = order.strategy_id();
            let trader = order.trader_id();
            let cover = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(instrument)
                .client_order_id(ClientOrderId::from("cover"))
                .side(OrderSide::Buy)
                .quantity(Quantity::from(2))
                .price(Price::from("98.00"))
                .time_in_force(TimeInForce::Day)
                .reduce_only(true)
                .build();
            cache
                .add_order(cover.clone(), Some(target), Some(client), false)
                .unwrap();
            let mut cmd = SubmitOrder::new(
                trader,
                Some(client),
                strategy,
                instrument,
                cover.client_order_id(),
                cover.init_event().clone(),
                None,
                Some(target),
                None,
                UUID4::new(),
                21.into(),
                None,
                None,
            );
            let entry = resolve_class_target(&mut cmd, &cover, &cache, client, account, &[])
                .unwrap()
                .unwrap();
            assert_eq!(entry.client_order_id(), id);
            verify_class_entry(&entry, &canceled).unwrap();
            let terms = scope
                .book
                .resolve(instrument, 22.into(), 22.into())
                .unwrap();
            let mut intent =
                PreparedOrder::from_command("account", &cmd, &scope.verified, terms, 22.into(), 20)
                    .unwrap();
            intent.reduction = Some((strategy, target));
            assert!(intent.validate().is_err());
            intent.short_strategy = Some(strategy);
            intent.validate().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("cover.jsonl");
            let mut journal = crate::order_journal::OrderJournal::create(&path, "account").unwrap();
            journal.admit_submit(intent).unwrap();
            drop(journal);
            let journal = crate::order_journal::OrderJournal::reopen(&path, "account").unwrap();
            verify_class_reductions(&cache, &journal, trader, client, account).unwrap();
            assert!(
                verify_class_reductions(&cache, &journal, trader, ClientId::from("OTHER"), account)
                    .is_err()
            );
        }
        working
    }

    fn verify_partial_publication(
        journal: &crate::order_journal::OrderJournal,
        scope: &ClassScope,
        order: &PreparedOrder,
        partial: &crate::orders::BrokerOrderObservation,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            events::OrderFilled,
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::Price,
        };

        let id = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let request = order.request_id();
        let report = reports::order_report(account, order, partial).unwrap();
        let mut cached = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(order.instrument())
            .client_order_id(order.client_order_id())
            .side(report.order_side.unwrap())
            .quantity(report.quantity)
            .price(report.price.unwrap())
            .time_in_force(TimeInForce::Day)
            .build();
        cached
            .apply(TestOrderEventStubs::submitted(&cached, account))
            .unwrap();
        let submitted = cached.clone();
        cached
            .apply(TestOrderEventStubs::accepted(
                &cached,
                account,
                report.venue_order_id,
            ))
            .unwrap();

        if partial.lots_executed == 1 {
            let facts = journal
                .class_execution_facts(request, &scope.verified, &scope.book)
                .unwrap();
            let verify = |native: &OrderAny, facts: &[ExecutionFillFact], restart: bool| {
                let mut cache = Cache::default();
                cache
                    .add_order(native.clone(), None, Some(id), false)
                    .unwrap();
                verify_class_working_orders(
                    &cache,
                    native.trader_id(),
                    id,
                    account,
                    std::slice::from_ref(&report),
                    facts,
                    restart.then_some(journal),
                )
            };
            assert!(verify(&cached, &[], true).is_err());
            verify(&cached, &facts, true).unwrap();
            assert!(verify(&cached, &facts, false).is_err());
            let fact = &facts[0];
            let mut applied = cached.clone();
            let fill = OrderFilled::new(
                cached.trader_id(),
                cached.strategy_id(),
                cached.instrument_id(),
                cached.client_order_id(),
                fact.venue_order_id,
                account,
                fact.trade_id,
                cached.order_side(),
                cached.order_type(),
                fact.last_qty,
                fact.last_px,
                Currency::RUB(),
                fact.liquidity_side,
                UUID4::new(),
                fact.ts_event,
                fact.ts_init,
                true,
                None,
                None,
                None,
                None,
            );
            applied.apply(OrderEventAny::Filled(fill)).unwrap();
            verify(&applied, &facts, true).unwrap();
            verify(&applied, &facts, false).unwrap();
            let mut changed = facts;
            changed[0].last_px = Price::from("98.00");
            assert!(verify(&applied, &changed, true).is_err());
        }
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);

        let mut wrong = report.clone();
        wrong.instrument_id = InstrumentId::from("UNRELATED.MOEX");
        assert!(
            ClassPublication::Query(request, Box::new(submitted.clone()))
                .publish_partial(journal, scope, id, wrong, &sender)
                .is_err()
        );
        assert!(rx.try_recv().is_err());

        for source in [
            ClassPublication::Submit(request, Decimal::ZERO),
            ClassPublication::Query(request, Box::new(submitted)),
            ClassPublication::Query(request, Box::new(cached.clone())),
            ClassPublication::Existing(request),
        ] {
            source
                .publish_partial(journal, scope, id, report.clone(), &sender)
                .unwrap();

            if matches!(source, ClassPublication::Submit(..))
                || matches!(&source, ClassPublication::Query(_, order) if order.status() == OrderStatus::Submitted)
            {
                assert!(matches!(
                    rx.try_recv().unwrap(),
                    ExecutionEvent::Report(ExecutionReport::Order(_))
                ));
            }

            if partial.lots_executed == 1 {
                let ExecutionEvent::Report(ExecutionReport::Facts(batch)) = rx.try_recv().unwrap()
                else {
                    panic!("expected exact partial execution");
                };
                assert_eq!(batch.facts.len(), 1);
                assert_eq!(batch.facts[0].last_qty, report.filled_qty);
            }
            assert!(rx.try_recv().is_err());
        }
    }

    #[rstest::rstest]
    #[case::bond(InstrumentFamily::Bond, 1, "1000", 3006, "3007.503")]
    #[case::currency(InstrumentFamily::Currency, 10, "1", 30, "30.015")]
    #[case::future(InstrumentFamily::Future, 1, "100", 30000, "765")]
    #[case::option(InstrumentFamily::Option, 1, "100", 300, "300.15")]
    fn sandbox_class_sizes_the_full_order_and_reconciles_native_units(
        #[case] family: InstrumentFamily,
        #[case] lot: u32,
        #[case] wire_price: &str,
        #[case] payment: i64,
        #[case] expected_requirement: &str,
    ) {
        use nautilus_model::types::Quantity;

        use crate::orders::{BrokerOrderObservation, tests::bond_fixture};

        let (mut verified, mut terms) = bond_fixture();
        verified.manifest.family = family;
        verified.manifest.mapping.lot_size = lot;
        terms.money.lot_size = Decimal::from(lot);
        terms.money.quotation = match family {
            InstrumentFamily::Currency => QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(100),
            },
            InstrumentFamily::Future => QuoteConvention::Points {
                tick_value: Decimal::ONE,
            },
            InstrumentFamily::Option => QuoteConvention::CurrencyPerUnit,
            InstrumentFamily::Bond => terms.money.quotation,
            _ => unreachable!(),
        };
        let request = UUID4::new();
        let size = 3 * lot;
        let order = PreparedOrder::prepare(
            "account",
            request,
            ClientOrderId::from("multi"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitIoc,
            Decimal::from(size),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        let future = family == InstrumentFamily::Future;
        let margin = future.then_some(Decimal::from(250));
        assert_eq!(
            class_cash_requirement(&order, &verified, &terms, margin).unwrap(),
            expected_requirement.parse::<Decimal>().unwrap()
        );

        if future {
            assert!(class_cash_requirement(&order, &verified, &terms, None).is_err());
        }
        let observation = BrokerOrderObservation::decode(
            &order,
            json!({
                "orderId":"venue", "orderRequestId":request.to_string(), "instrumentUid":"uid",
                "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
                "lotsRequested":"3", "lotsExecuted":"3", "direction":"ORDER_DIRECTION_BUY",
                "orderType":"ORDER_TYPE_LIMIT", "executedCommission":{"currency":"rub","units":"0"}
            }),
            20.into(),
        )
        .unwrap();
        let operation = json!({
            "id":"venue", "brokerAccountId":"account", "instrumentUid":"uid", "positionUid":"pos",
            "state":"OPERATION_STATE_EXECUTED", "type":"OPERATION_TYPE_BUY",
            "quantity":size.to_string(), "quantityDone":size.to_string(),
            "commission":{"currency":"rub","units":"0"}, "payment":{"currency":"rub","units":(-payment).to_string()},
            "accruedInt":{"currency":"rub","units":if family == InstrumentFamily::Bond {"6"} else {"0"}},
            "tradesInfo":{"trades":[{
                "num":"A", "quantity":size.to_string(),"date":"1970-01-01T00:00:00.000000012Z",
                "price":{"currency":if future {"pt."} else {"rub"},"units":wire_price}
            }]}
        });
        let settlement = reports::sandbox_settlement(
            AccountId::from("TBANK_SANDBOX-account"),
            &order,
            &observation,
            &verified,
            &terms,
            operation,
            None,
        )
        .unwrap();
        assert_eq!(settlement.cash_principal.is_some(), !future);
        assert_eq!(settlement.fills.len(), 1);
        assert_eq!(settlement.fills[0].last_qty, Quantity::from(size));
        assert_eq!(settlement.fills[0].last_px.as_decimal(), Decimal::from(100));
    }

    #[rstest::rstest]
    fn concurrent_delivery_orders_use_each_contract_quote_nominal(
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
        #[values(OrderSide::Buy, OrderSide::Sell)] peer_side: OrderSide,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::Money,
        };

        use crate::{
            order_journal::OrderJournal,
            orders::{BrokerOrderObservation, BrokerOrderStatus},
        };
        let mut items = Vec::new();
        let mut terms = Vec::new();
        let mut orders = Vec::new();

        for (symbol, code, lots, nominal, price) in [
            ("GLDRUB_TOM-CETS.MOEX", "xau", 1_u32, 1_i64, 9000_i64),
            ("KZTRUB_TOM-CETS.MOEX", "kzt", 10000, 100, 20),
        ] {
            let (mut item, mut dated) = crate::orders::tests::fixture();
            item.manifest.family = InstrumentFamily::Currency;
            item.manifest.mapping.instrument = InstrumentId::from(symbol);
            item.manifest.mapping.uid = code.into();
            item.manifest.mapping.lot_size = lots;
            item.manifest.position_uid = format!("pos-{code}");
            item.source = json!({"instrument":{"currency":"rub","nominal":{"currency":code,"units":nominal.to_string()}}});
            item.terms_id = code.into();
            dated.id = item.terms_id.clone();
            dated.instrument = item.manifest.mapping.instrument;
            dated.money.lot_size = Decimal::from(lots);
            dated.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(nominal),
            };
            orders.push(
                PreparedOrder::prepare(
                    "account",
                    UUID4::new(),
                    ClientOrderId::from(code),
                    &item,
                    &dated,
                    if code == "xau" { side } else { peer_side },
                    OrderInstruction::LimitDay,
                    Decimal::from(lots),
                    Some(Decimal::from(price)),
                    11.into(),
                    5,
                )
                .unwrap(),
            );
            terms.push(dated);
            items.push(item);
        }
        let dir = tempfile::tempdir().unwrap();
        let mut journal =
            OrderJournal::create(&dir.path().join("orders.jsonl"), "account").unwrap();
        crate::recovery::tests::retain_cash_baseline(&mut journal);
        journal.admit_submit(orders[1].clone()).unwrap();
        journal
            .observe(BrokerOrderObservation {
                request_id: orders[1].request_id(),
                venue_order_id: "venue".into(),
                status: BrokerOrderStatus::New,
                lots_requested: 1,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 13.into(),
                order_date: Some(12.into()),
            })
            .unwrap();
        let scope = ClassScope {
            verified: items[0].clone(),
            listings: items.clone().into(),
            max_short_lots: None,
            asset_wallet: Some(Currency::from("XAU")),
            book: Arc::new(TermsBook::new(terms.clone()).unwrap()),
            max_age_ns: 20,
            max_pages: 1,
        };
        drop(journal);
        let journal = OrderJournal::reopen(&dir.path().join("orders.jsonl"), "account").unwrap();
        let account = AccountId::from("TBANK_SANDBOX-account");
        let report = reports::order_report(
            account,
            &orders[1],
            journal.latest(orders[1].request_id()).unwrap(),
        )
        .unwrap();
        let mut peer = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(orders[1].instrument())
            .client_order_id(orders[1].client_order_id())
            .side(peer_side)
            .quantity(report.quantity)
            .price(report.price.unwrap())
            .time_in_force(TimeInForce::Day)
            .build();
        peer.apply(TestOrderEventStubs::submitted(&peer, account))
            .unwrap();
        peer.apply(TestOrderEventStubs::accepted(
            &peer,
            account,
            report.venue_order_id,
        ))
        .unwrap();
        let verify = |selected: Option<&ClassScope>, row: OrderStatusReport, holdings| {
            verify_class_peers(
                &journal,
                peer.trader_id(),
                &orders[0],
                std::slice::from_ref(&peer),
                &[],
                (&[row], &[]),
                holdings,
                selected,
            )
        };
        verify(Some(&scope), report.clone(), Decimal::ONE).unwrap();
        assert!(verify(None, report.clone(), Decimal::ONE).is_err());
        let mut wrong = scope.clone();
        Arc::make_mut(&mut wrong.listings)[1].manifest.mapping.uid = "other".into();
        assert!(verify(Some(&wrong), report.clone(), Decimal::ONE).is_err());
        assert_eq!(
            verify(Some(&scope), report.clone(), Decimal::ZERO).is_ok(),
            side == OrderSide::Buy
        );
        let mut mismatch = report;
        mismatch.instrument_id = orders[0].instrument();
        assert!(verify(Some(&scope), mismatch, Decimal::ONE).is_err());

        let check = |free: Decimal, delivery_scope| {
            let rub = |v| Money::from_decimal_exact(v, Currency::RUB()).unwrap();
            let held = if peer_side == OrderSide::Sell {
                Decimal::ONE
            } else {
                Decimal::from(2000)
            };
            let balances = [AccountBalance::new(rub(free + held), rub(held), rub(free))];
            let funding = ClassFunding {
                delivery_scope,
                max_short_lots: None,
                balances: &balances,
                holdings: Decimal::ZERO,
                working_surcharge: Decimal::ZERO,
                futures_surcharge: Decimal::ZERO,
                margin_per_lot: None,
            };
            verify_group_cash(&journal, None, &orders[0], &items[0], &terms[0], &funding)
        };
        let free = match (side, peer_side) {
            (OrderSide::Buy, OrderSide::Buy) => Decimal::new(90055, 1),
            (OrderSide::Buy, _) => Decimal::new(90045, 1),
            (OrderSide::Sell, _) => Decimal::new(55, 1),
        };
        check(free, Some(&scope)).unwrap();
        assert!(check(free - Decimal::new(1, 9), Some(&scope)).is_err());
        assert!(check(free, None).is_err());

        if side == OrderSide::Sell {
            return;
        }
        let mut journal = journal;
        let target = orders[0].request_id();
        journal.admit_submit(orders[0].clone()).unwrap();
        journal
            .observe(BrokerOrderObservation {
                request_id: target,
                venue_order_id: "gold".into(),
                status: BrokerOrderStatus::New,
                lots_requested: 1,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 14.into(),
                order_date: Some(12.into()),
            })
            .unwrap();
        let revised = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            orders[0].client_order_id(),
            &items[0],
            &terms[0],
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::ONE,
            Some(Decimal::from(8900)),
            15.into(),
            5,
        )
        .unwrap();
        let mut single = scope.clone();
        single.listings = Arc::default();
        assert!(amendment::verify_replacement_group(&journal, target, &revised, &single).is_err());
        let other = scope.select(orders[1].instrument()).unwrap();
        assert!(amendment::verify_replacement_group(&journal, target, &revised, &other).is_err());
        assert!(amendment::verify_replacement_group(&journal, target, &revised, &wrong).is_err());
        amendment::verify_replacement_group(&journal, target, &revised, &scope).unwrap();
        journal
            .admit_class_replace(target, revised.clone())
            .unwrap();
        drop(journal);
        let reopened = OrderJournal::reopen(&dir.path().join("orders.jsonl"), "account").unwrap();
        assert!(reopened.pending().contains(&orders[1].request_id()));
        assert!(reopened.order(revised.request_id()).is_some());
    }

    pub(super) fn delivery_listing(
        symbol: &str,
        code: &str,
        lots: u32,
    ) -> (crate::provider::VerifiedInstrument, DatedTerms) {
        let (mut item, mut dated) = crate::orders::tests::fixture();
        item.manifest.family = InstrumentFamily::Currency;
        item.manifest.mapping.instrument = InstrumentId::from(symbol);
        item.manifest.mapping.uid = code.into();
        item.manifest.mapping.lot_size = lots;
        item.manifest.position_uid = format!("position-{code}");
        item.source =
            json!({"instrument":{"currency":"rub","nominal":{"currency":code,"units":"1"}}});
        item.terms_id = code.into();
        dated.id = item.terms_id.clone();
        dated.instrument = item.manifest.mapping.instrument;
        dated.money.lot_size = Decimal::from(lots);
        dated.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
            quote_nominal: Decimal::ONE,
        };
        (item, dated)
    }

    #[tokio::test]
    async fn production_delivery_factory_requires_complete_scope_and_disables_orders() {
        use nautilus_common::{clock::VirtualClock, factories::ExecutionClientFactory};
        use nautilus_model::enums::TimeInForce;

        use crate::execution_client::{
            TBankProductionExecutionConfig, TBankProductionExecutionFactory,
            TBankReconciliationConfig,
        };
        let dir = tempfile::tempdir().unwrap();
        let (gold, gold_terms) = delivery_listing("GLDRUB_TOM-CETS.MOEX", "xau", 1);
        let (yuan, yuan_terms) = delivery_listing("CNYRUB_TOM-CETS.MOEX", "cny", 1000);
        let first = gold.manifest.mapping.instrument;
        let second = yuan.manifest.mapping.instrument;
        let mut config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: dir.path().join("production.jsonl"),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![gold, yuan],
            },
            terms: vec![gold_terms, yuan_terms],
            max_age_ns: 100,
            instrument: first,
            additional_instruments: vec![second],
        };
        config.create_journal().unwrap();
        let trader = TraderId::from("TESTER-001");
        let cache = || CacheView::new(Rc::new(RefCell::new(Cache::default())));
        let clock = || Rc::new(RefCell::new(VirtualClock::new()));
        let create = |config: &TBankProductionExecutionConfig| {
            TBankProductionExecutionFactory.create(trader, "TBANK", config, cache(), clock())
        };
        let client = create(&config).unwrap();
        assert_eq!(
            client.account_id(),
            Environment::Production.account_id("account").unwrap()
        );

        for id in [first, second] {
            assert!(client.provides_bulk_position_coverage(id));
            assert!(!client.supports_deferred_cash_fill(id));
        }
        drop(client);
        let client = ClassExecutionClient::new(
            ClientId::from("TBANK"),
            trader,
            cache(),
            clock(),
            ClassMode::ProductionDelivery(&config),
        )
        .unwrap();
        assert!(
            client
                .submit_commands(Vec::new(), false)
                .unwrap_err()
                .to_string()
                .contains("read-only")
        );
        drop(client);
        let (mut profile, _, _) = crate::production_risk::tests::setup();
        profile.broker_account = "account".into();
        let limit = profile.limits.into_values().next().unwrap();
        profile.limits = [(first, limit.clone()), (second, limit)].into();
        let exposure = crate::production_risk::CashExposureLimits {
            max_purchase_rub_nanos: 100,
            max_gross_exposure_rub_nanos: 200,
        };
        let implicit = config
            .clone()
            .with_risk_and_exposure(profile.clone(), Some(exposure));
        assert!(
            TBankProductionExecutionFactory
                .create(trader, "TBANK", implicit.as_ref(), cache(), clock())
                .is_err()
        );
        assert!(
            config
                .clone()
                .with_delivery_limits(profile.clone(), exposure, false, false)
                .is_err()
        );

        for fok in [false, true] {
            let policy = config
                .clone()
                .with_delivery_limits(profile.clone(), exposure, fok, true)
                .unwrap();
            let limits =
                TBankProductionExecutionFactory::cash_order_limits(policy.as_ref(), second)
                    .unwrap()
                    .unwrap();
            assert_eq!(limits.lot_size, 1000);
            assert!(!limits.time_in_force.contains(&TimeInForce::Day));
            assert!(limits.time_in_force.contains(&TimeInForce::Ioc));
            assert_eq!(limits.time_in_force.contains(&TimeInForce::Fok), fok);
            let client = TBankProductionExecutionFactory
                .create(trader, "TBANK", policy.as_ref(), cache(), clock())
                .unwrap();
            assert!(client.supports_deferred_cash_fill(second));
        }
        let policy = config.clone().with_delivery_fok(profile, exposure).unwrap();
        let enabled = TBankProductionExecutionFactory
            .create(trader, "TBANK", policy.as_ref(), cache(), clock())
            .unwrap();

        for id in [first, second] {
            assert!(enabled.supports_deferred_cash_fill(id));
        }
        drop(enabled);
        config.additional_instruments.clear();
        assert!(create(&config).is_err());
        config.additional_instruments.push(second);
        config.reconciliation.instruments[1].manifest.family = InstrumentFamily::Share;
        assert!(create(&config).is_err());
        config.reconciliation.instruments[1].manifest.family = InstrumentFamily::Currency;
        config.reconciliation.journal_path = dir.path().join("sandbox.jsonl");
        crate::order_journal::OrderJournal::create(&config.reconciliation.journal_path, "account")
            .unwrap();
        assert!(create(&config).is_err());
    }

    #[tokio::test]
    async fn delivery_basket_routes_each_wallet_and_replays_shared_trade_numbers() {
        use nautilus_common::clock::VirtualClock;
        use nautilus_model::enums::OrderType;

        use crate::{
            execution_client::TBankReconciliationConfig, order_journal::OrderJournal,
            orders::BrokerOrderObservation,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("delivery.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let mut instruments = Vec::new();
        let mut terms = Vec::new();
        let mut operations = Vec::new();
        let mut settlements = Vec::new();
        let mut orders = std::collections::HashMap::new();

        for (symbol, code, lots) in [
            ("GLDRUB_TOM-CETS.MOEX", "xau", 1_u32),
            ("CNYRUB_TOM-CETS.MOEX", "cny", 1000),
        ] {
            let (item, dated) = delivery_listing(symbol, code, lots);
            let request = UUID4::new();
            let order = PreparedOrder::prepare(
                "account",
                request,
                ClientOrderId::from(code),
                &item,
                &dated,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::from(lots),
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap();
            let obs = BrokerOrderObservation::decode(&order, json!({
                "orderId":code, "orderRequestId":request.to_string(),"instrumentUid":code,
                "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL","lotsRequested":"1",
                "lotsExecuted":"1","direction":"ORDER_DIRECTION_BUY","orderType":"ORDER_TYPE_LIMIT",
                "executedCommission":{"currency":"rub","units":"0"}
            }),20.into()).unwrap();
            orders.insert(
                code.to_owned(),
                crate::history_recovery::HistoricalSpotOrder {
                    venue_order_id: VenueOrderId::from(code),
                    request_id: request.to_string(),
                    order_type: OrderType::Limit,
                    placed_at: 12.into(),
                },
            );
            journal.admit_submit(order).unwrap();
            journal.observe(obs).unwrap();
            let row = json!({
                "id":code,"brokerAccountId":"account","instrumentUid":code,"positionUid":item.manifest.position_uid,
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BUY",
                "quantity":lots.to_string(),"quantityDone":lots.to_string(),"quantityRest":"0",
                "commission":{"currency":"rub","units":"0"},"payment":{"currency":"rub","units":(-100*i64::from(lots)).to_string()},
                "tradesInfo":{"trades":[{"num":"42","quantity":lots.to_string(),
                    "date":"1970-01-01T00:00:00.000000013Z","price":{"currency":"rub","units":"100"}}]}
            });
            settlements.push((
                request,
                reports::SandboxSettlementEvidence::new(&item, &dated, row.clone(), None).unwrap(),
            ));
            operations.push(row);
            instruments.push(item);
            terms.push(dated);
        }
        assert!(
            journal
                .settled_delivery_facts(&orders, &instruments)
                .is_err()
        );
        journal.retain_sandbox_settlements(settlements).unwrap();
        assert_eq!(
            journal
                .settled_delivery_facts(&orders, &instruments)
                .unwrap()
                .len(),
            2
        );
        assert!(
            journal
                .settled_delivery_facts(&orders, &instruments[..1])
                .is_err()
        );
        orders.get_mut("xau").unwrap().request_id = UUID4::new().to_string();
        assert!(
            journal
                .settled_delivery_facts(&orders, &instruments)
                .is_err()
        );
        drop(journal);
        let mut config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: path,
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments,
            },
            terms,
            max_age_ns: 100,
        };
        let client_id = ClientId::from("TBANK");
        let before = std::fs::read(&config.reconciliation.journal_path).unwrap();
        assert!(
            config
                .refresh_delivery_state(client_id)
                .await
                .unwrap_err()
                .to_string()
                .contains("missing sandbox delivery opening history")
        );
        assert!(
            config
                .reconcile_opening_fills()
                .await
                .unwrap_err()
                .to_string()
                .contains("without local orders")
        );
        assert_eq!(
            std::fs::read(&config.reconciliation.journal_path).unwrap(),
            before
        );
        let fills = config.replay_settled_fills(operations.clone()).unwrap();
        assert_eq!(fills.len(), 2);
        assert_ne!(fills[0].instrument_id, fills[1].instrument_id);
        assert_eq!(fills[0].trade_id, fills[1].trade_id);
        let create = |config: &TBankSandboxExecutionConfig| {
            ClassExecutionClient::new(
                ClientId::from("TBANK"),
                TraderId::from("TESTER-001"),
                CacheView::new(Rc::new(RefCell::new(Cache::default()))),
                Rc::new(RefCell::new(VirtualClock::new())),
                ClassMode::Sandbox(config),
            )
        };
        let client = create(&config).unwrap();
        assert!(config.refresh_delivery_state(client_id).await.is_err());
        assert!(config.reconcile_opening_fills().await.is_err());
        let second = config.reconciliation.instruments[1]
            .manifest
            .mapping
            .instrument;
        assert!(client.supports_deferred_cash_fill(second));
        assert!(client.provides_bulk_position_coverage(second));
        assert_eq!(
            client.scope.select(second).unwrap().asset_wallet,
            Some(Currency::from("CNY"))
        );
        let outside = InstrumentId::from("OTHER.MOEX");
        assert!(!client.supports_deferred_cash_fill(outside));
        assert!(client.scope.select(outside).is_err());
        drop(client);
        config.reconciliation.instruments.reverse();
        assert_eq!(
            config
                .replay_settled_fills(operations.clone())
                .unwrap()
                .len(),
            2
        );
        config.reconciliation.instruments[1].source["instrument"]["nominal"]["currency"] =
            json!("cny");
        assert!(create(&config).is_err());
        assert!(config.replay_settled_fills(operations.clone()).is_err());
        config.reconciliation.instruments.pop();
        assert!(create(&config).is_err());
        assert!(
            config
                .refresh_delivery_state(client_id)
                .await
                .unwrap_err()
                .to_string()
                .contains("outside sandbox execution scope")
        );
        assert_eq!(
            std::fs::read(&config.reconciliation.journal_path).unwrap(),
            before
        );
        assert!(config.replay_settled_fills(operations).is_err());
    }

    #[tokio::test]
    async fn class_retained_facts_require_a_consistent_journal_after_restart() {
        use nautilus_common::clock::VirtualClock;

        use crate::{
            execution_client::TBankReconciliationConfig,
            order_journal::OrderJournal,
            orders::{BrokerOrderObservation, BrokerOrderStatus, tests::bond_fixture},
        };

        let (verified, terms) = bond_fixture();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("class-conflict.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let request_id = UUID4::new();
        let order = PreparedOrder::prepare(
            "account",
            request_id,
            ClientOrderId::from("partial"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(2),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        journal.admit_submit(order).unwrap();
        let mut observation = BrokerOrderObservation {
            request_id,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: 2,
            lots_executed: 1,
            actual_commission: None,
            stages: vec![],
            observed_at: 14.into(),
            order_date: Some(12.into()),
        };
        journal.observe(observation.clone()).unwrap();
        observation.status = BrokerOrderStatus::New;
        observation.lots_executed = 0;
        observation.observed_at = 15.into();
        assert!(journal.observe(observation).is_err());
        assert!(journal.execution_conflict().is_some());
        drop(journal);

        let cache = Rc::new(RefCell::new(Cache::default()));
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".to_owned(),
                token: "test-token".to_owned().into(),
                journal_path: path,
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified],
            },
            terms: vec![terms],
            max_age_ns: 100,
        };
        let client = ClassExecutionClient::new(
            ClientId::from("TBANK"),
            TraderId::from("TESTER-001"),
            CacheView::new(cache.clone()),
            Rc::new(RefCell::new(VirtualClock::new())),
            ClassMode::Sandbox(&config),
        )
        .unwrap();
        let expected = client
            .generate_retained_execution_recovery()
            .await
            .unwrap_err();
        assert!(expected.to_string().contains("retained execution conflict"));
        let error = client
            .generate_retained_execution_facts()
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), expected.to_string());
        assert!(
            client
                .owner()
                .unwrap()
                .lock()
                .await
                .journal()
                .execution_conflict()
                .is_some()
        );
    }

    #[tokio::test]
    async fn lifecycle_read_allows_one_command_and_cancellation_releases_lane() {
        let commands = Arc::default();
        let owner = Arc::new(tokio::sync::Mutex::new(()));
        let reading = owner.lock().await;
        let command = reserve_command(&commands).unwrap();
        let broker = Arc::clone(&owner);

        let pending = tokio::spawn(async move {
            let _command = command;
            let _owner = broker.lock().await;
        });
        tokio::task::yield_now().await;
        assert!(reserve_command(&commands).is_err());
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        drop(reading);
        assert!(reserve_command(&commands).is_ok());
    }
}

//! Journaled T-Bank order RPCs for sandbox and scoped production execution.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::Arc,
};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_common::{
    clients::ClientConnectionIssue,
    messages::execution::{
        GenerateOrderStatusReport, GenerateOrderStatusReports, ModifyOrder, SubmitOrder,
    },
};
use nautilus_core::{
    UUID4, UnixNanos, datetime::try_datetime_to_unix_nanos, string::secret::SecretString,
    time::get_atomic_clock_realtime,
};
use nautilus_live::task::TaskGroup;
use nautilus_model::{
    accounts::AccountAny,
    enums::{OrderSide, OrderType},
    events::{AccountState, OrderSubmitted},
    financial::{DatedTerms, FinancialProjection, FinancialReceipt, TermsBook},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, StrategyId, TraderId,
        VenueOrderId,
    },
    orders::OrderAny,
    reports::{
        ExecutionFeeCorrectionDraft, ExecutionFillFact, FillReport, OrderStatusReport,
        PositionStatusReport,
    },
    types::{AccountBalance, Currency, Money},
};
use serde::Deserialize;

use crate::{
    execution_client::{ContractTriggers, DeliveryPolicy},
    order_journal::{FinancialSource, OrderJournal},
    orders::{BrokerFillStage, BrokerOrderObservation, PreparedOrder},
    production_bonds::{BondReferences, BondSaleQuote},
    production_cash::ProductionOrderPreview,
    production_risk::{DerivativeAdmission, DerivativeFunding, PurchaseBudget, PurchaseCost},
    tbank::{Environment, OrderRequest, OrderSlot, TBankClient},
};

pub(crate) struct ActiveCashSnapshot {
    pub(crate) history: crate::history_recovery::ReconciledSpotHistory,
    pub(crate) inventory: crate::accounts::AccountObservation,
    pub(crate) balance: AccountBalance,
}

impl ActiveCashSnapshot {
    fn reconcile(
        journal: &OrderJournal,
        active: &HashSet<VenueOrderId>,
        facts: &[ExecutionFillFact],
        history: crate::history_recovery::ReconciledSpotHistory,
        inventory: crate::accounts::AccountObservation,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            journal.active_execution_venues()? == *active,
            "working venues changed during active cash refresh"
        );
        anyhow::ensure!(
            inventory.account == journal.account(),
            "active cash account mismatch"
        );
        journal
            .rest_spot_baseline()
            .context("missing opening cash history")?
            .verify_retained_extension(&history, facts, active)?;
        inventory.verify_positions(&history.positions)?;
        let balance = inventory.recovery_cash_balance(history.cash_nanos)?;
        Ok(Self {
            history,
            inventory,
            balance,
        })
    }
}

// A spot replay may share the opening account and order observations with
// a withdrawal check. Its two operations reads must remain inside that window.
struct SpotHistoryStart<'a> {
    opened_at: UnixNanos,
    active: &'a HashSet<String>,
    before: &'a crate::accounts::AccountObservation,
    max_age_ns: u64,
}

fn verify_spot_interval(
    before: &crate::accounts::AccountObservation,
    through: UnixNanos,
    after: &crate::accounts::AccountObservation,
    at: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        before.portfolio_window.received_at <= through
            && through <= after.positions_window.started_at,
        "spot operations cutoff outside account observations"
    );
    before.verify_convergence(after, at, max_age_ns, max_age_ns)
}

// Only the standalone command API starts with a bare manifest. The native
// execution client has already verified the full reference at startup.
pub(crate) enum CashReference<'a> {
    Initial(&'a crate::provider::InstrumentManifest),
    Retained(&'a crate::provider::VerifiedInstrument),
}

fn opening_quantities(
    rows: &[serde_json::Value],
    selected: &HashSet<&str>,
) -> anyhow::Result<HashMap<String, i64>> {
    let mut quantities = HashMap::with_capacity(selected.len());

    if !selected.is_empty() {
        for row in rows {
            let Some(id) = row["id"].as_str().filter(|id| selected.contains(id)) else {
                continue;
            };
            let units = crate::tbank::integer(&row["quantity"])?;
            anyhow::ensure!(
                units > 0 && quantities.insert(id.to_owned(), units).is_none(),
                "invalid or duplicate opening order operation"
            );
        }
    }
    anyhow::ensure!(
        quantities.len() == selected.len(),
        "missing opening order operation"
    );
    Ok(quantities)
}

/// A local durable owner and sandbox transport. Never falls back to production.
#[derive(Debug)]
pub struct SandboxOrderClient {
    pub(crate) derivative_mode: crate::execution_client::DerivativeMode,
    pub(crate) derivative_risk: Option<crate::production_risk::ProductionDerivativeRisk>,
    delivery_policy: DeliveryPolicy,
    pub(crate) require_exchange_session: bool,
    pub(crate) max_reprice_book_age_ns: Option<u64>,
    journal: OrderJournal,
    client: TBankClient,
    bonds: Option<BondReferences>,
    class_terms: Option<Arc<TermsBook>>,
    contract_cancellation: Option<ContractCancellation>,
    pub(crate) contract_triggers: ContractTriggers,
    pub(crate) contract_reductions: bool,
    contract_entry_limit: u32,
    risk: Option<crate::production_risk::ProductionAdmissionRisk>,
}

#[derive(Debug)]
struct ContractCancellation {
    risk: crate::production_risk::ProductionDerivativeRisk,
    terms: Arc<TermsBook>,
    max_age_ns: u64,
}

#[derive(Deserialize)]
struct CancelResponse {
    time: Timestamp,
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

fn native_total_nanos(native_balance: AccountBalance) -> anyhow::Result<i128> {
    money_nanos(native_balance.total)
}

pub(crate) fn money_nanos(amount: Money) -> anyhow::Result<i128> {
    use rust_decimal::{Decimal, prelude::ToPrimitive};

    let nanos = amount
        .as_decimal()
        .checked_mul(Decimal::from(1_000_000_000))
        .context("native balance exceeds nanounit range")?;
    anyhow::ensure!(
        nanos.fract().is_zero(),
        "native balance has sub-nanounit precision"
    );
    nanos
        .to_i128()
        .context("native balance cannot be expressed as nanounits")
}

/// Sum exact cash debits and unblocked units. Sale proceeds are not available
/// to pay fees before the broker confirms settlement.
#[derive(Default)]
pub(crate) struct CashListBudget {
    debit: i128,
    units: i64,
    fees: i128,
    purchases: HashMap<UUID4, PurchaseCost>,
    sale_fees: HashMap<UUID4, i128>,
    tail: Vec<PreparedOrder>,
}

/// The snapshot and cost evidence checked immediately before committing an intent.
pub(crate) struct CashSubmissionRisk<'a> {
    pub strategy: StrategyId,
    pub snapshot: &'a crate::accounts::AccountObservation,
    pub purchase: Option<&'a PurchaseBudget>,
    pub list: Option<&'a CashListBudget>,
}

pub(crate) enum SubmissionRisk<'a> {
    Cash(CashSubmissionRisk<'a>),
    Derivative(DerivativeFunding),
    PricedContract(Box<PricedContract>),
}

// A sandbox funding projection alone cannot authorize production dispatch.
// Keep the exact priced order, including its native event, across pacing.
pub(crate) struct PricedContract {
    order: PreparedOrder,
    admission: DerivativeAdmission,
    quote_at: UnixNanos,
}

impl PricedContract {
    pub(crate) fn recheck(
        self,
        profile: &crate::production_risk::ProductionDerivativeRisk,
        order: &PreparedOrder,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<DerivativeAdmission> {
        use crate::production_risk::AdmissionDenied;

        anyhow::ensure!(self.order == *order, AdmissionDenied::Risk);
        crate::orders::command_time_left(self.quote_at, at, max_age_ns)
            .context(AdmissionDenied::Stale)?;
        self.admission
            .recheck_contract(profile, order, at)
            .context(AdmissionDenied::Risk)
    }
}

impl SubmissionRisk<'static> {
    pub(crate) fn contract_reduction(
        profile: &crate::production_risk::ProductionDerivativeRisk,
        history: &crate::history_recovery::ReconciledSpotHistory,
        item: &crate::provider::VerifiedInstrument,
        order: &PreparedOrder,
        quote: &crate::provider::DerivativeOrderPreview,
        equity: i128,
        balance: AccountBalance,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            order.matches_listing(item),
            "contract reduction listing changed"
        );
        let multiplier = item
            .manifest
            .expected_underlying_units
            .filter(|_| item.manifest.family == crate::provider::InstrumentFamily::Option);
        let admission = DerivativeAdmission::production_reduction(
            profile, order, quote, history, balance, equity, multiplier,
        )?;
        Ok(Self::PricedContract(Box::new(PricedContract {
            order: order.clone(),
            admission,
            quote_at: quote.observed_at,
        })))
    }

    pub(crate) fn bind_reopening(
        &mut self,
        prior: Vec<UUID4>,
        history: crate::history_recovery::ReconciledSpotHistory,
    ) -> anyhow::Result<()> {
        let Self::PricedContract(priced) = self else {
            anyhow::bail!("expected priced contract for reopening");
        };
        priced.admission.bind_reopening(prior, history)
    }

    pub(crate) fn working_purchase(
        order: &PreparedOrder,
        quote: &crate::provider::DerivativeOrderPreview,
        admission: DerivativeAdmission,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            quote.exchange_limit_orders
                && quote.observed_at <= order.prepared_at()
                && order.instruction() == crate::orders::OrderInstruction::LimitDay
                && order.instrument() == quote.instrument_id
                && order.lots() == quote.lots
                && order.side() == OrderSide::Buy
                && order.reduction.is_none()
                && order
                    .direct_submission()
                    .is_some_and(|event| event.account_id == quote.account_id
                        && event.causation_id.is_some()),
            "expected verified working DAY purchase"
        );
        admission.verify(order, None)?;
        Ok(Self::PricedContract(Box::new(PricedContract {
            order: order.clone(),
            admission,
            quote_at: quote.observed_at,
        })))
    }

    pub(crate) fn opening_purchase(
        profile: &crate::production_risk::ProductionDerivativeRisk,
        opening: &crate::history_recovery::ReconciledSpotHistory,
        item: &crate::provider::VerifiedInstrument,
        order: &PreparedOrder,
        quote: &crate::provider::DerivativeOrderPreview,
        equity: i128,
        free: Money,
    ) -> anyhow::Result<Self> {
        let event = order
            .contract_submission()
            .context("missing native purchase event")?;
        anyhow::ensure!(
            quote.exchange_limit_orders
                && quote.observed_at <= order.prepared_at()
                && event.account_id == quote.account_id
                && event.causation_id.is_some()
                && order.short_strategy.is_none()
                && order.reduction.is_none()
                && matches!(
                    order.instruction(),
                    crate::orders::OrderInstruction::LimitDay
                        | crate::orders::OrderInstruction::LimitIoc
                ),
            "expected exchange-enabled standalone contract purchase"
        );
        let funding = profile.opening_funding(
            opening,
            std::slice::from_ref(item),
            std::slice::from_ref(order),
            std::slice::from_ref(quote),
            equity,
            free,
        )?;
        let admission = DerivativeAdmission::new(profile, order, funding, event.ts_event)?;
        admission.verify_production_opening(
            order,
            opening,
            None,
            item.manifest.expected_underlying_units,
        )?;
        Ok(Self::PricedContract(Box::new(PricedContract {
            order: order.clone(),
            admission,
            quote_at: quote.observed_at,
        })))
    }
}

// Keep the original command clock across pacing and the final inventory checks.
// Once the intent is durable, its outcome belongs to reconciliation.
pub(crate) struct DispatchSlot {
    slot: OrderSlot,
    command: Option<(UnixNanos, u64)>,
    bond_sale: Option<Box<BondSaleQuote>>,
}

impl DispatchSlot {
    fn verify(
        self,
        owner: &SandboxOrderClient,
        order: &PreparedOrder,
        at: UnixNanos,
    ) -> anyhow::Result<OrderSlot> {
        use crate::production_risk::AdmissionDenied;

        self.slot.verify(&owner.client)?;

        if let Some((start, age)) = self.command {
            crate::orders::command_time_left(start, at, age).context(AdmissionDenied::Stale)?;
        }

        // A fresh command can still belong to yesterday's risk budget. Verify
        // the effective command clock (release for emulated orders) and the
        // prepared revision again after pacing, before either journal write.
        if owner.environment() == Environment::Production {
            let (start, _) = self.command.context(AdmissionDenied::Risk)?;

            for timestamp in [start, order.prepared_at(), at] {
                owner
                    .check_dispatch_day(timestamp)
                    .context(AdmissionDenied::Risk)?;
            }
        }

        if owner.requires_bond_sale_quote(order) {
            let quote = self.bond_sale.context(AdmissionDenied::Risk)?;
            let references = owner.bonds.as_ref().context(AdmissionDenied::Risk)?;
            anyhow::ensure!(
                owner.journal.account() == order.account(),
                AdmissionDenied::Risk
            );
            quote
                .verify(order, references, at)
                .context(AdmissionDenied::Risk)?;
        } else {
            anyhow::ensure!(self.bond_sale.is_none(), AdmissionDenied::Risk);
        }
        Ok(self.slot)
    }
}

impl CashListBudget {
    // Each sale has its own title, but every fee and purchase shares the same
    // settlement wallet. An indicative sale cannot release cash or exposure.
    pub(crate) fn verify_previews(
        before: &crate::accounts::AccountObservation,
        cut: &crate::production_cash::ProductionCashAudit,
        estimates: &[(PreparedOrder, ProductionOrderPreview)],
        limits: Option<crate::production_risk::CashExposureLimits>,
    ) -> anyhow::Result<Self> {
        let mut budget = Self::default();
        let mut instruments = HashSet::new();

        for (order, estimate) in estimates {
            anyhow::ensure!(
                instruments.insert(order.instrument())
                    && order.account() == cut.inventory.account
                    && estimate.lots == order.lots()
                    && estimate.max_lots >= estimate.lots
                    && estimate.funding == crate::risk::OrderFunding::OwnFunds,
                "invalid cash preview scope or capacity"
            );
            crate::production_cash::verify_cash_coverage(cut, order, estimate)?;
            budget.record_estimate(order, estimate)?;

            match order.side() {
                OrderSide::Buy => budget.include(estimate.required_buy_cash(order)?, 0)?,
                // The individual sale preview already verifies net proceeds.
                OrderSide::Sell if estimates.len() > 1 => budget.include(estimate.commission, 0)?,
                OrderSide::Sell => {}
            }
        }
        budget.verify(cut.balance.free, 0)?;

        if let Some(limits) = limits
            && !budget.purchases.is_empty()
        {
            limits.check_purchases(before, budget.purchases.values())?;
            limits.check_purchases(&cut.inventory, budget.purchases.values())?;
        }
        Ok(budget)
    }

    // History comes from a quiet account. Neither a sale nor an unsettled
    // deposit may finance another leg or restore the daily loss allowance.
    pub(crate) fn check_preview_profile(
        &self,
        history: &crate::production_cash::ProductionCashHistoryAudit,
        profile: &crate::production_risk::ProductionCashRisk,
        before: &crate::accounts::AccountObservation,
        cut: &crate::production_cash::ProductionCashAudit,
        estimates: &[(PreparedOrder, ProductionOrderPreview)],
        max_age_ns: u64,
    ) -> anyhow::Result<()> {
        let end = cut.inventory.portfolio_window.received_at;
        let first = &history.account;
        history.window.validate(end, max_age_ns, max_age_ns)?;
        anyhow::ensure!(
            first.access.opened_at.is_some()
                && first.access.opened_at == cut.access.opened_at
                && first.access.account == cut.access.account
                && first.access.full_access
                && cut.access.full_access
                && first.balance == cut.balance
                && history.window.received_at <= cut.access.window.started_at,
            "profile preview requires unchanged full access and settled inventory"
        );
        first
            .inventory
            .verify_convergence(before, end, max_age_ns, max_age_ns)?;
        profile.check_day(history.window.started_at)?;
        profile.check_day(history.window.received_at)?;

        for snapshot in [&first.inventory, before, &cut.inventory] {
            let adjusted = profile.performance_snapshot(snapshot, Some(&history.transfers))?;

            for (order, _) in estimates {
                profile.check(profile.strategy_id, order, &adjusted, end, max_age_ns, 0)?;
            }

            if !self.purchases.is_empty() {
                profile.check_equity(&adjusted, self.fees)?;
            }
        }
        Ok(())
    }

    fn record_estimate(
        &mut self,
        order: &PreparedOrder,
        quote: &ProductionOrderPreview,
    ) -> anyhow::Result<()> {
        let commission = money_nanos(quote.commission)?;
        anyhow::ensure!(
            quote.commission.currency == Currency::RUB() && commission >= 0,
            "invalid cash commission"
        );
        self.fees = self
            .fees
            .checked_add(commission)
            .context("cash list fee overflow")?;

        if order.side() == OrderSide::Buy {
            let cost = PurchaseCost::new(order, quote)?;
            anyhow::ensure!(
                self.purchases.insert(cost.request, cost).is_none(),
                "duplicate cash list estimate"
            );
        } else {
            anyhow::ensure!(
                quote.lots == order.lots()
                    && quote.funding == crate::risk::OrderFunding::OwnFunds
                    && self
                        .sale_fees
                        .insert(order.request_id(), commission)
                        .is_none(),
                "invalid or duplicate cash sale estimate"
            );
        }
        Ok(())
    }

    fn purchase_budget(mut self, order: &PreparedOrder) -> anyhow::Result<PurchaseBudget> {
        let proposed = self
            .purchases
            .remove(&order.request_id())
            .context("missing proposed purchase cost")?;
        Ok(PurchaseBudget {
            proposed,
            peers: self.purchases.into_values().collect(),
            sale_fees: self.sale_fees,
        })
    }

    // Existing principal and title stay blocked. Allow no credit for
    // the predecessor and keep every working commission funded.
    fn reserve_working_order(
        &mut self,
        order: &PreparedOrder,
        estimate: &ProductionOrderPreview,
        proposed: bool,
    ) -> anyhow::Result<()> {
        self.record_estimate(order, estimate)?;
        if proposed && order.side() == OrderSide::Buy {
            self.include(estimate.required_buy_cash(order)?, 0)
        } else {
            self.include(estimate.commission, 0)
        }
    }

    fn cost(&self, request: UUID4) -> anyhow::Result<PurchaseCost> {
        self.purchases
            .get(&request)
            .copied()
            .filter(|cost| cost.request == request)
            .context("missing or mismatched cash list estimate")
    }

    fn include(&mut self, cash: Money, units: i64) -> anyhow::Result<()> {
        let nanos = money_nanos(cash)?;
        anyhow::ensure!(
            cash.currency == Currency::RUB() && nanos >= 0 && units >= 0,
            "invalid cash list reserve"
        );
        self.debit = self
            .debit
            .checked_add(nanos)
            .context("cash list debit overflow")?;
        self.units = self
            .units
            .checked_add(units)
            .context("cash list quantity overflow")?;
        Ok(())
    }

    fn verify(&self, free: Money, available: i64) -> anyhow::Result<()> {
        anyhow::ensure!(
            free.currency == Currency::RUB() && self.debit <= money_nanos(free)?,
            "cash list including fees exceeds available rubles"
        );
        anyhow::ensure!(
            self.units == 0 || self.units <= available,
            "cash list exceeds unblocked securities"
        );
        Ok(())
    }

    pub(crate) fn verify_inventory(
        &self,
        order: &PreparedOrder,
        free: Money,
        observation: &crate::accounts::AccountObservation,
    ) -> anyhow::Result<()> {
        let available = order
            .spot_holding(observation)?
            .map_or(0, |row| row.unblocked);

        for next in &self.tail {
            if next.instrument() != order.instrument() && next.side() == OrderSide::Sell {
                let units = next.native_units(next.lots())?;
                anyhow::ensure!(
                    next.spot_holding(observation)?
                        .is_some_and(|row| row.unblocked >= units),
                    "cash list exceeds unblocked securities"
                );
            }
        }
        self.verify(free, available)
    }
}

fn verify_wallet_balance(
    order: &PreparedOrder,
    observation: &crate::accounts::AccountObservation,
    native: AccountBalance,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        observation.account == order.account()
            && observation.recovery_cash_balance(native_total_nanos(native)?)? == native,
        "working broker wallet differs from native cash"
    );
    Ok(())
}

pub(crate) fn verify_working_wallet(
    order: &PreparedOrder,
    observation: &crate::accounts::AccountObservation,
    native: AccountBalance,
) -> anyhow::Result<()> {
    verify_wallet_balance(order, observation, native)?;

    if order.side() == OrderSide::Sell {
        let units = order.native_units(order.lots())?;
        anyhow::ensure!(
            order
                .spot_holding(observation)?
                .is_some_and(|holding| holding.unblocked >= units),
            "sale exceeds unblocked securities"
        );
    }
    Ok(())
}

fn verify_replacement_inventory(
    before: &HashSet<String>,
    after: &HashSet<String>,
    mut expected: HashSet<String>,
    successor: Option<&BrokerOrderObservation>,
) -> anyhow::Result<()> {
    if let Some(active) = successor.filter(|order| !order.status.is_terminal()) {
        expected.insert(active.request_id.to_string());
    }
    anyhow::ensure!(
        before == after && *after == expected,
        "broker replacement inventory incomplete or changed"
    );
    Ok(())
}

fn production_order_query_date(
    broker_date: Option<UnixNanos>,
    prepared_at: UnixNanos,
    received_at: UnixNanos,
) -> Option<UnixNanos> {
    const NANOS_PER_UTC_DAY: u64 = 86_400_000_000_000;
    // A just-accepted order may still lack its broker timestamp. Sending the local
    // intent timestamp can look like a future date to the broker.
    let day = prepared_at.as_u64() / NANOS_PER_UTC_DAY;
    broker_date.or_else(|| {
        (day < received_at.as_u64() / NANOS_PER_UTC_DAY)
            .then(|| UnixNanos::from(day * NANOS_PER_UTC_DAY))
    })
}

fn sandbox_order_missing(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<crate::tbank::TBankHttpStatus>()
        .is_some_and(|status| status.0 == 404)
}

impl SandboxOrderClient {
    /// Explicitly create a new sandbox journal and transport, without network I/O.
    ///
    /// # Errors
    /// Returns an error if it encounters an existing journal or invalid
    /// credentials/configuration.
    pub fn create(
        path: &Path,
        account: &str,
        token: SecretString,
        timeout_secs: u64,
    ) -> anyhow::Result<Self> {
        let client = TBankClient::new(Environment::Sandbox, token, timeout_secs)?;
        Ok(Self {
            journal: OrderJournal::create(path, account)?,
            client,
            risk: None,
            bonds: None,
            derivative_mode: crate::execution_client::DerivativeMode::Standard,
            derivative_risk: None,
            delivery_policy: DeliveryPolicy::default(),
            require_exchange_session: false,
            max_reprice_book_age_ns: None,
            class_terms: None,
            contract_cancellation: None,
            contract_triggers: ContractTriggers::None,
            contract_reductions: false,
            contract_entry_limit: 1,
        })
    }

    /// Reopen the same sandbox account journal after restart.
    ///
    /// # Errors
    /// Returns an error if it encounters incomplete or inconsistent journal history.
    pub fn reopen(
        path: &Path,
        account: &str,
        token: SecretString,
        timeout_secs: u64,
    ) -> anyhow::Result<Self> {
        let client = TBankClient::new(Environment::Sandbox, token, timeout_secs)?;
        Ok(Self {
            journal: OrderJournal::reopen(path, account)?,
            client,
            risk: None,
            bonds: None,
            derivative_mode: crate::execution_client::DerivativeMode::Standard,
            derivative_risk: None,
            delivery_policy: DeliveryPolicy::default(),
            require_exchange_session: false,
            max_reprice_book_age_ns: None,
            class_terms: None,
            contract_cancellation: None,
            contract_triggers: ContractTriggers::None,
            contract_reductions: false,
            contract_entry_limit: 1,
        })
    }

    pub(crate) fn reopen_class(
        path: &Path,
        account: &str,
        token: SecretString,
        timeout_secs: u64,
        book: Arc<TermsBook>,
    ) -> anyhow::Result<Self> {
        let mut owner = Self::reopen(path, account, token, timeout_secs)?;
        owner.class_terms = Some(book);
        Ok(owner)
    }

    pub(crate) fn reopen_production(
        path: &Path,
        account: &str,
        token: SecretString,
        timeout_secs: u64,
        instrument: InstrumentId,
        risk: Option<crate::production_risk::ProductionAdmissionRisk>,
    ) -> anyhow::Result<Self> {
        let client = TBankClient::new(Environment::Production, token, timeout_secs)?;
        let journal = OrderJournal::reopen_scoped(path, account, Some(instrument))?;
        Ok(Self {
            journal,
            client,
            risk,
            bonds: None,
            derivative_mode: crate::execution_client::DerivativeMode::Standard,
            derivative_risk: None,
            delivery_policy: DeliveryPolicy::default(),
            require_exchange_session: false,
            max_reprice_book_age_ns: None,
            class_terms: None,
            contract_cancellation: None,
            contract_triggers: ContractTriggers::None,
            contract_reductions: false,
            contract_entry_limit: 1,
        })
    }

    // Opening and acknowledging streams must not hold the order journal
    // lock. Cancellations can proceed while the new sessions are opening.
    pub(crate) fn private_transport(&self) -> (TBankClient, String) {
        (self.client.clone(), self.journal.account().to_owned())
    }

    pub(crate) fn start_bond_references(
        &mut self,
        instruments: &[crate::provider::VerifiedInstrument],
        book: std::sync::Arc<TermsBook>,
        max_age_ns: u64,
        tasks: &TaskGroup,
    ) -> anyhow::Result<()> {
        self.bonds = Some(BondReferences::start(
            self.client.clone(),
            instruments,
            book,
            max_age_ns,
            tasks,
        )?);
        Ok(())
    }

    pub(crate) fn bond_reference(
        &self,
        id: InstrumentId,
        at: UnixNanos,
        command_at: Option<UnixNanos>,
    ) -> anyhow::Result<crate::provider::VerifiedInstrument> {
        self.bonds
            .as_ref()
            .context("missing production bond reference service")?
            .for_order(id, at, command_at)
    }

    fn verify_bond_reference(
        &self,
        verified: &crate::provider::VerifiedInstrument,
        at: UnixNanos,
        command_at: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.client.environment() == Environment::Production,
            "production bond required"
        );
        let reference =
            self.bond_reference(verified.manifest.mapping.instrument, at, Some(command_at))?;
        anyhow::ensure!(
            verified.floating_bond_contract()? == reference.floating_bond_contract()?
                && verified.bond_accrued()? == reference.bond_accrued()?
                && verified.production_bond_order_nominal()?
                    == reference.production_bond_order_nominal()?
                && verified.terms_id == reference.terms_id,
            "bond reference changed after risk admission"
        );
        Ok(())
    }

    #[must_use]
    pub const fn journal(&self) -> &OrderJournal {
        &self.journal
    }

    pub(crate) fn retain_class_executions(
        &mut self,
        working: Vec<(UUID4, Vec<BrokerFillStage>)>,
        settlements: Vec<(UUID4, crate::reports::SandboxSettlementEvidence)>,
    ) -> anyhow::Result<()> {
        if working.is_empty() {
            return self.retain_class_settlements(settlements);
        }
        anyhow::ensure!(self.class_terms.is_some(), "missing class scope");
        self.journal
            .retain_sandbox_reconciliation(working, settlements)
    }

    pub(crate) fn retain_class_settlements(
        &mut self,
        settlements: Vec<(UUID4, crate::reports::SandboxSettlementEvidence)>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.class_terms.is_some(),
            "class settlement requires a class owner"
        );

        self.journal.retain_sandbox_settlements(settlements)
    }

    pub(crate) fn extend_production_scope(
        &mut self,
        instruments: &std::collections::HashSet<InstrumentId>,
    ) -> anyhow::Result<()> {
        self.journal.extend_production_scope(instruments)
    }

    pub(crate) fn environment(&self) -> Environment {
        self.client.environment()
    }

    // After journaling, leave the intent for reconciliation on failure.
    // Only the pre-journal check may translate this into AdmissionDenied.
    fn check_dispatch_day(&self, at: UnixNanos) -> anyhow::Result<()> {
        if self.environment() == Environment::Sandbox {
            return Ok(());
        }
        let profile = match (&self.risk, &self.derivative_risk) {
            (Some(risk), None) => &risk.profile,
            (None, Some(risk)) => &risk.profile,
            _ => anyhow::bail!("expected exactly one production dispatch profile"),
        };
        profile.check_day(at)
    }

    pub(crate) fn account_id(&self) -> anyhow::Result<AccountId> {
        self.client.scoped_account(self.journal.account())
    }

    pub(crate) async fn verify_delayed_order_acknowledgement(
        &mut self,
        instruments: &[crate::provider::VerifiedInstrument],
        max_pages: usize,
    ) -> anyhow::Result<()> {
        if self.recheck_immediate_cancellation().await? {
            return Ok(());
        }

        if let Some(review) = self.journal.pending_limit_cost_review()? {
            let (observations, costs) = self
                .recheck_order_costs(&review, instruments, max_pages)
                .await?;
            return self
                .journal
                .retain_rechecked_limit_costs(observations, costs);
        }

        if self.client.environment() == Environment::Production {
            if let Some(review) = self.journal.delayed_production_acknowledgement_review()? {
                let (observations, costs) = self
                    .recheck_order_costs(&review, instruments, max_pages)
                    .await?;
                self.journal
                    .retain_rechecked_production_acknowledgement(observations, costs)?;
            }
            return Ok(());
        }

        if let Some(review) = self.journal.sparse_sandbox_acknowledgement_review()? {
            let order = &review.original_order;
            let mut listings = instruments.iter().filter(|row| order.matches_listing(row));
            let verified = listings
                .next()
                .context("missing verified sandbox listing")?;
            anyhow::ensure!(listings.next().is_none(), "ambiguous sandbox listing");
            let checked = crate::reconciliation::recheck_sandbox_execution(
                &self.client,
                &self.journal,
                order,
                &review.retained_observation,
                verified,
                max_pages,
            )
            .await?;
            anyhow::ensure!(
                checked.audit.order_fee_rub_nanos == checked.audit.posted_fee_rub_nanos,
                ClientConnectionIssue::ExecutionBalanceMismatch
            );
            let costs = crate::reports::match_terminal_costs(
                order,
                &checked.observations[1],
                &checked.stages,
                verified,
                checked.operation,
            )?;
            return self
                .journal
                .retain_rechecked_sparse_acknowledgement(checked.observations, costs);
        }
        let Some(review) = self.journal.delayed_sandbox_acknowledgement_review()? else {
            return Ok(());
        };
        let order = &review.original_order;
        let instrument = instruments
            .iter()
            .find(|i| order.matches_listing(i))
            .context("missing verified sandbox execution instrument")?;
        let read = || async {
            let raw = self.client.order_state(order.query_body()).await?;
            if order.is_cash_immediate_limit() {
                order.verify_immediate_limit(&raw, self.client.environment())?;
            }
            let observation = BrokerOrderObservation::decode(order, raw, now())?;
            let costs = crate::reconciliation::terminal_costs(
                &self.client,
                order,
                &observation,
                &review.retained_stages,
                instrument,
                max_pages,
            )
            .await?;
            Ok::<_, anyhow::Error>((observation, costs))
        };
        let (first, costs) = read().await?;
        let (second, repeated) = read().await?;
        anyhow::ensure!(
            costs == repeated,
            "sandbox execution costs changed during recheck"
        );
        self.journal
            .retain_rechecked_sandbox_acknowledgement([first, second], costs)
    }

    async fn recheck_order_costs(
        &self,
        review: &crate::order_journal::ExecutionConflictReview,
        instruments: &[crate::provider::VerifiedInstrument],
        max_pages: usize,
    ) -> anyhow::Result<([BrokerOrderObservation; 2], crate::reports::MatchedCosts)> {
        let production = self.client.environment() == Environment::Production;
        let order = &review.original_order;
        let verified = instruments
            .iter()
            .find(|row| order.matches_listing(row))
            .context("missing verified execution instrument")?;
        let order_date = review
            .retained_observation
            .order_date
            .context("missing retained order date")?;
        let mut query = order.query_body();
        if production {
            query["orderDate"] = serde_json::json!(order_date.to_datetime_utc().to_string());
        }
        let read = || async {
            let raw = self.client.order_state(query.clone()).await?;
            if order.is_cash_immediate_limit() {
                order.verify_immediate_limit(&raw, self.client.environment())?;
            }
            let observation = BrokerOrderObservation::decode(order, raw.clone(), now())?;
            let (operation, debit) = crate::reconciliation::sandbox_operation_and_fee(
                &self.client,
                order,
                &observation,
                max_pages,
            )
            .await?;
            let commission = observation
                .actual_commission
                .context("executed fee unavailable")?;

            crate::reports::check_listing_and_debit(verified, &raw, debit.as_ref())?;
            crate::reports::verify_fee_debit_scope(
                order,
                &observation.venue_order_id,
                &verified.manifest.position_uid,
                commission,
                debit.as_ref(),
            )?;
            let waived_fund_commission = production
                && verified.manifest.family == crate::provider::InstrumentFamily::Fund
                && debit.is_none()
                && operation
                    .get("commission")
                    .is_none_or(serde_json::Value::is_null);

            if waived_fund_commission {
                crate::reports::verify_production_fund_commission_waiver(&raw)?;
            }
            let costs = crate::reports::match_terminal_costs_at_precision(
                order,
                &observation,
                &review.retained_stages,
                verified,
                operation,
                production,
                waived_fund_commission,
            )?;
            Ok::<_, anyhow::Error>((observation, costs))
        };
        let (first, costs) = read().await?;
        let (second, repeated) = read().await?;
        anyhow::ensure!(costs == repeated, "execution costs changed during recheck");
        Ok(([first, second], costs))
    }

    pub(crate) async fn refresh_fee_correction_draft(
        &mut self,
        instruments: &[crate::provider::VerifiedInstrument],
        client_id: ClientId,
        max_pages: usize,
    ) -> anyhow::Result<Option<ExecutionFeeCorrectionDraft>> {
        let Some(review) = self.journal.execution_conflict_review()? else {
            return Ok(None);
        };
        let mut listings = instruments
            .iter()
            .filter(|v| review.original_order.matches_listing(v));
        let verified = listings
            .next()
            .context("missing verified correction instrument")?;
        anyhow::ensure!(listings.next().is_none(), "ambiguous sandbox listing");
        let proof = self
            .refresh_verified_fee_correction(verified, max_pages)
            .await?;
        let draft = proof.native_draft(client_id)?;
        anyhow::ensure!(
            draft.account_id == self.account_id()?,
            "correction journal account mismatch"
        );
        Ok(Some(draft))
    }

    fn fee_correction_review(
        &self,
        verified: &crate::provider::VerifiedInstrument,
        max_pages: usize,
    ) -> anyhow::Result<crate::order_journal::ExecutionConflictReview> {
        use crate::order_journal::ExecutionConflictEvidence;

        let review = self
            .journal
            .execution_conflict_review()?
            .context("no quarantined execution conflict")?;
        anyhow::ensure!(
            self.client.environment() == Environment::Sandbox
                && self.journal.production_instrument().is_none()
                && review.original_order.matches_listing(verified)
                && (1..=100).contains(&max_pages),
            "invalid sandbox fee correction scope"
        );
        anyhow::ensure!(
            matches!(
                review.contradiction,
                ExecutionConflictEvidence::Observation(_) | ExecutionConflictEvidence::Costs { .. }
            ) && review.retained_costs.is_some(),
            "fee correction requires original final costs and a broker order or costs discrepancy"
        );
        Ok(review)
    }

    async fn read_fee_correction_cut(
        &self,
        review: &crate::order_journal::ExecutionConflictReview,
        verified: &crate::provider::VerifiedInstrument,
        max_pages: usize,
    ) -> anyhow::Result<(BrokerOrderObservation, crate::reports::MatchedCosts)> {
        let order = &review.original_order;
        let raw = self.client.order_state(order.query_body()).await?;
        if order.is_cash_immediate_limit() {
            order.verify_immediate_limit(&raw, self.client.environment())?;
        }
        let observation = BrokerOrderObservation::decode(order, raw, now())?;
        crate::corrections::validate_fee_only_cut(review, &observation)?;
        let costs = crate::reconciliation::terminal_costs(
            &self.client,
            order,
            &observation,
            &observation.stages,
            verified,
            max_pages,
        )
        .await?;
        Ok((observation, costs))
    }

    /// Restore the retained correction proof, or independently reread terminal
    /// order state and complete executed-operation costs twice and fsync the
    /// resulting proof. Only fee-only contradictions are supported. This does
    /// not resolve quarantine or mutate a live account.
    ///
    /// # Errors
    /// Returns an error if it encounters missing authority, sparse stages, changed execution
    /// economics, incomplete operations coverage or an unstable reconciliation cut.
    pub async fn verify_fee_correction(
        &mut self,
        verified: &crate::provider::VerifiedInstrument,
        max_pages: usize,
    ) -> anyhow::Result<crate::corrections::VerifiedFeeCorrection> {
        let review = self.fee_correction_review(verified, max_pages)?;

        if let Some(retained) = self.journal.verified_fee_correction()? {
            return Ok(retained);
        }
        let (first, first_costs) = self
            .read_fee_correction_cut(&review, verified, max_pages)
            .await?;
        let (second, second_costs) = self
            .read_fee_correction_cut(&review, verified, max_pages)
            .await?;
        let correction = crate::corrections::verify_fee_correction(
            review,
            first,
            first_costs,
            second,
            second_costs,
            now(),
        )?;
        self.journal.retain_verified_fee_correction(&correction)?;
        Ok(correction)
    }

    /// Refresh the already retained correction against two new authenticated
    /// order/operations cuts, or verify and durably retain the initial proof.
    /// Reconfirmation never rewrites the original journal or releases quarantine.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent terminal executions, changed costs,
    /// incomplete coverage, stale clocks, or failures collecting authenticated evidence.
    pub async fn refresh_verified_fee_correction(
        &mut self,
        verified: &crate::provider::VerifiedInstrument,
        max_pages: usize,
    ) -> anyhow::Result<crate::corrections::VerifiedFeeCorrection> {
        let Some(proof) = self.journal.verified_fee_correction()? else {
            return self.verify_fee_correction(verified, max_pages).await;
        };
        let review = self.fee_correction_review(verified, max_pages)?;
        let (first, first_costs) = self
            .read_fee_correction_cut(&review, verified, max_pages)
            .await?;
        proof.reconfirm_cut(&first, first_costs)?;
        let (second, second_costs) = self
            .read_fee_correction_cut(&review, verified, max_pages)
            .await?;
        second.follows(&first)?;
        anyhow::ensure!(
            second.observed_at > first.observed_at,
            "repeated correction observation"
        );
        proof.reconfirm_cut(&second, second_costs)?;
        Ok(proof)
    }

    /// Replay an already retained terminal spot execution into the research ledger.
    /// This does not acknowledge delivery or application by a live `ExecutionEngine`.
    pub fn replay_spot_order(
        &self,
        request_id: UUID4,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        context: &crate::financial_bridge::SpotReplayContext,
    ) -> anyhow::Result<Vec<FinancialReceipt>> {
        self.journal.require_consistent_executions()?;
        let order = self
            .journal
            .order(request_id)
            .context("unknown retained order")?;
        let costs = self
            .journal
            .matched_costs(request_id)
            .context("matched costs unavailable")?;
        crate::financial_bridge::replay_spot_order(projection, book, order, costs, context)
    }

    /// Replay a complete retained execution prefix into a research projection.
    /// For active orders or terminal orders without matched costs, commissions
    /// remain provisional. Once terminal costs are durably retained, the same
    /// method applies only missing fills and final fee adjustments.
    ///
    /// This is not a live execution-engine acknowledgement or authorization.
    /// No broker requests are made by this method.
    pub fn replay_retained_spot_prefix(
        &self,
        request_id: UUID4,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        context: &crate::financial_bridge::SpotReplayContext,
    ) -> anyhow::Result<Vec<FinancialReceipt>> {
        let order = self
            .journal
            .order(request_id)
            .context("unknown retained order")?;
        let observation = self
            .journal
            .latest(request_id)
            .context("missing retained observation")?;
        let stages = self.journal.complete_execution_prefix(request_id)?;
        let costs = self.journal.matched_costs(request_id);
        crate::financial_bridge::replay_spot_prefix(
            projection,
            book,
            order,
            observation,
            &stages,
            costs,
            context,
        )
    }

    /// Read genuine retained spot facts without network access or dispatch.
    /// Unknown individual fees remain unknown until matched costs are durable.
    pub fn retained_execution_facts(
        &self,
        request_id: UUID4,
        verified: &crate::provider::VerifiedInstrument,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        let account = self.client.scoped_account(self.journal.account())?;
        self.journal
            .spot_execution_facts(account, request_id, verified)
    }

    /// Open one private trades session bound to this journal's account.
    pub async fn private_stream(
        &self,
    ) -> anyhow::Result<crate::private_stream::PrivateTradeStream> {
        self.client
            .private_trades(self.journal.account().to_owned())
            .await
    }

    /// Durably retain the next normalized private observation before returning it.
    /// A storage failure invalidates this stream; recovery requires a fresh owner.
    pub async fn capture_private(
        &mut self,
        stream: &mut crate::private_stream::PrivateTradeStream,
    ) -> anyhow::Result<crate::private_stream::PrivateTradeBatch> {
        let batch = stream.next_batch().await?;
        if let Err(e) = self.journal.observe_private(batch.clone()) {
            stream.invalidate();
            return Err(e);
        }
        Ok(batch)
    }

    /// Open a private `OrderStateStream` for this sandbox journal.
    pub async fn private_order_stream(
        &self,
    ) -> anyhow::Result<crate::private_stream::PrivateOrderStream> {
        self.client
            .private_orders(self.journal.account().to_owned())
            .await
    }

    /// Retain the next cumulative private state before returning it to a consumer.
    pub async fn capture_private_state(
        &mut self,
        stream: &mut crate::private_stream::PrivateOrderStream,
    ) -> anyhow::Result<crate::private_stream::PrivateOrderState> {
        let state = stream.next_journal_state().await?;
        if let Err(e) = self.retain_private_order(state.clone()).await {
            stream.invalidate();
            return Err(e);
        }
        Ok(state)
    }

    pub(crate) fn retain_private_trade(
        &mut self,
        batch: crate::private_stream::PrivateTradeBatch,
    ) -> anyhow::Result<()> {
        self.journal.observe_private(batch)
    }

    pub(crate) async fn retain_private_order(
        &mut self,
        state: crate::private_stream::PrivateOrderState,
    ) -> anyhow::Result<()> {
        self.journal.require_consistent_executions()?;
        if let Some(request) = self.journal.private_cancel_recheck(&state) {
            self.recover(request).await?;
        }

        if let Err(e) = self.journal.observe_private_state(state)
            && !Box::pin(self.recheck_immediate_cancellation()).await?
        {
            return Err(e);
        }
        Ok(())
    }

    // A NEW received after REST cancellation stays quarantined until two
    // fresh reads agree with the original cancellation, including its price.
    async fn recheck_immediate_cancellation(&mut self) -> anyhow::Result<bool> {
        let Some(review) = self.journal.immediate_cancellation_review()? else {
            return Ok(false);
        };
        let order = &review.original_order;
        let read = || async {
            let raw = self.client.order_state(order.query_body()).await?;
            order.verify_immediate_limit(&raw, self.client.environment())?;
            BrokerOrderObservation::decode(order, raw, now())
        };
        let observations = [read().await?, read().await?];
        self.journal
            .retain_rechecked_immediate_cancellation(observations)?;
        Ok(true)
    }

    /// Fresh, empty sandbox account bootstrap only. Existing order history
    /// requires explicit recovery; no historical positions are synthesized.
    pub(crate) async fn bootstrap_cash(
        &self,
        verified: &[crate::provider::VerifiedInstrument],
        max_age_ns: u64,
    ) -> anyhow::Result<(AccountBalance, UnixNanos)> {
        anyhow::ensure!(
            self.journal.requests().is_empty(),
            "nonempty journal requires recovery, not bootstrap"
        );
        anyhow::ensure!(
            self.account_access().await?.full_access,
            "sandbox full access required"
        );
        anyhow::ensure!(
            self.active_requests().await?.is_empty(),
            "active orders prevent cash bootstrap"
        );
        self.client.account_no_stops(self.journal.account()).await?;
        let before = self.account_observation(verified).await?;
        let left = self
            .client
            .account_withdrawal(self.journal.account())
            .await?;
        let after = self.account_observation(verified).await?;
        let right = self
            .client
            .account_withdrawal(self.journal.account())
            .await?;
        anyhow::ensure!(
            self.active_requests().await?.is_empty(),
            "active orders changed during bootstrap"
        );
        self.client.account_no_stops(self.journal.account()).await?;
        let at = now();
        let balance =
            crate::accounts::empty_cash_balance(&before, &left, &after, &right, at, max_age_ns)?;
        Ok((balance, at))
    }

    /// Open and acknowledge a private financial stream for this account.
    pub async fn financial_stream(
        &self,
        positions: bool,
    ) -> anyhow::Result<crate::financial_stream::FinancialStream> {
        let mut stream = self
            .client
            .financial_stream(self.journal.account().to_owned(), positions)
            .await?;
        stream.acknowledge().await?;
        Ok(stream)
    }

    pub(crate) fn retain_financial(
        &mut self,
        observation: crate::financial_stream::FinancialObservation,
    ) -> anyhow::Result<()> {
        self.journal.observe_financial(observation)
    }

    /// Capture and persist a normalized financial observation before release.
    pub async fn capture_financial(
        &mut self,
        stream: &mut crate::financial_stream::FinancialStream,
    ) -> anyhow::Result<crate::financial_stream::FinancialObservation> {
        let observation = stream.next_observation().await?;
        if let Err(e) = self.retain_financial(observation.clone()) {
            stream.invalidate();
            return Err(e);
        }
        Ok(observation)
    }

    /// Read access for the configured sandbox account, without changing account state.
    pub async fn account_access(&self) -> anyhow::Result<crate::accounts::AccountAccess> {
        self.client.account_access(self.journal.account()).await
    }

    pub(crate) async fn position_snapshot(
        &self,
        verified: &[crate::provider::VerifiedInstrument],
        requested: Option<InstrumentId>,
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        self.client
            .position_snapshot(self.journal.account(), verified, requested, max_age_ns)
            .await
    }

    /// Collect two explicit broker inventory sources for reconciliation.
    pub async fn account_observation(
        &self,
        verified: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<crate::accounts::AccountObservation> {
        self.client
            .account_observation(self.journal.account(), verified)
            .await
    }

    /// Read and reconcile exact sandbox spot executions from the broker's
    /// account opening time, bracketed by two independent inventory reads.
    ///
    /// # Errors
    /// Returns an error if it encounters incomplete history, unsupported activity, unstable
    /// inventory, or an exact cash, position or commission mismatch.
    pub async fn reconcile_spot_history(
        &self,
        verified: &[crate::provider::VerifiedInstrument],
        max_pages: usize,
        max_age_ns: u64,
    ) -> anyhow::Result<crate::history_recovery::ReconciledSpotHistory> {
        let (history, _) = self
            .reconcile_spot_snapshot(verified, max_pages, max_age_ns)
            .await?;
        Ok(history)
    }

    pub(crate) async fn reconcile_spot_snapshot(
        &self,
        verified: &[crate::provider::VerifiedInstrument],
        max_pages: usize,
        max_age_ns: u64,
    ) -> anyhow::Result<(
        crate::history_recovery::ReconciledSpotHistory,
        crate::accounts::AccountObservation,
    )> {
        let (history, inventory, _) = self
            .spot_snapshot(verified, max_pages, max_age_ns, &HashSet::new())
            .await?;
        Ok((history, inventory))
    }

    pub(crate) async fn opening_order_report(
        &self,
        cmd: &GenerateOrderStatusReport,
        verified: &[crate::provider::VerifiedInstrument],
        max_pages: usize,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        let Some((execution, order)) = self.journal.opening_order(cmd)? else {
            return Ok(None);
        };
        anyhow::ensure!(
            (1..=100).contains(&max_pages)
                && max_age_ns > 0
                && verified
                    .iter()
                    .any(|instrument| instrument.manifest.mapping.instrument
                        == execution.instrument_id),
            "invalid opening order reconciliation scope"
        );
        let (history, _, mut reports) = self
            .spot_snapshot(
                verified,
                max_pages,
                max_age_ns,
                &HashSet::from([execution.operation_id.as_str()]),
            )
            .await?;
        anyhow::ensure!(
            history
                .executions
                .iter()
                .any(|row| row.operation_id == execution.operation_id
                    && execution.matches_opening(row, true))
                && history.orders.get(&execution.operation_id) == Some(order),
            "opening order or execution changed since reconciliation"
        );
        Ok(Some(reports.pop().context("missing opening order report")?))
    }

    pub(crate) async fn opening_order_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
        verified: &[crate::provider::VerifiedInstrument],
        max_pages: usize,
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let (observed, selected) = self.journal.opening_order_scope(cmd)?;
        let scope = crate::execution_client::reconciliation_ids(
            verified.iter().map(|item| &item.manifest),
        )?;
        let baseline = self
            .journal
            .rest_spot_baseline()
            .context("verified opening history missing")?;
        anyhow::ensure!(
            (1..=100).contains(&max_pages)
                && max_age_ns > 0
                && !scope.is_empty()
                && cmd.instrument_id.is_none_or(|id| scope.contains(&id))
                && baseline
                    .executions
                    .iter()
                    .all(|row| scope.contains(&row.instrument_id)),
            "invalid opening order reconciliation scope"
        );

        if selected.is_empty() {
            return Ok(Vec::new());
        }
        let (history, _, mut reports) = self
            .spot_snapshot(verified, max_pages, max_age_ns, &selected)
            .await?;
        let current: HashMap<_, _> = history
            .executions
            .iter()
            .map(|row| (row.operation_id.as_str(), row))
            .collect();
        anyhow::ensure!(
            current.len() == history.executions.len()
                && reports.len() == selected.len()
                && baseline.executions.iter().all(|row| current
                    .get(row.operation_id.as_str())
                    .is_some_and(|fresh| row.matches_opening(fresh, true))
                    && history.orders.get(&row.operation_id)
                        == baseline.orders.get(&row.operation_id)),
            "opening order or execution changed since reconciliation"
        );

        for report in &mut reports {
            anyhow::ensure!(
                report.ts_accepted <= observed && observed <= report.ts_init,
                "invalid opening observation interval"
            );
            report.ts_last = observed;
        }
        reports
            .sort_unstable_by_key(|row| (row.ts_accepted, row.instrument_id, row.venue_order_id));
        Ok(reports)
    }

    async fn spot_snapshot(
        &self,
        verified: &[crate::provider::VerifiedInstrument],
        max_pages: usize,
        max_age_ns: u64,
        selected: &HashSet<&str>,
    ) -> anyhow::Result<(
        crate::history_recovery::ReconciledSpotHistory,
        crate::accounts::AccountObservation,
        Vec<OrderStatusReport>,
    )> {
        let access = self.account_access().await?;
        let opened_at = access
            .opened_at
            .context("sandbox account opening time missing")?;
        let active = self.active_requests().await?;
        let before = self.account_observation(verified).await?;
        let start = SpotHistoryStart {
            opened_at,
            active: &active,
            before: &before,
            max_age_ns,
        };
        let result = self
            .read_spot_history(verified, max_pages, selected, start)
            .await?;
        anyhow::ensure!(
            active == self.active_requests().await?,
            "active sandbox requests changed during history reconciliation"
        );
        before.verify_convergence(&result.1, now(), max_age_ns, max_age_ns)?;
        Ok(result)
    }

    async fn read_spot_history(
        &self,
        verified: &[crate::provider::VerifiedInstrument],
        max_pages: usize,
        selected: &HashSet<&str>,
        start: SpotHistoryStart<'_>,
    ) -> anyhow::Result<(
        crate::history_recovery::ReconciledSpotHistory,
        crate::accounts::AccountObservation,
        Vec<OrderStatusReport>,
    )> {
        let SpotHistoryStart {
            opened_at,
            active,
            before,
            max_age_ns,
        } = start;
        let cut = now();
        let operations = crate::reconciliation::account_operations(
            &self.client,
            self.journal.account(),
            opened_at,
            cut,
            max_pages,
        )
        .await?;
        let requested = opening_quantities(&operations, selected)?;
        let mut reports = Vec::with_capacity(selected.len());
        let after = self.account_observation(verified).await?;
        verify_spot_interval(before, cut, &after, now(), max_age_ns)?;
        let delivery = (self.environment() == Environment::Production || !selected.is_empty())
            && !verified.is_empty()
            && verified
                .iter()
                .all(|v| v.manifest.family == crate::provider::InstrumentFamily::Currency);

        if delivery {
            anyhow::ensure!(
                active.is_empty(),
                "delivery opening requires a quiet account"
            );
            self.verify_no_stops().await?;
        }
        let replay = |at, rows, inventory: &crate::accounts::AccountObservation| {
            if delivery {
                return crate::history_recovery::replay_delivery(
                    self.account_id()?,
                    self.environment(),
                    opened_at,
                    at,
                    rows,
                    inventory,
                    verified,
                );
            }
            let replay = match self.environment() {
                Environment::Sandbox => crate::history_recovery::replay,
                Environment::Production => crate::history_recovery::replay_production,
            };
            replay(
                self.journal.account(),
                opened_at,
                at,
                rows,
                inventory,
                verified,
            )
        };
        let mut history = replay(cut, operations, &after)?;
        let by_id: std::collections::HashMap<_, _> = verified
            .iter()
            .map(|instrument| (instrument.manifest.mapping.instrument, instrument))
            .collect();
        let mut requests = std::collections::HashSet::new();

        for execution in &mut history.executions {
            let query = execution.order_query(self.journal.account(), self.client.environment())?;

            if self.client.environment() == Environment::Production
                && execution.bond_cash.is_some()
                && let Some(request) = self.journal.request_for_venue(&execution.operation_id)
                && let Some(matched) = self.journal.matched_costs(request)
            {
                anyhow::ensure!(
                    matched.bond_cash == execution.bond_cash,
                    "bond cash and accrued interest changed after execution"
                );
            }
            let raw = self.client.order_state(query).await?;
            let instrument = by_id
                .get(&execution.instrument_id)
                .context("history instrument missing")?;
            let production = self.client.environment() == Environment::Production;
            let retained_active = raw["orderRequestId"].as_str().is_some_and(|request| {
                active.contains(request)
                    && self
                        .journal
                        .request_for_venue(&execution.operation_id)
                        .is_some_and(|id| id.to_string() == request)
            });
            let order = crate::history_recovery::verify_order(
                execution,
                instrument,
                raw.clone(),
                production,
                retained_active,
            )?;
            anyhow::ensure!(
                requests.insert(order.request_id.clone()),
                "duplicate historical order request"
            );

            if !retained_active {
                execution.confirm_opening(&order, instrument, &raw)?;
            }

            history.orders.insert(execution.operation_id.clone(), order);
        }
        let next_cut = now();
        let next_operations = crate::reconciliation::account_operations(
            &self.client,
            self.journal.account(),
            opened_at,
            next_cut,
            max_pages,
        )
        .await?;
        anyhow::ensure!(
            opening_quantities(&next_operations, selected)? == requested,
            "opening order quantity changed during reconciliation"
        );
        let final_inventory = self.account_observation(verified).await?;
        verify_spot_interval(&after, next_cut, &final_inventory, now(), max_age_ns)?;
        let next = replay(next_cut, next_operations, &final_inventory)?;
        history.verify_replay(&next)?;
        history.as_of = next_cut;

        if delivery {
            self.verify_no_stops().await?;
            self.verify_delivery_ledger(&history, verified)?;
        }

        if !delivery && let Some(baseline) = self.journal.rest_spot_baseline() {
            history = history.with_retained_spot_terms(baseline)?;
        }

        for execution in history
            .executions
            .iter()
            .filter(|row| selected.contains(row.operation_id.as_str()))
        {
            let instrument = by_id
                .get(&execution.instrument_id)
                .context("history instrument missing")?;
            let order = history
                .orders
                .get(&execution.operation_id)
                .context("missing opening order")?;
            let terms = execution
                .opening
                .as_ref()
                .context("missing opening terms")?;
            anyhow::ensure!(
                requested.get(&execution.operation_id) == Some(&terms.requested_units),
                "opening order requested quantity mismatch"
            );
            reports.push(terms.report(self.account_id()?, execution, order, instrument, now())?);
        }
        self.journal.verify_spot_income(&history)?;
        Ok((history, final_inventory, reports))
    }

    pub(crate) fn permits_delivery(&self, instruction: crate::orders::OrderInstruction) -> bool {
        self.delivery_policy.permits(instruction)
    }

    pub(crate) fn set_delivery_policy(
        &mut self,
        risk: crate::production_risk::ProductionAdmissionRisk,
        policy: DeliveryPolicy,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.environment() == Environment::Production
                && self.risk.is_none()
                && (policy.fok || policy.ioc)
                && risk.allow_immediate_limits
                && risk.exposure.is_some()
                && risk.max_working_orders == 1,
            "invalid production delivery policy"
        );
        self.risk = Some(risk);
        self.delivery_policy = policy;
        self.require_exchange_session = true;
        Ok(())
    }

    fn verify_delivery_ledger(
        &self,
        history: &crate::history_recovery::ReconciledSpotHistory,
        instruments: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        self.journal.verify_private_inventory()?;
        let prior = self
            .journal
            .rest_spot_baseline()
            .context("missing delivery opening history")?;
        let facts = match self.environment() {
            Environment::Sandbox => self
                .journal
                .settled_delivery_facts(&history.orders, instruments)?,
            Environment::Production => {
                self.production_delivery_facts(prior, history, instruments)?
            }
        };

        if facts.is_empty() {
            prior.verify_replay(history)?;
            anyhow::ensure!(
                prior.orders == history.orders,
                "delivery opening order changed"
            );
        } else {
            prior.verify_delivery_extension(history, &facts, instruments, self.environment())?;
        }
        Ok(facts)
    }

    fn production_delivery_facts(
        &self,
        prior: &crate::history_recovery::ReconciledSpotHistory,
        history: &crate::history_recovery::ReconciledSpotHistory,
        instruments: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        let mut facts = Vec::new();
        let account = self.account_id()?;

        for request in self.journal.requests() {
            let order = self
                .journal
                .order(request)
                .context("missing delivery intent")?;
            let listing = instruments
                .iter()
                .find(|item| item.manifest.mapping.instrument == order.instrument())
                .context("delivery intent outside scope")?;
            order.verify_production_delivery(listing)?;
            let observation = self
                .journal
                .latest(request)
                .context("unresolved delivery order")?;
            anyhow::ensure!(
                observation.status.is_terminal()
                    && order
                        .direct_submission()
                        .is_some_and(|event| event.account_id == account)
                    && prior
                        .orders
                        .values()
                        .all(|opening| opening.venue_order_id.as_str()
                            != observation.venue_order_id
                            && opening.request_id != request.to_string()),
                "production delivery order is working or conflicts with opening history"
            );

            if observation.lots_executed == 0 {
                anyhow::ensure!(
                    observation
                        .actual_commission
                        .is_none_or(|fee| fee.amount_nanos == 0),
                    "unexpected fee on empty delivery order"
                );
                continue;
            }
            let matched = self
                .journal
                .matched_costs(request)
                .context("delivery fees unavailable")?;
            anyhow::ensure!(
                matched.operation_id == observation.venue_order_id
                    && history
                        .orders
                        .get(&matched.operation_id)
                        .is_some_and(|row| row.request_id == request.to_string()
                            && row.venue_order_id.as_str() == observation.venue_order_id
                            && row.order_type == OrderType::Limit
                            && Some(row.placed_at) == observation.order_date),
                "delivery order does not match broker operation"
            );
            facts.extend(
                self.journal
                    .spot_execution_facts(account, request, listing)?,
            );
        }

        Ok(facts)
    }

    pub(crate) async fn verified_delivery_history(
        &self,
        instruments: &[crate::provider::VerifiedInstrument],
        book: Arc<TermsBook>,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<crate::accounts::QuietHistory> {
        let universe = crate::provider::TBankInstrumentUniverse::new(
            instruments
                .iter()
                .map(|item| item.manifest.clone())
                .collect(),
            book,
        )?;
        let cut = self
            .client
            .delivery_history(self.journal.account(), &universe, max_age_ns, max_pages)
            .await?;
        anyhow::ensure!(
            cut.account == self.account_id()? && cut.instruments.len() == instruments.len(),
            "missing delivery reference"
        );

        for instrument in instruments {
            let current = cut
                .instruments
                .iter()
                .find(|item| {
                    item.manifest.mapping.instrument == instrument.manifest.mapping.instrument
                })
                .context("missing delivery listing")?;
            instrument.check_execution_refresh(current)?;
        }
        Ok(cut)
    }

    pub(crate) async fn reconcile_delivery(
        &mut self,
        instruments: &[crate::provider::VerifiedInstrument],
        book: Arc<TermsBook>,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<(crate::accounts::QuietHistory, Vec<ExecutionFillFact>)> {
        let local = !self.journal.requests().is_empty();
        anyhow::ensure!(
            !instruments.is_empty()
                && instruments
                    .iter()
                    .all(|item| item.manifest.family == crate::provider::InstrumentFamily::Currency)
                && (!local
                    || self.environment() == Environment::Production
                        && self.journal.rest_spot_baseline().is_some()),
            "invalid delivery recovery scope"
        );
        let started_at = now();

        if local {
            for id in self.journal.requests() {
                let order = self.journal.order(id).context("missing delivery intent")?;
                let listing = instruments
                    .iter()
                    .find(|item| item.manifest.mapping.instrument == order.instrument())
                    .context("delivery order outside scope")?;
                order.verify_production_delivery(listing)?;
                self.recover_fills(self.account_id()?, id, listing, max_pages)
                    .await?;
            }
        }
        let mut cut = self
            .verified_delivery_history(instruments, book, max_age_ns, max_pages)
            .await?;
        cut.history
            .opening_execution_facts(cut.account, &cut.instruments)?;

        anyhow::ensure!(
            cut.full_access || self.environment() == Environment::Production && self.risk.is_none(),
            "delivery account lacks trading access"
        );
        let facts = if self.journal.rest_spot_baseline().is_some() {
            self.verify_delivery_ledger(&cut.history, instruments)?
        } else {
            self.journal
                .retain_rest_spot_baseline(cut.history.clone())?;
            Vec::new()
        };

        if self.environment() == Environment::Production {
            self.extend_production_scope(
                &instruments
                    .iter()
                    .map(|item| item.manifest.mapping.instrument)
                    .collect(),
            )?;
        }
        cut.started_at = started_at;
        Ok((cut, facts))
    }

    pub(crate) fn retain_contract_group(
        &mut self,
        history: crate::history_recovery::ReconciledSpotHistory,
        active: Vec<BrokerOrderObservation>,
        progress: Vec<crate::order_journal::ContractProgress>,
    ) -> anyhow::Result<()> {
        self.journal
            .retain_contract_group(history, active, progress)
    }

    pub(crate) fn retain_partial_contract(
        &mut self,
        history: crate::history_recovery::ReconciledSpotHistory,
        listed: &BrokerOrderObservation,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        self.journal.retain_partial_contract(history, listed)
    }

    pub(crate) fn retain_contract_execution(
        &mut self,
        history: crate::history_recovery::ReconciledSpotHistory,
    ) -> anyhow::Result<Vec<FillReport>> {
        self.journal.retain_contract_execution(history)
    }

    pub(crate) fn retain_observer_opening(
        &mut self,
        history: crate::history_recovery::ReconciledSpotHistory,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.environment() == Environment::Production
                && self.risk.is_none()
                && self.journal.requests().is_empty(),
            "expected production observer without local orders"
        );
        self.journal.retain_rest_spot_baseline(history)
    }

    pub(crate) async fn retain_rest_spot_baseline(
        &mut self,
        verified: &[crate::provider::VerifiedInstrument],
        expected: &crate::accounts::AccountObservation,
        max_pages: usize,
        max_age_ns: u64,
    ) -> anyhow::Result<crate::history_recovery::ReconciledSpotHistory> {
        anyhow::ensure!(
            self.active_requests().await?.is_empty(),
            "active orders prevent history baseline"
        );
        let history = self
            .reconcile_spot_history(verified, max_pages, max_age_ns)
            .await?;
        let current = self.account_observation(verified).await?;
        anyhow::ensure!(
            self.active_requests().await?.is_empty(),
            "active orders prevent history baseline"
        );
        expected.verify_convergence(&current, now(), max_age_ns, max_age_ns)?;
        current.verify_positions(&history.positions)?;
        anyhow::ensure!(
            current.money.len() == 1
                && current.money[0].currency.code.as_str() == "RUB"
                && current.money[0].amount_nanos == history.cash_nanos,
            "history baseline differs from current sandbox balance"
        );
        self.journal.retain_rest_spot_baseline(history.clone())?;
        Ok(history)
    }

    pub(crate) async fn withdrawal_observation(
        &self,
    ) -> anyhow::Result<crate::accounts::WithdrawalObservation> {
        self.client.account_withdrawal(self.journal.account()).await
    }
    pub(crate) async fn verify_no_stops(&self) -> anyhow::Result<()> {
        self.client.account_no_stops(self.journal.account()).await
    }

    // A fresh unencumbered cash cut for account refresh, with the same strict
    // private/REST and native position identity rules as command admission.
    pub(crate) async fn refresh_cash(
        &self,
        verified: &[crate::provider::VerifiedInstrument],
        financial_source: FinancialSource,
        local_positions: &std::collections::HashMap<InstrumentId, rust_decimal::Decimal>,
        max_age_ns: u64,
    ) -> anyhow::Result<(AccountBalance, UnixNanos)> {
        let (balance, at, _) = self
            .refresh_cash_snapshot(verified, financial_source, local_positions, max_age_ns)
            .await?;
        Ok((balance, at))
    }

    pub(crate) async fn refresh_cash_snapshot(
        &self,
        verified: &[crate::provider::VerifiedInstrument],
        financial_source: FinancialSource,
        local_positions: &std::collections::HashMap<InstrumentId, rust_decimal::Decimal>,
        max_age_ns: u64,
    ) -> anyhow::Result<(
        AccountBalance,
        UnixNanos,
        crate::accounts::AccountObservation,
    )> {
        anyhow::ensure!(
            self.account_access().await?.full_access,
            "sandbox full access required"
        );
        anyhow::ensure!(
            self.active_requests().await?.is_empty(),
            "active orders prevent cash refresh"
        );
        self.verify_no_stops().await?;
        let before = self.account_observation(verified).await?;
        let left = self.withdrawal_observation().await?;
        let after = self.account_observation(verified).await?;
        let right = self.withdrawal_observation().await?;
        anyhow::ensure!(
            self.active_requests().await?.is_empty(),
            "active inventory changed during cash refresh"
        );
        self.verify_no_stops().await?;
        let at = now();
        let balance = crate::accounts::unencumbered_cash_balance(
            &before, &left, &after, &right, at, max_age_ns,
        )?;
        financial_source.verify_inventory(&self.journal, &after, false)?;
        after.verify_positions(local_positions)?;
        Ok((balance, at, after))
    }

    // Keep active and unconfirmed requests on the serial path. Both broker
    // and journal must agree that the sandbox account has no working orders.
    fn can_pair_cash_reads(&self, active: &HashSet<String>) -> bool {
        self.environment() == Environment::Sandbox
            && active.is_empty()
            && self.journal.unconfirmed_replacement().is_none()
            && self.journal.pending().is_empty()
    }

    // Bulk reports and stream recovery must resolve the same execution
    // prefixes, including sandbox partial fills missing from GetOrderState.
    pub(crate) async fn refresh_execution_evidence(
        &mut self,
        account: AccountId,
        instruments: &[crate::provider::VerifiedInstrument],
        max_pages: usize,
    ) -> anyhow::Result<(Vec<OrderStatusReport>, Vec<ExecutionFillFact>)> {
        self.reconcile_replacement().await?;
        let before = self.active_requests().await?;
        let mut active = HashSet::new();
        let mut seen = HashSet::new();
        let mut facts = Vec::new();
        let mut orders = Vec::new();
        let requests = self.journal().requests();
        let mut closed = if self.can_pair_cash_reads(&before) {
            Some(self.recover_sandbox_orders(&requests).await?.into_iter())
        } else {
            None
        };

        for id in requests {
            let obs = if let Some(reads) = &mut closed {
                let obs = reads
                    .next()
                    .context("missing closed cash order observation")?;
                anyhow::ensure!(
                    obs.request_id == id && obs.status.is_terminal(),
                    "closed cash order changed during recovery"
                );
                obs
            } else {
                self.recover(id).await?
            };
            let order = self.journal().order(id).context("missing retained order")?;
            let report = crate::reports::order_report(account, order, &obs)?;
            if report.order_status.is_open() {
                active.insert(id.to_string());
            }
            let instrument_id = report.instrument_id;
            orders.push(report);

            if obs.lots_executed == 0 {
                continue;
            }
            let verified = instruments
                .iter()
                .find(|v| v.manifest.mapping.instrument == instrument_id)
                .context("missing verified recovery instrument")?;
            // Final cost evidence is obtained against exactly the refreshed
            // observation. Active partial executions keep their unknown fees.
            if obs.status.is_terminal() {
                self.fills_for_observation(account, id, &obs, verified, max_pages)
                    .await?;
            }

            for fact in self.active_spot_facts(id, verified, max_pages).await? {
                anyhow::ensure!(
                    seen.insert((fact.account_id, fact.instrument_id, fact.trade_id)),
                    "duplicate retained broker execution"
                );
                facts.push(fact);
            }
        }
        let after =
            crate::reconciliation::active_cash_requests(&self.client, &self.journal).await?;
        anyhow::ensure!(
            before == after && after == active,
            "active broker inventory incomplete or changed"
        );
        self.journal().verify_private_recovery_inventory()?;

        Ok((orders, facts))
    }

    pub(crate) async fn active_cash_snapshot(
        &mut self,
        verified: &[crate::provider::VerifiedInstrument],
        financial_source: FinancialSource,
        max_age_ns: u64,
        max_pages: usize,
        facts: &[ExecutionFillFact],
    ) -> anyhow::Result<ActiveCashSnapshot> {
        let active = self.journal.active_execution_venues()?;
        anyhow::ensure!(
            !active.is_empty() && active.len() <= crate::automatic_recovery::MAX_PENDING_ORDERS,
            "unsupported active order count for cash refresh"
        );
        let (observation, history) = self
            .active_inventory(verified, financial_source, max_age_ns, Some(max_pages))
            .await?;
        let history = history.context("missing active cash history")?;
        ActiveCashSnapshot::reconcile(&self.journal, &active, facts, history, observation)
    }

    pub(crate) async fn refresh_active_cash(
        &mut self,
        verified: &[crate::provider::VerifiedInstrument],
        financial_source: FinancialSource,
        local_positions: &std::collections::HashMap<InstrumentId, rust_decimal::Decimal>,
        native: &AccountAny,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<(AccountBalance, Option<AccountState>)> {
        let production = self.environment() == Environment::Production;
        let mut facts = Vec::new();

        for id in self.journal.requests() {
            let order = self.journal.order(id).context("missing retained order")?;
            let instrument = verified
                .iter()
                .find(|row| row.manifest.mapping.instrument == order.instrument())
                .context("missing verified instrument for active cash")?;
            facts.extend(self.retained_execution_facts(id, instrument)?);
        }
        let ActiveCashSnapshot {
            history,
            inventory: observation,
            balance,
        } = self
            .active_cash_snapshot(verified, financial_source, max_age_ns, max_pages, &facts)
            .await?;
        anyhow::ensure!(
            &history.positions == local_positions,
            "historical positions differ from native active cash scope"
        );
        let mut event = crate::recovery::reported_cash_event(
            native,
            balance,
            observation.portfolio_window.received_at,
            production,
        )?;

        if production && let Some(event) = event.as_mut() {
            history.attach_cash_postings(event)?;
            history.attach_bond_values(event, verified, &observation, max_age_ns, &facts)?;
            self.journal.retain_spot_income(&history)?;
        }
        Ok((balance, event))
    }

    pub(crate) fn retain_spot_income(
        &mut self,
        history: &crate::history_recovery::ReconciledSpotHistory,
    ) -> anyhow::Result<()> {
        self.journal.retain_spot_income(history)
    }

    pub(crate) async fn production_cash_history_event(
        &mut self,
        native: &AccountAny,
        instruments: &[crate::provider::VerifiedInstrument],
        local_positions: &std::collections::HashMap<InstrumentId, rust_decimal::Decimal>,
        balance: AccountBalance,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<AccountState> {
        anyhow::ensure!(
            self.client.environment() == Environment::Production
                && self.journal.pending().is_empty(),
            "production cash history requires a reconciled account without active orders"
        );
        let mut facts = Vec::new();

        for id in self.journal.requests() {
            let order = self.journal.order(id).context("missing retained order")?;
            let instrument = instruments
                .iter()
                .find(|row| row.manifest.mapping.instrument == order.instrument())
                .context("missing verified cash history instrument")?;
            facts.extend(self.retained_execution_facts(id, instrument)?);
        }
        let (history, inventory) = self
            .reconcile_spot_snapshot(instruments, max_pages, max_age_ns)
            .await?;
        self.journal
            .rest_spot_baseline()
            .context("missing opening cash history")?
            .verify_retained_extension(&history, &facts, &std::collections::HashSet::new())?;
        anyhow::ensure!(
            &history.positions == local_positions
                && balance.total.as_decimal()
                    == rust_decimal::Decimal::try_from_i128_with_scale(history.cash_nanos, 9)?,
            "production cash or holdings changed during history verification"
        );
        let mut event = crate::recovery::reported_cash_event(
            native,
            balance,
            inventory.portfolio_window.received_at,
            true,
        )?
        .context("missing verified cash event")?;
        history.attach_cash_postings(&mut event)?;
        history.attach_bond_values(&mut event, instruments, &inventory, max_age_ns, &facts)?;
        self.journal.retain_spot_income(&history)?;
        Ok(event)
    }

    /// Verify the broker-side inventory of a retained account with active
    /// spot orders, including independent blocked balances. This does not
    /// establish native account ownership or permission to place orders.
    pub(crate) async fn verify_active_recovery_inventory(
        &mut self,
        verified: &[crate::provider::VerifiedInstrument],
        financial_source: FinancialSource,
        max_age_ns: u64,
    ) -> anyhow::Result<crate::accounts::AccountObservation> {
        let (inventory, _) = self
            .active_inventory(verified, financial_source, max_age_ns, None)
            .await?;
        Ok(inventory)
    }

    async fn active_inventory(
        &mut self,
        verified: &[crate::provider::VerifiedInstrument],
        financial_source: FinancialSource,
        max_age_ns: u64,
        history_pages: Option<usize>,
    ) -> anyhow::Result<(
        crate::accounts::AccountObservation,
        Option<crate::history_recovery::ReconciledSpotHistory>,
    )> {
        let access = self.account_access().await?;
        anyhow::ensure!(access.full_access, "sandbox full access required");
        let mut active = std::collections::HashSet::new();
        let mut reserved = std::collections::HashMap::<_, i64>::new();
        let mut buys = Vec::new();
        let mut bond_buys = Vec::new();
        let mut active_cuts = Vec::new();
        // Membership alone is insufficient: an order may execute further
        // without leaving GetOrders. Refresh before and after the wallet cut.
        for id in self.journal.pending() {
            self.recover(id).await?;
        }

        for id in self.journal.requests() {
            let order = self
                .journal
                .order(id)
                .context("missing retained recovery order")?;
            let obs = self
                .journal
                .latest(id)
                .context("missing retained recovery observation")?;

            if obs.status.is_terminal() {
                continue;
            }
            let instrument = verified
                .iter()
                .find(|v| order.matches_listing(v))
                .context("unverified active instrument")?;
            anyhow::ensure!(
                matches!(
                    instrument.manifest.family,
                    crate::provider::InstrumentFamily::Share
                        | crate::provider::InstrumentFamily::Fund
                ) || order.production_bond_nominal().is_some()
                    && self.client.environment() == Environment::Production,
                "active non-spot recovery unsupported"
            );
            anyhow::ensure!(
                active.insert(id.to_string()),
                "duplicate active recovery request"
            );
            active_cuts.push((id, obs.clone(), self.journal.complete_execution_prefix(id)?));
            if order.side() == OrderSide::Sell {
                let units = order.remaining_spot_units(obs, instrument)?;
                let value = reserved.entry(order.instrument()).or_default();
                *value = value
                    .checked_add(units)
                    .context("reserved security quantity overflow")?;
            } else {
                anyhow::ensure!(order.side() == OrderSide::Buy, "unsupported recovery side");
                if order.production_bond_nominal().is_some() {
                    bond_buys.push(id);
                } else {
                    buys.push((id, order.remaining_spot_buy_notional(obs, instrument)?));
                }
            }
        }
        anyhow::ensure!(
            !active.is_empty(),
            "active recovery requires retained active orders"
        );
        anyhow::ensure!(
            crate::reconciliation::active_cash_requests(&self.client, &self.journal).await?
                == active,
            "active broker recovery inventory differs"
        );
        self.verify_no_stops().await?;
        let before = self.account_observation(verified).await?;
        let left = self.withdrawal_observation().await?;
        // Reuse the opening inventory and the final replay inventory for
        // the wallet comparison. The outer order and stop checks bracket both
        // withdrawal reads, both operations reads and all execution proofs.
        let (after, history) = if let Some(max_pages) = history_pages {
            let start = SpotHistoryStart {
                opened_at: access.opened_at.context("account opening time missing")?,
                active: &active,
                before: &before,
                max_age_ns,
            };
            let (history, inventory, _) = self
                .read_spot_history(verified, max_pages, &HashSet::new(), start)
                .await?;
            (inventory, Some(history))
        } else {
            (self.account_observation(verified).await?, None)
        };
        let right = self.withdrawal_observation().await?;

        for (id, prior, prefix) in active_cuts {
            let current = self.recover(id).await?;
            anyhow::ensure!(
                crate::class_recovery::same_working_order(&prior, &current)
                    && self.journal.complete_execution_prefix(id)? == prefix,
                "active order execution or commission changed during financial recovery"
            );
        }
        anyhow::ensure!(
            crate::reconciliation::active_cash_requests(&self.client, &self.journal).await?
                == active,
            "active broker inventory changed during recovery"
        );
        self.verify_no_stops().await?;
        let checked_at = now();
        crate::accounts::verify_recovery_wallet_components(
            &before, &left, &after, &right, checked_at, max_age_ns,
        )?;
        self.journal.verify_private_recovery_inventory()?;
        financial_source.verify_inventory(&self.journal, &after, true)?;
        for holding in &after.holdings {
            anyhow::ensure!(
                holding.unblocked >= 0 && holding.quantity >= 0,
                "short spot holding in recovery inventory"
            );
            let expected = reserved.remove(&holding.instrument).unwrap_or(0);
            anyhow::ensure!(
                holding.blocked == expected,
                "blocked security units differ from retained sell orders"
            );
        }
        anyhow::ensure!(
            reserved.is_empty(),
            "retained sell order has no matching blocked holding"
        );
        let blocked = after.blocked_money.iter().try_fold(0_i128, |sum, m| {
            sum.checked_add(m.amount_nanos)
                .context("blocked cash overflow")
        })?;

        for id in bond_buys {
            let references = self
                .bonds
                .as_ref()
                .context("missing production bond reference service")?;
            let order = self
                .journal
                .order(id)
                .context("missing retained bond buy")?;
            let observation = self
                .journal
                .latest(id)
                .context("missing retained bond observation")?;
            let remaining = references.buy_reservation(
                order,
                observation,
                before.positions_window.started_at,
                checked_at,
            )?;
            buys.push((id, remaining));
        }

        if buys.len() > 1 {
            crate::recovery::verify_aggregate_buy_reservation(&buys, blocked)?;
        } else if let Some(evidence) = crate::recovery::verify_buy_reservation(&buys, blocked)? {
            log::debug!(
                "Scoped buy reservation {}: observed={} remaining_notional={} unexplained={}",
                evidence.request_id,
                evidence.observed_blocked_nanos,
                evidence.remaining_limit_notional_nanos,
                evidence.unexplained_nanos
            );
        }
        Ok((after, history))
    }

    /// Bounded cash-equity sandbox submission with explicit native command,
    /// refreshed instrument metadata and broker own-funds/position limits.
    /// Only one unresolved order at a time is admitted. This is an opt-in
    /// standalone command path, not a replacement for engine risk admission.
    pub async fn submit_cash_command(
        &mut self,
        command: &SubmitOrder,
        manifest: &crate::provider::InstrumentManifest,
        book: &TermsBook,
        max_age_ns: u64,
    ) -> anyhow::Result<BrokerOrderObservation> {
        let order = self
            .prepare_cash_command(
                command,
                command.ts_init,
                CashReference::Initial(manifest),
                book,
                max_age_ns,
                &HashSet::new(),
            )
            .await?;
        let slot = self
            .reserve_dispatch(
                &order,
                max_age_ns,
                Some(book),
                Some((command.ts_init, max_age_ns)),
            )
            .await?;
        self.submit_after_admission(order, max_age_ns, Some(slot), None, || Ok(()))
            .await
    }

    pub(crate) async fn prepare_cash_limits(
        &self,
        remaining: &[Arc<SubmitOrder>],
        instruments: &[crate::provider::VerifiedInstrument],
        book: &TermsBook,
        max_age_ns: u64,
        working: &HashSet<String>,
    ) -> anyhow::Result<(PreparedOrder, CashListBudget)> {
        use crate::risk::OrderFunding;

        let first = remaining.first().context("missing cash list head")?;
        let reference_for = |id| {
            instruments
                .iter()
                .find(|item| item.manifest.mapping.instrument == id)
                .context("cash list member outside verified inventory")
        };
        let reference = reference_for(first.instrument_id)?;
        let mixed = remaining
            .iter()
            .any(|leg| leg.instrument_id != first.instrument_id);
        let mut seen = HashSet::new();
        let list = first
            .order_init
            .order_list_id
            .context("missing cash list identity")?;
        anyhow::ensure!(
            self.journal.rest_spot_baseline().is_some()
                && remaining.len() + working.len() <= crate::automatic_recovery::MAX_PENDING_ORDERS
                && matches!(
                    reference.manifest.family,
                    crate::provider::InstrumentFamily::Share
                        | crate::provider::InstrumentFamily::Fund
                ),
            "cash list requires a reconciled share or fund account with recovery capacity"
        );
        self.verify_cash_list_members(
            first.strategy_id,
            remaining.iter().map(|leg| leg.instrument_id),
        )?;
        let mut budget = CashListBudget::default();
        // Working principal is already excluded from free cash. Reserve fees
        // separately as a broker may block principal alone.
        for id in self.journal.pending() {
            let peer = self
                .journal
                .order(id)
                .context("missing working cash limit")?;
            let estimate = self
                .client
                .cash_order_estimate(peer, OrderFunding::OwnFunds, peer.lots())
                .await?;

            if self.environment() == Environment::Production {
                if peer.production_bond_nominal().is_some() {
                    let reference = self.bond_reference(peer.instrument(), now(), None)?;
                    crate::production_bonds::verify_accrued(&reference, peer, &estimate)?;
                }
                budget.record_estimate(peer, &estimate)?;
            }
            budget.include(estimate.commission, 0)?;
        }

        // Refresh each distinct listing before reserving the remaining orders.
        // On the next dispatch the previous reservation must already be visible.
        let verified = self
            .cash_admission_reference(first, CashReference::Retained(reference), book, working)
            .await?;
        let mut head = None;

        for leg in remaining {
            let mut wire = leg.as_ref().clone();
            anyhow::ensure!(
                wire.order_init.order_list_id.take() == Some(list)
                    && if mixed {
                        seen.insert(wire.instrument_id)
                            && wire.instrument_id.venue == first.instrument_id.venue
                    } else {
                        wire.order_init.order_side == first.order_init.order_side
                    }
                    && wire.strategy_id == first.strategy_id
                    && self
                        .journal
                        .request_for_client(wire.client_order_id)
                        .is_none()
                    && self.journal.proves_not_dispatched(wire.command_id),
                "cash list changed before preparation"
            );
            let refreshed;
            let item = if leg.instrument_id == first.instrument_id {
                &verified
            } else {
                let retained = reference_for(leg.instrument_id)?;
                refreshed = self
                    .cash_admission_reference(leg, CashReference::Retained(retained), book, working)
                    .await?;
                &refreshed
            };
            let order = self.cash_order_from_reference(
                &wire,
                wire.ts_init,
                item,
                book,
                max_age_ns,
                working,
            )?;
            anyhow::ensure!(
                order.instruction() == crate::orders::OrderInstruction::LimitDay,
                "cash list requires DAY limits"
            );

            if mixed {
                self.verify_cash_session(&item.manifest.mapping, &order, true)
                    .await?;
            }
            let (_, estimate) = tokio::try_join!(
                crate::risk::check_own_lots(&self.client, &order, Currency::RUB()),
                self.client
                    .cash_order_estimate(&order, OrderFunding::OwnFunds, order.lots()),
            )?;
            self.verify_cash_working(working).await?;

            if self.environment() == Environment::Production {
                budget.record_estimate(&order, &estimate)?;
            }

            match order.side() {
                OrderSide::Buy => budget.include(estimate.required_buy_cash(&order)?, 0)?,
                OrderSide::Sell => {
                    // A distinct sale is checked against its own holding in verify_inventory.
                    let units = if order.instrument() == first.instrument_id {
                        order.native_units(order.lots())?
                    } else {
                        0
                    };
                    budget.include(estimate.commission, units)?;
                }
            }

            if head.is_none() {
                head = Some(order);
            } else if mixed || self.environment() == Environment::Production {
                budget.tail.push(order);
            }
        }
        Ok((head.context("empty cash list")?, budget))
    }

    pub(crate) async fn prepare_cash_command(
        &self,
        command: &SubmitOrder,
        command_at: UnixNanos,
        reference: CashReference<'_>,
        book: &TermsBook,
        max_age_ns: u64,
        working: &HashSet<String>,
    ) -> anyhow::Result<PreparedOrder> {
        let verified = self
            .cash_admission_reference(command, reference, book, working)
            .await?;
        let order = self
            .cash_order_from_reference(command, command_at, &verified, book, max_age_ns, working)?;
        crate::risk::check_own_lots(&self.client, &order, Currency::RUB()).await?;
        self.verify_cash_working(working).await?;
        Ok(order)
    }

    async fn verify_cash_working(&self, working: &HashSet<String>) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.active_requests().await? == *working,
            "unexpected active broker orders during admission"
        );
        Ok(())
    }

    async fn cash_admission_reference(
        &self,
        command: &SubmitOrder,
        reference: CashReference<'_>,
        book: &TermsBook,
        working: &HashSet<String>,
    ) -> anyhow::Result<crate::provider::VerifiedInstrument> {
        use crate::provider::InstrumentFamily;

        let manifest = match reference {
            CashReference::Initial(manifest) => manifest,
            CashReference::Retained(item) => &item.manifest,
        };
        anyhow::ensure!(
            self.journal
                .request_for_client(command.client_order_id)
                .is_none(),
            "existing submission must be recovered"
        );
        let production_bond = self.client.environment() == Environment::Production
            && manifest.family == InstrumentFamily::Bond;
        anyhow::ensure!(
            matches!(
                manifest.family,
                InstrumentFamily::Share | InstrumentFamily::Fund
            ) || production_bond,
            "unsupported cash order instrument"
        );
        self.journal.require_consistent_executions()?;

        for id in self.journal.requests() {
            let obs = self
                .journal
                .latest(id)
                .context("unknown retained order outcome")?;

            if obs.status.is_terminal() {
                anyhow::ensure!(
                    obs.lots_executed == 0 || self.journal.matched_costs(id).is_some(),
                    "unresolved execution costs block new admission"
                );
            } else {
                anyhow::ensure!(
                    working.contains(&id.to_string())
                        && obs.status == crate::orders::BrokerOrderStatus::New
                        && obs.lots_executed == 0,
                    "unconfirmed or partially filled order blocks new admission"
                );
            }
        }
        anyhow::ensure!(
            self.journal
                .pending()
                .iter()
                .map(ToString::to_string)
                .collect::<HashSet<_>>()
                == *working,
            "unresolved retained order blocks new admission"
        );
        self.verify_cash_working(working).await?;
        let access = self.account_access().await?;
        anyhow::ensure!(access.full_access, "sandbox account lacks full access");
        let verified = match reference {
            CashReference::Initial(manifest) => {
                self.client.verify_instrument(manifest, book).await?
            }
            CashReference::Retained(item) => item.refreshed(&self.client, book).await?,
        };
        Ok(verified)
    }

    fn cash_order_from_reference(
        &self,
        command: &SubmitOrder,
        command_at: UnixNanos,
        verified: &crate::provider::VerifiedInstrument,
        book: &TermsBook,
        max_age_ns: u64,
        working: &HashSet<String>,
    ) -> anyhow::Result<PreparedOrder> {
        use nautilus_model::financial::QuoteConvention;

        use crate::provider::InstrumentFamily;

        let manifest = &verified.manifest;
        let production_bond = self.client.environment() == Environment::Production
            && manifest.family == InstrumentFamily::Bond;
        let at = now();
        let terms = book.resolve(manifest.mapping.instrument, at, at)?;
        anyhow::ensure!(
            (matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit)
                || production_bond
                    && matches!(terms.money.quotation,
                QuoteConvention::CleanPercent { nominal_currency, nominal_fx: None, .. }
                    if nominal_currency == Currency::RUB()))
                && terms.money.currency.code.as_str() == "RUB",
            "only RUB cash orders admitted"
        );
        let mut order = PreparedOrder::from_command(
            self.journal.account(),
            command,
            verified,
            terms,
            at,
            max_age_ns,
        )?;

        if production_bond {
            anyhow::ensure!(
                command.ts_init <= command_at,
                "bond admission predates command"
            );
            self.verify_bond_reference(verified, at, command_at)?;
            order = order.with_production_bond_nominal(verified.production_bond_nominal()?)?;
        }

        if self.client.environment() == Environment::Production || !working.is_empty() {
            anyhow::ensure!(
                order.instruction() == crate::orders::OrderInstruction::LimitDay
                    || order.instruction().is_immediate_limit()
                        && working.is_empty()
                        && !production_bond
                        && self
                            .risk
                            .as_ref()
                            .is_some_and(|risk| risk.allow_immediate_limits),
                "cash admission requires a DAY limit or an authorized standalone IOC/FOK"
            );
        }

        for id in self.journal.pending() {
            let peer = self
                .journal
                .order(id)
                .context("missing working cash order")?;

            if peer.instrument() == order.instrument() || peer.uid() == order.uid() {
                self.journal.verify_cash_peer(peer, &order)?;
            }
        }
        Ok(order)
    }

    pub(crate) fn mixed_cash_policy(
        &self,
    ) -> Option<&crate::production_risk::ProductionAdmissionRisk> {
        self.risk
            .as_ref()
            .filter(|risk| risk.allow_mixed_cash_lists)
    }

    pub(crate) fn verify_cash_list_members(
        &self,
        strategy: StrategyId,
        instruments: impl ExactSizeIterator<Item = InstrumentId> + Clone,
    ) -> anyhow::Result<()> {
        let count = instruments.len();
        let first = instruments.clone().next().context("empty cash list")?;

        if instruments.clone().all(|id| id == first) {
            return self.verify_cash_list_scope(first, strategy, count);
        }
        let mut distinct = HashSet::new();

        for id in instruments {
            anyhow::ensure!(
                id.venue == first.venue && distinct.insert(id),
                "invalid mixed list instrument"
            );
            self.verify_cash_group_scope(id, strategy)?;
        }

        if self.environment() == Environment::Production {
            let risk = self
                .mixed_cash_policy()
                .context("production mixed lists disabled")?;
            self.verify_production_capacity(
                risk,
                &self.journal.pending(),
                distinct.into_iter().map(|id| (id, 1)),
            )?;
        }
        Ok(())
    }

    pub(crate) fn verify_cash_list_scope(
        &self,
        instrument: InstrumentId,
        strategy: StrategyId,
        count: usize,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(count > 0, "empty cash list");

        self.verify_cash_group_scope(instrument, strategy)?;

        if let Some(risk) = self.risk.as_ref() {
            self.verify_production_capacity(
                risk,
                &self.journal.pending(),
                Some((instrument, count)),
            )?;
        }
        Ok(())
    }

    pub(crate) fn verify_cash_group_scope(
        &self,
        instrument: InstrumentId,
        strategy: StrategyId,
    ) -> anyhow::Result<()> {
        if self.environment() == Environment::Sandbox {
            return Ok(());
        }
        let risk = self
            .risk
            .as_ref()
            .context("missing production cash risk profile")?;
        anyhow::ensure!(
            risk.allow_order_lists
                && risk.exposure.is_some()
                && risk.validate_list_policy().is_ok()
                && risk.profile.strategy_id == strategy
                && risk.profile.limits.contains_key(&instrument)
                && self.journal.production_scope().contains(&instrument),
            "production cash list outside explicit risk scope"
        );
        Ok(())
    }

    fn check_production_list(
        &self,
        strategy: StrategyId,
        order: &PreparedOrder,
        snapshot: &crate::accounts::AccountObservation,
        at: UnixNanos,
        max_age_ns: u64,
        budget: &CashListBudget,
    ) -> anyhow::Result<()> {
        let members = std::iter::once(order)
            .chain(&budget.tail)
            .collect::<Vec<_>>();
        self.verify_cash_list_members(strategy, members.iter().map(|leg| leg.instrument()))?;
        let risk = self
            .risk
            .as_ref()
            .context("missing production cash risk profile")?;
        let (_, event) = order
            .list_submission()
            .context("missing production list event")?;
        anyhow::ensure!(
            event.strategy_id == strategy
                && event.account_id == self.account_id()?
                && self.journal.proves_not_dispatched(order.request_id())
                && self
                    .journal
                    .request_for_client(order.client_order_id())
                    .is_none()
                && order.production_bond_nominal().is_none()
                && order.price_unit() == crate::orders::PriceUnit::Currency
                && order.short_strategy.is_none(),
            "invalid production cash list head"
        );

        for leg in &members {
            risk.check_order_value(leg, None)?;
        }

        if !order.list_tail.is_empty() {
            anyhow::ensure!(
                order.list_tail.len() == budget.tail.len()
                    && order.list_tail.iter().zip(&budget.tail).all(
                        |((client, _, request), next)| *client == next.client_order_id()
                            && *request == next.request_id()
                    ),
                "production list estimate differs from retained sequence"
            );
        }

        if budget
            .tail
            .iter()
            .any(|next| next.instrument() != order.instrument())
        {
            return self
                .check_mixed_cash_budget(strategy, &members, snapshot, at, max_age_ns, budget);
        }
        let mut units = order.native_units(order.lots())?;
        let mut purchases = Vec::new();
        let mut ids = HashSet::from([order.request_id()]);
        let mut clients = HashSet::from([order.client_order_id()]);

        for id in self.journal.pending() {
            let peer = self
                .journal
                .order(id)
                .context("missing working cash list peer")?;
            anyhow::ensure!(
                ids.insert(id) && clients.insert(peer.client_order_id()),
                "duplicate cash list peer"
            );

            if peer.instrument() == order.instrument() || peer.uid() == order.uid() {
                self.journal.verify_cash_peer(peer, order)?;
                units = units
                    .checked_add(peer.native_units(peer.lots())?)
                    .context("cash list quantity overflow")?;
            }

            if peer.side() == OrderSide::Buy {
                purchases.push(budget.cost(id)?);
            }
        }
        let mut purchase = if order.side() == OrderSide::Buy {
            Some(PurchaseBudget {
                proposed: budget.cost(order.request_id())?,
                peers: purchases,
                sale_fees: budget.sale_fees.clone(),
            })
        } else {
            None
        };
        // Apply the single-order gate to the exact set of already working
        // peers before including requests that have not yet been dispatched.
        self.check_production_risk(strategy, order, snapshot, at, max_age_ns, purchase.as_ref())?;
        let adjusted = risk
            .profile
            .performance_snapshot(snapshot, self.journal.confirmed_transfers())?;
        let snapshot = adjusted.as_ref();

        for next in &budget.tail {
            self.journal.verify_cash_peer(order, next)?;
            anyhow::ensure!(
                ids.insert(next.request_id())
                    && clients.insert(next.client_order_id())
                    && self.journal.proves_not_dispatched(next.request_id())
                    && self
                        .journal
                        .request_for_client(next.client_order_id())
                        .is_none()
                    && next.terms_id() == order.terms_id()
                    && next.account() == order.account()
                    && next.prepared_at() <= at
                    && at.as_u64() - next.prepared_at().as_u64() <= max_age_ns,
                "invalid production cash list continuation"
            );
            risk.profile
                .check(strategy, next, snapshot, at, max_age_ns, units)?;
            units = units
                .checked_add(next.native_units(next.lots())?)
                .context("cash list quantity overflow")?;

            if let Some(total) = &mut purchase {
                total.peers.push(budget.cost(next.request_id())?);
            }
        }
        risk.profile.check_equity(snapshot, budget.fees)?;
        risk.check_cost(order, snapshot, purchase.as_ref())
    }

    // Distinct listings share cash and gross exposure, never units. Reuse
    // the single-order gate for each listing against the same working set.
    fn check_mixed_cash_budget(
        &self,
        strategy: StrategyId,
        members: &[&PreparedOrder],
        snapshot: &crate::accounts::AccountObservation,
        at: UnixNanos,
        max_age_ns: u64,
        budget: &CashListBudget,
    ) -> anyhow::Result<()> {
        use crate::provider::InstrumentFamily;

        let risk = self
            .mixed_cash_policy()
            .context("production mixed lists disabled")?;
        let mut requests = HashSet::new();
        let mut clients = HashSet::new();
        let mut uids = HashSet::new();
        let mut positions = HashSet::new();
        let mut working = Vec::new();
        let mut sale_fees = HashMap::new();

        for id in self.journal.pending() {
            let peer = self
                .journal
                .order(id)
                .context("missing working cash list peer")?;

            if peer.side() == OrderSide::Buy {
                working.push(budget.cost(id)?);
            } else {
                sale_fees.insert(
                    id,
                    *budget
                        .sale_fees
                        .get(&id)
                        .context("missing working sale estimate")?,
                );
            }
        }
        let mut purchases = Vec::new();

        for &leg in members {
            let listing = leg.listing.as_ref().context("missing mixed listing")?;
            anyhow::ensure!(
                requests.insert(leg.request_id())
                    && clients.insert(leg.client_order_id())
                    && uids.insert(leg.uid())
                    && positions.insert(listing.position_uid())
                    && matches!(
                        leg.family(),
                        Some(InstrumentFamily::Share | InstrumentFamily::Fund)
                    )
                    && leg.instruction() == crate::orders::OrderInstruction::LimitDay
                    && leg.price_unit() == crate::orders::PriceUnit::Currency
                    && leg.production_bond_nominal().is_none()
                    && leg.short_strategy.is_none()
                    && leg.reduction.is_none()
                    && leg.release_submission().is_none()
                    && leg.bracket_submission.is_none()
                    && leg.prepared_at() <= at
                    && at.as_u64() - leg.prepared_at().as_u64() <= max_age_ns
                    && self.journal.proves_not_dispatched(leg.request_id())
                    && self
                        .journal
                        .request_for_client(leg.client_order_id())
                        .is_none(),
                "invalid production mixed list member"
            );
            let proposal = if leg.side() == OrderSide::Buy {
                let proposed = budget.cost(leg.request_id())?;
                purchases.push((leg, proposed));
                Some(PurchaseBudget {
                    proposed,
                    peers: working.clone(),
                    sale_fees: sale_fees.clone(),
                })
            } else {
                let units = leg.native_units(leg.lots())?;
                anyhow::ensure!(
                    leg.spot_holding(snapshot)?
                        .is_some_and(|row| row.unblocked >= units),
                    "insufficient unblocked units for mixed list sale"
                );
                None
            };
            self.check_production_risk(strategy, leg, snapshot, at, max_age_ns, proposal.as_ref())?;
        }
        let adjusted = risk
            .profile
            .performance_snapshot(snapshot, self.journal.confirmed_transfers())?;
        risk.profile.check_equity(&adjusted, budget.fees)?;
        // The first buy can follow one or more sales. Never credit those
        // proceeds or subtract their quantities from the account exposure.
        if let Some((purchase, proposed)) = purchases.pop() {
            working.extend(purchases.into_iter().map(|(_, cost)| cost));
            risk.check_cost(
                purchase,
                &adjusted,
                Some(&PurchaseBudget {
                    proposed,
                    peers: working,
                    sale_fees,
                }),
            )?;
        }
        Ok(())
    }

    fn verify_production_capacity(
        &self,
        risk: &crate::production_risk::ProductionAdmissionRisk,
        pending: &[UUID4],
        submitting: impl IntoIterator<Item = (InstrumentId, usize)>,
    ) -> anyhow::Result<()> {
        let mut total = pending.len();
        let mut counts = HashMap::<InstrumentId, usize>::new();

        for (instrument, count) in submitting {
            total = total
                .checked_add(count)
                .context("working order count overflow")?;
            *counts.entry(instrument).or_default() += count;
        }
        anyhow::ensure!(
            total <= risk.max_working_orders,
            "production working order limit reached"
        );

        for id in pending {
            let order = self.journal.order(*id).context("missing working order")?;
            *counts.entry(order.instrument()).or_default() += 1;
        }
        anyhow::ensure!(
            counts
                .values()
                .all(|count| *count <= risk.max_working_orders_per_instrument),
            "production working order limit per instrument reached"
        );
        Ok(())
    }

    pub(crate) fn verify_working_scope(
        &self,
        pending: &[UUID4],
        snapshots: &[(UUID4, OrderAny)],
        submitting: Option<InstrumentId>,
    ) -> anyhow::Result<()> {
        use nautilus_model::orders::Order;

        if self.environment() == Environment::Production {
            let risk = self
                .risk
                .as_ref()
                .context("missing production cash risk profile")?;
            self.verify_production_capacity(risk, pending, submitting.map(|id| (id, 1)))?;
            anyhow::ensure!(
                snapshots.iter().all(|(id, order)| !pending.contains(id)
                    || order.strategy_id() == risk.profile.strategy_id
                        && risk.profile.limits.contains_key(&order.instrument_id())),
                "working orders outside production profile"
            );
        }
        Ok(())
    }

    pub(crate) fn check_production_risk(
        &self,
        strategy: StrategyId,
        order: &PreparedOrder,
        snapshot: &crate::accounts::AccountObservation,
        at: UnixNanos,
        max_age_ns: u64,
        estimate: Option<&PurchaseBudget>,
    ) -> anyhow::Result<()> {
        if self.client.environment() == Environment::Production {
            let risk = self
                .risk
                .as_ref()
                .context("missing production cash risk profile")?;

            if order.is_production_delivery() {
                anyhow::ensure!(
                    self.require_exchange_session
                        && self.permits_delivery(order.instruction())
                        && order.direct_submission().is_some()
                        && self
                            .journal
                            .production_scope()
                            .contains(&order.instrument())
                        && self.journal.confirmed_transfers().is_some()
                        && risk.max_working_orders == 1
                        && snapshot.holdings.is_empty(),
                    "delivery requires exclusive reconciled production scope"
                );
            }
            let adjusted = if order.side() == OrderSide::Buy {
                Some(
                    risk.profile
                        .performance_snapshot(snapshot, self.journal.confirmed_transfers())?,
                )
            } else {
                None
            };
            let snapshot = adjusted.as_deref().unwrap_or(snapshot);

            if order.instruction().is_immediate_limit() {
                let account = self.account_id()?;
                anyhow::ensure!(
                    risk.allow_immediate_limits
                        && risk.exposure.is_some()
                        && order.is_cash_immediate_limit()
                        && order
                            .direct_submission()
                            .or_else(|| order.release_submission())
                            .is_some_and(|event| event.strategy_id == strategy
                                && event.account_id == account)
                        && self.journal.pending().is_empty(),
                    "immediate production limit requires explicit authorization and exclusive routing"
                );
            }

            if order.has_reprice_book() {
                let window = self
                    .max_reprice_book_age_ns
                    .context("production repricing disabled")?;
                crate::production_risk::ProductionAdmissionRisk::validate_repricing(
                    window,
                    max_age_ns,
                    risk.exposure,
                )?;
                order.verify_reprice_account(self.account_id()?)?;
                order.verify_reprice_age(at, window)?;
            }

            let bond = if order.production_bond_nominal().is_some() {
                Some(self.bond_reference(order.instrument(), at, Some(order.prepared_at()))?)
            } else {
                None
            };
            risk.check_order_value(order, bond.as_ref())?;
            let target = self.journal.request_for_client(order.client_order_id());
            let pending = self.journal.pending();
            let peers = pending
                .iter()
                .copied()
                .filter(|id| Some(*id) != target)
                .collect::<Vec<_>>();
            self.verify_production_capacity(risk, &peers, Some((order.instrument(), 1)))?;

            if !peers.is_empty() {
                self.journal.verify_working_limits(&pending)?;
            }
            let mut buys = HashSet::new();
            let mut sales = HashSet::new();
            // The journal requires one side and one UID per working instrument.
            // Recheck aggregate quantities even on listings other than the target.
            let mut working = HashMap::<InstrumentId, i64>::new();

            for id in peers {
                let peer = self.journal.order(id).context("missing working order")?;
                if peer.instrument() == order.instrument() || peer.uid() == order.uid() {
                    self.journal.verify_cash_peer(peer, order)?;
                }
                let units = working.entry(peer.instrument()).or_default();

                if order.side() == OrderSide::Buy {
                    risk.profile
                        .check(strategy, peer, snapshot, at, max_age_ns, *units)?;
                    if peer.side() == OrderSide::Buy {
                        if peer.production_bond_nominal().is_some() {
                            self.bond_reference(peer.instrument(), at, Some(order.prepared_at()))?;
                        }
                        buys.insert(id);
                    } else {
                        sales.insert(id);
                    }
                }
                *units = units
                    .checked_add(peer.native_units(peer.lots())?)
                    .context("working position overflow")?;
            }

            let working_units = working
                .get(&order.instrument())
                .copied()
                .unwrap_or_default();
            risk.profile
                .check(strategy, order, snapshot, at, max_age_ns, working_units)?;

            if let Some(budget) = estimate {
                anyhow::ensure!(
                    budget.peers.len() == buys.len()
                        && budget.peers.iter().all(|cost| buys.remove(&cost.request))
                        && budget.sale_fees.len() == sales.len()
                        && budget.sale_fees.keys().all(|id| sales.contains(id)),
                    "working purchase estimates differ from retained orders"
                );
            }
            risk.check_cost(order, snapshot, estimate)?;
        }
        Ok(())
    }

    pub(crate) fn retained_release_submission(
        &self,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        let journal = self.journal();
        journal.require_consistent_executions()?;
        let request = report
            .client_order_id
            .and_then(|id| journal.request_for_client(id))
            .context("missing retained release identity")?;
        let order = journal
            .order(request)
            .context("missing retained release intent")?;
        let Some(event) = journal.submission_intent(request)?.release_submission() else {
            return Ok(None);
        };
        let observed = journal
            .latest(request)
            .context("missing broker observation for release")?;
        let mut expected = crate::reports::order_report(self.account_id()?, order, observed)?;
        // A report gets a fresh UUID on each projection of the same observation.
        expected.report_id = report.report_id;
        anyhow::ensure!(
            &expected == report && event.account_id == report.account_id,
            "release submission differs from broker report"
        );
        Ok(Some(event))
    }

    pub(crate) async fn verify_cash_session(
        &self,
        mapping: &crate::market::MarketMapping,
        order: &PreparedOrder,
        released: bool,
    ) -> anyhow::Result<()> {
        if released
            || self.require_exchange_session
            || self.client.environment() == Environment::Production
        {
            anyhow::ensure!(
                mapping.instrument == order.instrument() && mapping.uid == order.uid(),
                "cash session mapping differs from prepared order"
            );
            self.client
                .trading_status(mapping)
                .await?
                .require_exchange_order(order.instruction())?;
        }
        Ok(())
    }

    async fn verify_cash_buy_cost(
        &self,
        order: &PreparedOrder,
        available: Money,
    ) -> anyhow::Result<Option<ProductionOrderPreview>> {
        if order.side() == OrderSide::Buy {
            let estimate = self
                .client
                .cash_order_estimate(order, crate::risk::OrderFunding::OwnFunds, order.lots())
                .await?;
            anyhow::ensure!(
                estimate.required_buy_cash(order)? <= available,
                "purchase including commission exceeds own cash"
            );
            return Ok(Some(estimate));
        }
        Ok(None)
    }

    pub(crate) async fn verify_production_buy_cost(
        &self,
        order: &PreparedOrder,
        available: Money,
    ) -> anyhow::Result<Option<PurchaseBudget>> {
        if self.environment() == Environment::Sandbox {
            return Ok(None);
        }
        let Some(estimate) = self.verify_cash_buy_cost(order, available).await? else {
            return Ok(None);
        };

        if order.production_bond_nominal().is_some() {
            let reference =
                self.bond_reference(order.instrument(), now(), Some(order.prepared_at()))?;
            crate::production_bonds::verify_accrued(&reference, order, &estimate)?;
        }
        let mut budget = CashListBudget::default();
        budget.reserve_working_order(order, &estimate, true)?;
        let target = self.journal.request_for_client(order.client_order_id());

        for id in self.journal.pending() {
            if Some(id) == target {
                continue;
            }
            let peer = self.journal.order(id).context("missing working order")?;
            let quote = self
                .client
                .cash_order_estimate(peer, crate::risk::OrderFunding::OwnFunds, peer.lots())
                .await?;

            if peer.production_bond_nominal().is_some() {
                let reference = self.bond_reference(peer.instrument(), now(), None)?;
                crate::production_bonds::verify_accrued(&reference, peer, &quote)?;
            }
            budget.reserve_working_order(peer, &quote, false)?;
        }
        budget.verify(available, 0)?;
        Ok(Some(budget.purchase_budget(order)?))
    }

    async fn verify_replacement_budget(
        &self,
        target: UUID4,
        revised: &PreparedOrder,
        broker: &crate::accounts::AccountObservation,
        free: Money,
    ) -> anyhow::Result<Option<PurchaseBudget>> {
        let mut budget = CashListBudget::default();

        for id in self.journal.pending() {
            let order = if id == target {
                revised
            } else {
                self.journal
                    .order(id)
                    .context("missing working cash limit")?
            };
            let quote = self
                .client
                .cash_order_estimate(order, crate::risk::OrderFunding::OwnFunds, order.lots())
                .await?;

            if order.production_bond_nominal().is_some() {
                let reference = self.bond_reference(order.instrument(), now(), None)?;
                crate::production_bonds::verify_accrued(&reference, order, &quote)?;
            }
            budget.reserve_working_order(order, &quote, id == target)?;
        }
        budget.verify(free, 0)?;

        if let Some(risk) = &self.risk {
            let adjusted = risk
                .profile
                .performance_snapshot(broker, self.journal.confirmed_transfers())?;
            risk.profile.check_equity(&adjusted, budget.fees)?;
            if revised.side() == OrderSide::Buy {
                return Ok(Some(budget.purchase_budget(revised)?));
            }
        }
        Ok(None)
    }

    pub(crate) async fn verify_working_buy_cost(
        &self,
        order: &PreparedOrder,
        available: Money,
    ) -> anyhow::Result<Option<PurchaseBudget>> {
        if self.environment() == Environment::Sandbox {
            self.verify_cash_buy_cost(order, available).await?;
            return Ok(None);
        }
        self.verify_production_buy_cost(order, available).await
    }

    /// Durably admit a prepared, externally risk-authorized sandbox order, then
    /// make one `PostSandboxOrder` attempt. A timeout or dropped future leaves the
    /// intent present; use recover, never issue a new submission for that order.
    ///
    /// # Errors
    /// Returns an error if it encounters duplicate/stale intents and ambiguous/invalid broker
    /// responses.
    pub async fn submit(
        &mut self,
        order: PreparedOrder,
        max_age_ns: u64,
    ) -> anyhow::Result<BrokerOrderObservation> {
        self.submit_after_admission(order, max_age_ns, None, None, || Ok(()))
            .await
    }

    /// Recover one confirmed sandbox fill against the retained request and actual
    /// operation, including the independent fee debit and quoted price convention.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent journal state, incomplete executions, or
    /// disagreeing order, operation, and fee evidence.
    pub async fn reconcile_terminal_execution(
        &mut self,
        request: UUID4,
        verified: &crate::provider::VerifiedInstrument,
        terms: &DatedTerms,
        max_pages: usize,
    ) -> anyhow::Result<crate::reports::SandboxExecution> {
        let observation = self.recover(request).await?;
        let order = self
            .journal
            .order(request)
            .context("unknown sandbox request")?;
        let (operation, fee_debit) = crate::reconciliation::sandbox_operation_and_fee(
            &self.client,
            order,
            &observation,
            max_pages,
        )
        .await?;
        let account = self.account_id()?;
        crate::reports::sandbox_execution(
            account,
            order,
            &observation,
            verified,
            terms,
            operation,
            fee_debit.as_ref(),
        )
    }

    // The generic order encoder never grants margin consent. Authorize it
    // only at the scoped sandbox boundary after native admission.
    fn apply_short_consent(
        &self,
        order: &PreparedOrder,
        body: &mut serde_json::Value,
    ) -> anyhow::Result<()> {
        if order.short_strategy.is_some() {
            anyhow::ensure!(
                self.environment() == Environment::Sandbox
                    && self.class_terms.is_some()
                    && order.account() == self.journal.account()
                    && order.has_futures_tick(),
                "short futures require a scoped sandbox owner"
            );
            body["confirmMarginTrade"] = order.opens_short().into();
        }
        Ok(())
    }

    fn requires_bond_sale_quote(&self, order: &PreparedOrder) -> bool {
        self.environment() == Environment::Production
            && order.production_bond_nominal().is_some()
            && order.side() == OrderSide::Sell
    }

    pub(crate) async fn reserve_dispatch(
        &self,
        order: &PreparedOrder,
        max_age_ns: u64,
        book: Option<&TermsBook>,
        command: Option<(UnixNanos, u64)>,
    ) -> anyhow::Result<DispatchSlot> {
        use crate::production_risk::AdmissionDenied;
        let remaining = |at| {
            let wait = order
                .dispatch_time_left(at, max_age_ns, book)
                .context(AdmissionDenied::Stale)?;

            match command {
                Some((start, age)) => Ok::<_, anyhow::Error>(
                    wait.min(crate::orders::command_time_left(start, at, age)?),
                ),
                None => Ok(wait),
            }
        };
        // Quote both an initial sale and every replacement before reserving
        // the execution lane. Recheck the reference after pacing, before journaling.
        let bond_sale = if self.requires_bond_sale_quote(order) {
            anyhow::ensure!(
                self.risk.is_some() && self.journal.account() == order.account(),
                AdmissionDenied::Risk
            );
            let response =
                tokio::time::timeout(remaining(now())?, self.client.cash_price_response(order))
                    .await
                    .context(AdmissionDenied::Stale)??;
            Some(Box::new(
                BondSaleQuote::checked(order, response).context(AdmissionDenied::Risk)?,
            ))
        } else {
            None
        };
        let slot = tokio::time::timeout(remaining(now())?, self.client.reserve_order())
            .await
            .context(AdmissionDenied::Stale)?;
        // A new publication may supersede an otherwise unexpired version.
        remaining(now())?;
        Ok(DispatchSlot {
            slot,
            command,
            bond_sale,
        })
    }

    fn matches_day_group(&self) -> bool {
        self.environment() == Environment::Production
            && self.derivative_mode == crate::execution_client::DerivativeMode::Day
            && self.journal.day_group().is_some_and(|group| {
                group.max_orders == self.contract_entry_limit
                    && self.derivative_risk.as_ref() == Some(&group.risk)
                    && self.contract_reductions == group.reductions
            })
    }

    pub(crate) fn allows_day_addition(&self) -> bool {
        self.matches_day_group()
            && self.journal.purchase_count() < self.contract_entry_limit as usize
            && self
                .journal
                .verify_working_limits(&self.journal.requests())
                .is_ok()
    }

    pub(crate) fn allows_day_reduction(&self) -> bool {
        self.contract_reductions && self.matches_day_group() && self.journal.pending().is_empty()
    }

    pub(crate) fn allows_contract_reopening(&self) -> bool {
        self.contract_reductions
            && self.derivative_mode != crate::execution_client::DerivativeMode::Day
            && self.contract_entry_limit > 1
            && self.journal.purchase_count() < self.contract_entry_limit as usize
    }

    pub(crate) fn recheck_priced_contract(
        &self,
        priced: PricedContract,
        order: &PreparedOrder,
        command: Option<(UnixNanos, u64)>,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<DerivativeAdmission> {
        use crate::{
            execution_client::DerivativeMode, orders::OrderInstruction,
            production_risk::AdmissionDenied,
        };
        let group_sale = order.side() == OrderSide::Sell && self.allows_day_reduction();
        let enabled = match order.instruction() {
            OrderInstruction::LimitDay => self.derivative_mode.allows_day(),
            OrderInstruction::LimitIoc => {
                group_sale
                    || matches!(
                        self.derivative_mode,
                        DerivativeMode::Ioc | DerivativeMode::DayAndIoc
                    )
            }
            _ => false,
        };
        anyhow::ensure!(
            self.environment() == Environment::Production
                && enabled
                && (self.contract_triggers.requires(order.side()))
                    == order.release_submission().is_some()
                && (order.release_submission().is_none()
                    || order
                        .derivative_release
                        .as_ref()
                        .is_some_and(|trigger| command
                            .is_some_and(|(start, _)| start == trigger.release.ts_init)))
                && command.is_some_and(|(start, _)| start <= priced.quote_at)
                && self.require_exchange_session
                && self.class_terms.is_some()
                && self.risk.is_none()
                && (self.journal.production_instrument() == Some(order.instrument())
                    || (self.allows_day_addition() || group_sale)
                        && self
                            .journal
                            .production_scope()
                            .contains(&order.instrument()))
                && match order.side() {
                    OrderSide::Sell =>
                        self.contract_reductions
                            && order.is_derivative_ioc()
                            && order.reduction.is_some()
                            && !self.journal.requests().is_empty(),
                    OrderSide::Buy =>
                        order.reduction.is_none()
                            && if self.journal.requests().is_empty() {
                                self.contract_cancellation.is_none()
                                    && priced.admission.reopening().is_none()
                            } else if self.allows_day_addition() {
                                self.contract_cancellation.is_some()
                                    && priced.admission.reopening().is_none()
                            } else {
                                self.allows_contract_reopening()
                                    && priced.admission.reopening().is_some()
                            },
                },
            AdmissionDenied::Risk
        );
        let profile = self
            .derivative_risk
            .as_ref()
            .context(AdmissionDenied::Risk)?;
        let mut proof = priced.recheck(profile, order, at, max_age_ns)?;

        if self.contract_triggers == ContractTriggers::Both {
            anyhow::ensure!(
                self.contract_reductions
                    && self.contract_entry_limit == 1
                    && (order.side() == OrderSide::Buy && self.journal.requests().is_empty()
                        || order.side() == OrderSide::Sell && self.journal.has_protective_exit()),
                AdmissionDenied::Risk
            );
            proof.protective_exit = order.side() == OrderSide::Buy;
        }

        if self.derivative_mode == DerivativeMode::Day
            && self.contract_entry_limit > 1
            && self.journal.requests().is_empty()
        {
            proof.day_group = Some(Box::new(crate::production_risk::DayGroup {
                risk: profile.clone(),
                max_orders: self.contract_entry_limit,
                reductions: self.contract_reductions,
            }));
        }
        Ok(proof)
    }

    // The callback may dispatch a native Submitted event only after durable
    // intent admission. Failure leaves the intent unresolved and sends no RPC.
    pub(crate) async fn submit_after_admission<F>(
        &mut self,
        order: PreparedOrder,
        max_age_ns: u64,
        slot: Option<DispatchSlot>,
        admission: Option<SubmissionRisk<'_>>,
        admitted: F,
    ) -> anyhow::Result<BrokerOrderObservation>
    where
        F: FnOnce() -> anyhow::Result<()> + Send,
    {
        use crate::{production_risk::AdmissionDenied, provider::InstrumentFamily};

        let slot = match slot {
            Some(slot) => slot,
            None => {
                self.reserve_dispatch(&order, max_age_ns, self.class_terms.as_deref(), None)
                    .await?
            }
        };
        let at = now();
        let command = slot.command;
        let slot = slot.verify(self, &order, at)?;
        order
            .dispatch_time_left(at, max_age_ns, self.class_terms.as_deref())
            .context(AdmissionDenied::Stale)?;

        // Historical journals may lack trigger details. Require them for
        // every new derivative release before publishing OrderSubmitted.
        if order.release_submission().is_some()
            && matches!(
                order.family(),
                Some(InstrumentFamily::Future | InstrumentFamily::Option)
            )
        {
            order
                .derivative_release
                .as_ref()
                .context(AdmissionDenied::Risk)?;
            order.validate().context(AdmissionDenied::Risk)?;
        }

        let (cash, derivative) = match (&self.derivative_risk, admission) {
            (Some(profile), Some(SubmissionRisk::Derivative(funding)))
                if self.environment() == Environment::Sandbox =>
            {
                let proof = DerivativeAdmission::new(profile, &order, funding, at)
                    .context(AdmissionDenied::Risk)?;
                (None, Some(proof))
            }
            (Some(_), Some(SubmissionRisk::PricedContract(priced))) => {
                let proof =
                    self.recheck_priced_contract(*priced, &order, command, at, max_age_ns)?;
                (None, Some(proof))
            }
            (None, Some(SubmissionRisk::Cash(evidence))) => (Some(evidence), None),
            (None, None) => (None, None),
            _ => anyhow::bail!(AdmissionDenied::Risk),
        };

        if self.client.environment() == Environment::Production && derivative.is_none() {
            let evidence = cash.context("missing production admission snapshot")?;
            match (order.list_submission(), evidence.list) {
                (Some(_), Some(budget)) => self.check_production_list(
                    evidence.strategy,
                    &order,
                    evidence.snapshot,
                    at,
                    max_age_ns,
                    budget,
                ),
                (None, None) => self.check_production_risk(
                    evidence.strategy,
                    &order,
                    evidence.snapshot,
                    at,
                    max_age_ns,
                    evidence.purchase,
                ),
                _ => Err(anyhow::anyhow!("production list evidence mismatch")),
            }
            .context(AdmissionDenied::Risk)?;
        }
        let mut body = order.request_body()?;
        self.apply_short_consent(&order, &mut body)?;
        if let Some(proof) = derivative {
            self.journal.admit_derivative(order.clone(), proof)?;

            if self.environment() == Environment::Production
                && order.instruction() == crate::orders::OrderInstruction::LimitDay
                && self.contract_cancellation.is_none()
            {
                self.enable_contract_cancellation(
                    self.derivative_risk
                        .clone()
                        .context("missing DAY risk profile")?,
                    self.class_terms
                        .clone()
                        .context("missing DAY contract terms")?,
                    max_age_ns,
                )?;
            }
        } else if self.environment() == Environment::Production
            && self.journal.pending().iter().any(|id| {
                self.journal
                    .order(*id)
                    .is_some_and(|peer| peer.instrument() == order.instrument())
            })
        {
            self.journal.admit_production_peer(order.clone())?;
        } else {
            self.journal.admit_submit(order.clone())?;
        }
        admitted()?;
        self.check_dispatch_day(now())?;
        let raw = slot.apply(&self.client, OrderRequest::Submit, body).await;

        // IOC/FOK may already be cancelled when PostOrder returns, even
        // after an ambiguous response. Query once under the same journal
        // owner before consuming queued stream messages. Never resubmit.
        if (self.class_terms.is_none() && order.is_cash_immediate_limit())
            || (self.class_terms.is_some()
                && (order.instruction() == crate::orders::OrderInstruction::LimitFok
                    || order.is_derivative_ioc()))
        {
            return self.recover(order.request_id()).await;
        }
        let raw = raw.context("T-Bank submission outcome unknown; recover original request")?;

        if order.production_bond_nominal().is_some()
            || (self.class_terms.is_some()
                && order.instruction() == crate::orders::OrderInstruction::LimitDay)
        {
            // PostOrder uses a different bond quotation dialect. Verify a
            // resting class limit through GetOrderState before retaining it.
            return self.recover(order.request_id()).await;
        }
        // A submission acknowledgement may omit the unit price. Read the
        // retained request once without recording an unverified acceptance.
        let at = now();
        let obs = if order.is_new_cash_day_limit(&raw) && raw.get("initialSecurityPrice").is_none()
        {
            let (state, received_at) = self.read_order_state(order.request_id(), false).await?;
            BrokerOrderObservation::confirm_unpriced_acknowledgement(
                &order,
                raw,
                at,
                state,
                received_at,
            )
        } else {
            BrokerOrderObservation::decode(&order, raw, at)
        }
        .context("T-Bank submission observation unresolved; recover original request")?;
        self.journal.observe(obs.clone())?;
        Ok(obs)
    }

    fn list_reduction(
        &self,
        original: &PreparedOrder,
        revised: &PreparedOrder,
        cached: &OrderAny,
    ) -> anyhow::Result<Option<(OrderListId, UUID4)>> {
        use nautilus_model::orders::Order;

        let target = original.request_id();
        let initial = self.journal.submission_intent(target)?;
        if let Some(entry) = &initial.bracket_submission {
            initial.retained_event(cached)?;
            revised.validate_replacement_scope(initial)?;
            anyhow::ensure!(
                self.environment() == Environment::Sandbox
                    && self.class_terms.is_none()
                    && revised.lots() <= original.lots(),
                "cannot enlarge a sandbox bracket entry"
            );
            return Ok((revised.lots() < original.lots()).then_some((entry.list, cached.init_id())));
        }

        if initial.list_submission().is_none() {
            anyhow::ensure!(
                cached.order_list_id().is_none() || initial.release_submission().is_some(),
                "unexpected list identity"
            );
            return Ok(None);
        }
        anyhow::ensure!(
            crate::recovery::retained_day_limit(&self.journal, target, cached)
                && revised.terms_id() == initial.terms_id(),
            "list amendment differs from retained member"
        );

        if original.lots() == revised.lots() {
            return Ok(None);
        }
        self.verify_cash_group_scope(cached.instrument_id(), cached.strategy_id())?;
        anyhow::ensure!(
            revised.lots() < original.lots(),
            "cannot enlarge a list member"
        );
        let list = cached.order_list_id().context("missing list identity")?;
        Ok(Some((list, cached.init_id())))
    }

    fn cash_reprice_window(
        &self,
        original: &PreparedOrder,
        revised: &PreparedOrder,
        cached: &OrderAny,
        family: crate::provider::InstrumentFamily,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<u64>> {
        use nautilus_model::orders::Order;

        let reprice = self
            .max_reprice_book_age_ns
            .filter(|_| revised.moves_toward_market(original));

        if let Some(window) = reprice {
            match self.environment() {
                Environment::Sandbox => anyhow::ensure!(
                    self.require_exchange_session,
                    "missing sandbox session checks"
                ),
                Environment::Production => {
                    let risk = self
                        .risk
                        .as_ref()
                        .context("missing production cash risk profile")?;
                    crate::production_risk::ProductionAdmissionRisk::validate_repricing(
                        window,
                        max_age_ns,
                        risk.exposure,
                    )?;
                }
            }
            let target = original.request_id();
            let initial = self.journal.submission_intent(target)?;
            if initial.list_submission().is_some() {
                self.verify_cash_group_scope(cached.instrument_id(), cached.strategy_id())?;
            }
            let eligible = if let Some(submitted) = initial.release_submission() {
                crate::recovery::verify_retained_release(initial, cached, submitted)?;
                self.class_terms.is_none()
                    && self.journal.pending() == [target]
                    && crate::recovery::standalone_day_limit(cached)
                    && cached.init_event().order_list_id.is_none()
                    && cached.exec_algorithm_id().is_none()
                    && cached.filled_qty().is_zero()
                    && cached.account_id() == Some(self.account_id()?)
            } else if initial.bracket_submission.is_some() {
                self.environment() == Environment::Sandbox
                    && self.class_terms.is_none()
                    && self.journal.pending() == [target]
                    && cached.is_buy()
                    && cached.filled_qty().is_zero()
            } else {
                (initial.direct_submission().is_some() || initial.list_submission().is_some())
                    && crate::recovery::retained_day_limit(&self.journal, target, cached)
            };
            anyhow::ensure!(
                eligible
                    && matches!(
                        family,
                        crate::provider::InstrumentFamily::Share
                            | crate::provider::InstrumentFamily::Fund
                    )
                    && (initial.release_submission().is_some()
                        || initial.retained_event(cached)?.is_some())
                    && initial.terms_id() == revised.terms_id()
                    && !cached.is_reduce_only()
                    && revised.valid_passive_size(original),
                "passive repricing requires an eligible cash limit without a size increase"
            );
        } else {
            revised.validate_replacement(original)?;
        }
        Ok(reprice)
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) async fn replace<F>(
        &mut self,
        target: UUID4,
        command: &ModifyOrder,
        cached: &OrderAny,
        reference: &crate::provider::VerifiedInstrument,
        book: &TermsBook,
        max_age_ns: u64,
        broker: &crate::accounts::AccountObservation,
        working: Option<(HashSet<String>, AccountBalance)>,
        queued: Option<&[(&ModifyOrder, &OrderAny)]>,
        admit: F,
    ) -> anyhow::Result<UUID4>
    where
        F: FnOnce() -> anyhow::Result<()> + Send,
    {
        use nautilus_model::{
            enums::ContingencyType, events::OrderEventAny, financial::QuoteConvention,
            orders::Order,
        };

        let manifest = &reference.manifest;
        let original = self
            .journal
            .order(target)
            .context("unknown replacement target")?
            .clone();
        anyhow::ensure!(
            original.matches_listing(reference),
            "replacement instrument mismatch"
        );
        let verified = reference.refreshed(&self.client, book).await?;
        let at = now();
        let terms = book.resolve(original.instrument(), at, at)?;
        anyhow::ensure!(
            terms.money.currency == Currency::RUB()
                && (original.production_bond_nominal().is_some()
                    || matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit)),
            "only RUB cash replacement supported"
        );

        if original.production_bond_nominal().is_some() {
            self.verify_bond_reference(&verified, at, command.ts_init)?;
        }
        let mut revised =
            original.replacement_candidate(command, cached, &verified, terms, at, max_age_ns)?;
        let reprice =
            self.cash_reprice_window(&original, &revised, cached, manifest.family, max_age_ns)?;
        anyhow::ensure!(
            working.is_some() || self.journal.pending() == [target],
            "missing working inventory for replacement"
        );
        let reduction = self.list_reduction(&original, &revised, cached)?;

        if queued.is_some() {
            self.verify_cash_group_scope(command.instrument_id, command.strategy_id)?;
            anyhow::ensure!(
                working.is_some() && revised.lots() <= original.lots(),
                "cash batch requires working limits without quantity increases"
            );
        }

        let mut queued_reprices = Vec::new();

        for &(change, peer) in queued.unwrap_or_default() {
            let id = self.retained_request(Some(change.client_order_id), change.venue_order_id)?;
            let retained = self
                .journal
                .order(id)
                .context("missing queued replacement")?;
            self.journal.verify_cash_peer(&original, retained)?;
            let next =
                retained.replacement_candidate(change, peer, &verified, terms, at, max_age_ns)?;
            self.list_reduction(retained, &next, peer)?;
            anyhow::ensure!(
                next.lots() <= retained.lots(),
                "cash batch cannot enlarge a queued limit"
            );

            if let Some(window) =
                self.cash_reprice_window(retained, &next, peer, manifest.family, max_age_ns)?
            {
                queued_reprices.push((id, next, window));
            }
        }
        let initial = self.journal.submission_intent(target)?;
        let bracket = initial.bracket_submission.is_some();
        anyhow::ensure!(
            bracket == (cached.contingency_type() == Some(ContingencyType::Oto)),
            "replacement bracket ownership mismatch"
        );

        if reprice.is_some() || revised.lots() > original.lots() {
            // Require capacity for the entire replacement without assuming
            // that a broker will immediately release the prior reservation.
            crate::risk::check_own_lots(&self.client, &revised, terms.money.currency).await?;
        }

        let mut estimate = None;

        if let Some((_, native)) = &working {
            if queued.is_some() || reprice.is_some() {
                verify_wallet_balance(&revised, broker, *native)?;
                estimate = self
                    .verify_replacement_budget(target, &revised, broker, native.free)
                    .await?;
            } else if revised.side() == OrderSide::Sell && revised.lots() <= original.lots() {
                // Only a sale that grows needs new title. A smaller sale is
                // covered by the exact block already verified on this instrument.
                verify_wallet_balance(&revised, broker, *native)?;
            } else {
                verify_working_wallet(&revised, broker, *native)?;
                estimate = self.verify_working_buy_cost(&revised, native.free).await?;
            }
        } else if reprice.is_some() {
            let (available, _) = broker.recovery_cash_components()?;
            let free = Money::from_decimal_exact(
                rust_decimal::Decimal::try_from_i128_with_scale(available.amount_nanos, 9)?,
                available.currency,
            )?;
            estimate = self
                .verify_replacement_budget(target, &revised, broker, free)
                .await?;
        } else if self.client.environment() == Environment::Production {
            use nautilus_model::{
                enums::OrderSide,
                types::{Currency, Money},
            };
            use rust_decimal::Decimal;

            // A replacement may reuse the reservation of the only retained order.
            if revised.side() == OrderSide::Buy {
                let total_nanos = broker.money.iter().chain(&broker.blocked_money).try_fold(
                    0_i128,
                    |sum, money| {
                        anyhow::ensure!(
                            money.currency == Currency::RUB(),
                            "non-RUB replacement wallet"
                        );
                        sum.checked_add(money.amount_nanos)
                            .context("replacement wallet overflow")
                    },
                )?;
                let total = Money::from_decimal_exact(
                    Decimal::try_from_i128_with_scale(total_nanos, 9)?,
                    Currency::RUB(),
                )?;
                estimate = self.verify_production_buy_cost(&revised, total).await?;
            }
        }
        self.verify_cash_session(
            &manifest.mapping,
            &revised,
            queued.is_some()
                || bracket
                || cached
                    .events_ref()
                    .iter()
                    .any(|event| matches!(event, OrderEventAny::Released(_))),
        )
        .await?;
        let grouped = working.is_some();
        let expected = if let Some((expected, _)) = working {
            for id in self.journal.pending() {
                if id != target {
                    self.recover(id).await?;
                }
            }
            expected
        } else {
            HashSet::from([target.to_string()])
        };
        let observed = self.recover(target).await?;
        anyhow::ensure!(
            self.active_requests().await? == expected
                && self
                    .journal
                    .pending()
                    .iter()
                    .map(ToString::to_string)
                    .collect::<HashSet<_>>()
                    == expected,
            "broker inventory changed before replacement"
        );

        if grouped {
            self.journal
                .verify_working_limits(&self.journal.pending())?;
        }

        // A queued limit must already be passive before we change the first
        // order. Each later dispatch repeats this check with a fresh book.
        if reprice.is_some() || !queued_reprices.is_empty() {
            let quote = self
                .client
                .order_book(&manifest.mapping, 1)
                .await?
                .quote
                .context("passive repricing requires a two-sided book")?;
            let account = self.account_id()?;
            let pending = self.journal.pending();
            let sampled_at = now();

            for (id, mut next, window) in queued_reprices {
                let prior = self
                    .journal
                    .order(id)
                    .context("missing queued replacement")?;
                next.retain_reprice_book(id, &pending, account, quote, sampled_at, window);
                next.validate_replacement(prior)?;
            }

            if let Some(window) = reprice {
                revised.retain_reprice_book(target, &pending, account, quote, sampled_at, window);
                if let Some(event) = self.journal.submission_intent(target)?.release_submission() {
                    revised
                        .bind_reprice_release(event.causation_id.context("missing release ID")?)?;
                }
            }
        }
        let slot = self
            .reserve_dispatch(
                &revised,
                max_age_ns,
                Some(book),
                Some((command.ts_init, max_age_ns)),
            )
            .await?;
        let checked_at = now();
        anyhow::ensure!(
            checked_at >= at && checked_at.as_u64() - at.as_u64() <= max_age_ns,
            "stale replacement preparation"
        );
        broker
            .positions_window
            .validate(checked_at, max_age_ns, max_age_ns)?;
        broker
            .portfolio_window
            .validate(checked_at, max_age_ns, max_age_ns)?;
        let account = cached.account_id().context("missing replacement account")?;
        let report = crate::reports::order_report(account, &original, &observed)?;
        crate::recovery::verify_order_report_identity(cached, command.trader_id, &report)?;
        let body = revised.replace_body(&original, &observed.venue_order_id)?;
        self.check_production_risk(
            command.strategy_id,
            &revised,
            broker,
            checked_at,
            max_age_ns,
            estimate.as_ref(),
        )?;

        if let Some(window) = reprice {
            revised.verify_reprice_age(now(), window)?;
        }
        admit()?;
        self.dispatch_replacement(target, revised, body, reduction, slot, None)
            .await
    }

    pub(crate) async fn replace_class_limit(
        &mut self,
        target: UUID4,
        revised: PreparedOrder,
        cached: &OrderAny,
        slot: DispatchSlot,
        funding: Option<DerivativeFunding>,
    ) -> anyhow::Result<UUID4> {
        anyhow::ensure!(
            self.environment() == Environment::Sandbox
                && self.class_terms.is_some()
                && revised.production_bond_nominal().is_none(),
            "replacement requires a scoped sandbox owner"
        );

        let original = self
            .journal
            .order(target)
            .context("missing original class order")?;
        let observed = self
            .journal
            .latest(target)
            .context("missing original observation")?;
        let body = revised.replace_body(original, &observed.venue_order_id)?;
        let reduction = self.list_reduction(original, &revised, cached)?;
        self.dispatch_replacement(target, revised, body, reduction, slot, funding)
            .await
    }

    fn admit_replacement(
        &mut self,
        target: UUID4,
        revised: PreparedOrder,
        reduction: Option<(OrderListId, UUID4)>,
        funding: Option<DerivativeFunding>,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        if let Some(profile) = &self.derivative_risk {
            let admission = DerivativeAdmission::for_replacement(
                profile,
                &revised,
                funding.context("missing derivative replacement funding")?,
                at,
                target,
                self.journal.submission_intent(target)?,
            )?;
            self.journal
                .admit_derivative_replace(target, revised, reduction, admission)?;
        } else if funding.is_some() || self.journal.has_profiled_working_orders() {
            anyhow::bail!("missing matching derivative replacement profile");
        } else if let Some((list, init)) = reduction {
            if self
                .journal
                .submission_intent(target)?
                .bracket_submission
                .is_some()
            {
                self.journal
                    .admit_bracket_reduction(target, revised, list, init)?;
            } else if self.class_terms.is_some() {
                self.journal
                    .admit_class_list_reduction(target, revised, list, init)?;
            } else {
                self.journal
                    .admit_cash_list_reduction(target, revised, list, init)?;
            }
        } else if self.class_terms.is_some() {
            self.journal.admit_class_replace(target, revised)?;
        } else {
            self.journal.admit_replace(target, revised)?;
        }
        Ok(())
    }

    async fn dispatch_replacement(
        &mut self,
        target: UUID4,
        revised: PreparedOrder,
        mut body: serde_json::Value,
        reduction: Option<(OrderListId, UUID4)>,
        slot: DispatchSlot,
        funding: Option<DerivativeFunding>,
    ) -> anyhow::Result<UUID4> {
        self.apply_short_consent(&revised, &mut body)?;
        let at = now();
        let slot = slot.verify(self, &revised, at)?;
        self.admit_replacement(target, revised, reduction, funding, at)?;
        // The reply can be lost after the mutation. Recovery reads both retained
        // identities and never repeats this RPC.
        self.check_dispatch_day(now())?;
        let reply = slot.apply(&self.client, OrderRequest::Replace, body).await;

        match self.reconcile_replacement().await {
            Ok(Some(confirmed)) => Ok(confirmed),
            Ok(None) => anyhow::bail!("durable replacement missing after submission"),
            Err(proof) => match reply {
                Ok(_) => Err(proof).context("replacement awaiting confirmation"),
                Err(rpc) => Err(proof).context(format!("replacement outcome unknown ({rpc:#})")),
            },
        }
    }

    pub(crate) async fn reconcile_replacement(&mut self) -> anyhow::Result<Option<UUID4>> {
        use crate::orders::BrokerOrderStatus;

        let Some(request) = self.journal.unconfirmed_replacement() else {
            return Ok(None);
        };
        let target = self
            .journal
            .replacement_target(request)
            .context("replacement target missing")?;
        let before = self.active_requests().await?;
        let production = self.client.environment() == Environment::Production;
        // A peer may have closed while the replacement reply was lost.
        // Refresh each identity instead of trusting a pre-restart active set.
        let mut peers = HashSet::new();

        for id in self.journal.pending() {
            if id != target && id != request && !self.recover(id).await?.status.is_terminal() {
                peers.insert(id.to_string());
            }
        }
        let old = self.recover_order(target, production).await?;
        let new = match self.recover(request).await {
            Ok(observation) => observation,
            Err(e)
                if !production
                    && sandbox_order_missing(&e)
                    && old.status == BrokerOrderStatus::Cancelled
                    && old.lots_executed == 0
                    && before == peers =>
            {
                let repeated = self.recover(request).await;
                anyhow::ensure!(
                    repeated.as_ref().is_err_and(sandbox_order_missing),
                    "replacement absence changed between broker reads"
                );
                verify_replacement_inventory(&before, &self.active_requests().await?, peers, None)?;
                self.journal.abandon_replace(request)?;
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let after = self.active_requests().await?;
        anyhow::ensure!(
            old.status == BrokerOrderStatus::Cancelled && old.lots_executed == 0,
            "original order not cancelled without fills"
        );
        verify_replacement_inventory(&before, &after, peers, Some(&new))?;
        self.journal.confirm_replace(request)?;
        Ok(Some(request))
    }

    /// Read broker state by the retained idempotency UUID. Does not submit or replace.
    ///
    /// # Errors
    /// Returns an error if the response is absent or inconsistent. The original intent remains
    /// unresolved.
    pub async fn recover(&mut self, request_id: UUID4) -> anyhow::Result<BrokerOrderObservation> {
        self.recover_order(request_id, false).await
    }

    async fn recover_order(
        &mut self,
        request_id: UUID4,
        by_exchange: bool,
    ) -> anyhow::Result<BrokerOrderObservation> {
        let (raw, received_at) = self.read_order_state(request_id, by_exchange).await?;
        self.record_order_state(request_id, raw, received_at)
    }

    pub(crate) async fn read_contract_state(
        &self,
        id: UUID4,
    ) -> anyhow::Result<(serde_json::Value, UnixNanos)> {
        anyhow::ensure!(
            self.journal.is_production_contract(id),
            "unknown production contract"
        );
        self.read_order_state(id, false).await
    }

    async fn read_order_state(
        &self,
        request_id: UUID4,
        by_exchange: bool,
    ) -> anyhow::Result<(serde_json::Value, UnixNanos)> {
        let order = self
            .journal
            .order(request_id)
            .context("unknown original request")?;
        let mut query = order.query_body();
        let previous = self.journal.latest(request_id);

        if by_exchange {
            // ReplaceOrder can retire the original request key. Keep the known
            // exchange identity and exact order date for the superseded order.
            let retained = previous.context("missing original broker identity for replacement")?;
            anyhow::ensure!(
                retained.order_date.is_some(),
                "missing original broker date for replacement"
            );
            query["orderId"] = serde_json::json!(retained.venue_order_id);
            query["orderIdType"] = serde_json::json!("ORDER_ID_TYPE_EXCHANGE");
        }

        if self.client.environment() == Environment::Production
            && let Some(at) = production_order_query_date(
                previous.and_then(|observation| observation.order_date),
                order.prepared_at(),
                now(),
            )
        {
            query["orderDate"] = serde_json::json!(at.to_datetime_utc().to_string());
        }
        let raw = self.client.order_state(query).await?;

        Ok((raw, now()))
    }

    // Keep the entire inventory between the two account observations. Only
    // reads overlap. The journal still advances in deterministic request order
    // and each response keeps its own receipt time.
    pub(crate) async fn recover_sandbox_orders(
        &mut self,
        requests: &[UUID4],
    ) -> anyhow::Result<Vec<BrokerOrderObservation>> {
        anyhow::ensure!(
            self.client.environment() == Environment::Sandbox,
            "paired order recovery requires sandbox"
        );
        let mut observations = Vec::with_capacity(requests.len());
        let mut cancellations = None;
        let (pairs, remainder) = requests.as_chunks::<2>();
        for &[first, second] in pairs {
            let (left, right) = tokio::try_join!(
                self.read_order_state(first, false),
                self.read_order_state(second, false),
            )?;

            for (id, (raw, at)) in [(first, left), (second, right)] {
                observations.push(
                    self.record_sandbox_recovery(id, raw, at, &mut cancellations)
                        .await?,
                );
            }
        }

        if let [last] = remainder {
            let (raw, at) = self.read_order_state(*last, false).await?;
            observations.push(
                self.record_sandbox_recovery(*last, raw, at, &mut cancellations)
                    .await?,
            );
        }
        Ok(observations)
    }

    async fn record_sandbox_recovery(
        &mut self,
        id: UUID4,
        raw: serde_json::Value,
        at: UnixNanos,
        cancellations: &mut Option<Vec<serde_json::Value>>,
    ) -> anyhow::Result<BrokerOrderObservation> {
        use nautilus_model::financial::QuoteConvention;

        use crate::orders::BrokerOrderStatus;

        let Some(prior) = self.journal.latest(id).filter(|obs| {
            obs.status == BrokerOrderStatus::Cancelled
                && obs.lots_executed == 0
                && obs.order_date.is_some()
                && self.journal.has_cancel_intent(id)
        }) else {
            return self.record_order_state(id, raw, at);
        };
        let Some(book) = &self.class_terms else {
            return self.record_order_state(id, raw, at);
        };
        let order = self.journal.order(id).context("missing cancelled order")?;
        if order.price_unit() != crate::orders::PriceUnit::Points || order.has_futures_tick() {
            return self.record_order_state(id, raw, at);
        }
        let (current, _) = self.decode_order_state(id, raw.clone(), at)?;
        // Preserve the normal durable quarantine for contradictory executions.
        if current.status != BrokerOrderStatus::Cancelled
            || current.lots_executed != 0
            || (self.journal.cancellation_date(id).is_none()
                && (current.order_date.is_none() || current.order_date == prior.order_date))
        {
            return self.record_order_state(id, raw, at);
        }
        let prepared = order.prepared_at();
        let terms = book.resolve(order.instrument(), prepared, prepared)?;
        anyhow::ensure!(
            matches!(terms.money.quotation, QuoteConvention::CleanPercent { .. }),
            ClientConnectionIssue::BrokerOrderDateChanged
        );
        // Re-read by exchange identity. No date from a single status response
        // can establish that the broker now reports a cancellation posting.
        let (exchange, received) = self.read_order_state(id, true).await?;
        let (confirmed, _) = self.decode_order_state(id, exchange.clone(), received)?;
        if confirmed.status != BrokerOrderStatus::Cancelled || confirmed.lots_executed != 0 {
            return self.record_order_state(id, exchange, received);
        }
        let mut expected = current;
        expected.observed_at = received;
        anyhow::ensure!(
            received >= at && expected == confirmed,
            "unstable sandbox cancellation state"
        );

        if cancellations.is_none() {
            let from = self
                .journal
                .requests()
                .into_iter()
                .filter_map(|request| self.journal.cancel_intent_at(request))
                .min()
                .context("missing cancellation intent")?;
            *cancellations = Some(
                crate::reconciliation::sandbox_cancellations(
                    &self.client,
                    self.journal.account(),
                    from,
                    now(),
                )
                .await?,
            );
        }
        let mut rows = cancellations
            .iter()
            .flatten()
            .filter(|row| row["id"] == confirmed.venue_order_id);
        let operation = rows
            .next()
            .context("missing sandbox cancellation operation")?;
        anyhow::ensure!(
            rows.next().is_none(),
            "duplicate sandbox cancellation operation"
        );
        self.journal
            .retain_bond_cancellation(confirmed, operation.clone())
    }

    pub(crate) fn enable_day_group(
        &mut self,
        risk: crate::production_risk::ProductionDerivativeRisk,
        trader: TraderId,
        scope: &crate::class_recovery::ClassScope,
        max_orders: u32,
        reductions: bool,
    ) -> anyhow::Result<()> {
        crate::production_risk::DayGroup::check_limit(max_orders)?;
        let book = Arc::clone(&scope.book);
        if self.journal.requests().is_empty() {
            self.enable_contract_purchase(risk, book)?;
        } else {
            self.journal
                .verify_day_group(trader, &risk, max_orders, reductions)?;
            self.enable_contract_cancellation(risk.clone(), Arc::clone(&book), scope.max_age_ns)?;
            self.derivative_risk = Some(risk);
            self.require_exchange_session = true;
            self.class_terms = Some(book);
        }
        self.derivative_mode = crate::execution_client::DerivativeMode::Day;
        self.contract_entry_limit = max_orders;
        self.contract_reductions = reductions;
        Ok(())
    }

    pub(crate) fn enable_contract_long_only(
        &mut self,
        risk: crate::production_risk::ProductionDerivativeRisk,
        trader: TraderId,
        scope: &crate::class_recovery::ClassScope,
    ) -> anyhow::Result<()> {
        self.enable_contract_cycles(risk, trader, scope, 1)
    }

    pub(crate) fn enable_contract_cycles(
        &mut self,
        risk: crate::production_risk::ProductionDerivativeRisk,
        trader: TraderId,
        scope: &crate::class_recovery::ClassScope,
        max_entries: u32,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(max_entries > 0, "missing contract entry limit");
        let book = Arc::clone(&scope.book);
        if self.journal.requests().is_empty() {
            self.enable_contract_purchase(risk, book)?;
        } else {
            anyhow::ensure!(
                self.environment() == Environment::Production
                    && self.risk.is_none()
                    && self.contract_cancellation.is_none()
                    && self.derivative_risk.is_none(),
                "invalid production contract policy"
            );
            let day = if self.contract_triggers == ContractTriggers::Both {
                anyhow::ensure!(max_entries == 1, "conditional entry cannot be repeated");
                self.journal
                    .verify_trigger_history(&risk, trader, &scope.verified)?
            } else if max_entries == 1 {
                self.journal
                    .verify_long_only_history(&risk, trader, &scope.verified)?
            } else {
                self.journal
                    .verify_cycle_history(&risk, trader, &scope.verified, max_entries)?
            };

            if day {
                self.enable_contract_cancellation(
                    risk.clone(),
                    Arc::clone(&book),
                    scope.max_age_ns,
                )?;
            }
            self.derivative_mode = crate::execution_client::DerivativeMode::DayAndIoc;
            self.derivative_risk = Some(risk);
            self.require_exchange_session = true;
            self.class_terms = Some(book);
        }
        self.contract_entry_limit = max_entries;
        self.contract_reductions = true;
        Ok(())
    }

    pub(crate) fn enable_contract_purchase(
        &mut self,
        risk: crate::production_risk::ProductionDerivativeRisk,
        book: Arc<TermsBook>,
    ) -> anyhow::Result<()> {
        let opening = self
            .journal
            .rest_spot_baseline()
            .context("reconcile contract opening before trading")?;
        anyhow::ensure!(
            self.environment() == Environment::Production
                && self.risk.is_none()
                && self.contract_cancellation.is_none()
                && self.derivative_risk.is_none()
                && self.journal.requests().is_empty()
                && opening.positions.is_empty()
                && opening.contract_postings.is_some()
                && opening.transfers.is_some()
                && self
                    .journal
                    .production_instrument()
                    .is_some_and(|id| risk.profile.limits.contains_key(&id))
                && risk.profile.valid_scope(&opening.account),
            "expected a flat reconciled contract account and explicit limits"
        );
        self.derivative_mode = crate::execution_client::DerivativeMode::DayAndIoc;
        self.derivative_risk = Some(risk);
        self.require_exchange_session = true;
        self.class_terms = Some(book);
        Ok(())
    }

    pub(crate) fn deny_contract_purchase(&mut self, cmd: &SubmitOrder) -> anyhow::Result<()> {
        self.journal.deny_contract_purchase(cmd)
    }

    pub(crate) fn enable_contract_cancellation(
        &mut self,
        risk: crate::production_risk::ProductionDerivativeRisk,
        terms: Arc<TermsBook>,
        max_age_ns: u64,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.environment() == Environment::Production
                && self.contract_cancellation.is_none()
                && self.risk.is_none()
                && max_age_ns > 0,
            "invalid production cancellation policy"
        );
        let mut matched = false;

        for id in self.journal.production_contract_requests()? {
            let order = self.journal.order(id).context("missing local contract")?;
            if order.instruction() == crate::orders::OrderInstruction::LimitDay
                && risk.profile.limits.contains_key(&order.instrument())
            {
                self.journal
                    .verify_contract_cancellation(id, &risk, order.prepared_at())?;
                matched = true;
            }
        }
        anyhow::ensure!(matched, "expected local production DAY contracts");
        self.contract_cancellation = Some(ContractCancellation {
            risk,
            terms,
            max_age_ns,
        });
        Ok(())
    }

    pub(crate) fn verify_cancel_authority(
        &self,
        target: UUID4,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        let policy = self
            .contract_cancellation
            .as_ref()
            .context("production contract cancellation disabled")?;
        self.journal
            .verify_contract_cancellation(target, &policy.risk, at)
    }

    // Preserve trades that arrived between the last account cut and dispatch.
    // Only full reconciliation can publish them or settle the remaining lots.
    fn verify_contract_cancel_state(
        &self,
        target: UUID4,
        raw: serde_json::Value,
        received: UnixNanos,
        access: &crate::accounts::AccountAccess,
        at: UnixNanos,
    ) -> anyhow::Result<Option<Box<BrokerOrderObservation>>> {
        self.verify_cancel_authority(target, at)?;
        let policy = self
            .contract_cancellation
            .as_ref()
            .context("missing cancellation policy")?;
        let order = self
            .journal
            .order(target)
            .context("missing contract order")?;
        let prior = self
            .journal
            .latest(target)
            .context("missing working contract")?;
        access
            .window
            .validate(at, policy.max_age_ns, policy.max_age_ns)?;
        anyhow::ensure!(
            access.full_access
                && access.account == order.account()
                && access.opened_at
                    == Some(
                        self.journal
                            .rest_spot_baseline()
                            .context("missing contract opening")?
                            .opened_at
                    )
                && access.window.received_at <= received
                && received <= at
                && raw.get("accountId").is_none_or(|id| id == order.account())
                && raw
                    .get("priceType")
                    .is_none_or(|kind| kind == order.price_unit().wire()),
            "contract cancellation access, account or price unit changed"
        );
        let prepared = order.prepared_at();
        let terms = policy
            .terms
            .resolve(order.instrument(), prepared, prepared)?;
        let mut current =
            BrokerOrderObservation::decode_listed_derivative(order, raw, terms, received)?;

        if current.lots_executed > prior.lots_executed {
            // The journal validates the complete prefix before appending
            // the intent and on every replay of that same record.
            anyhow::ensure!(
                current.status == crate::orders::BrokerOrderStatus::Partial,
                "contract no longer has a working remainder"
            );
            return Ok(Some(Box::new(current)));
        }

        crate::order_journal::align_cancel_probe(&mut current, prior);
        if current.actual_commission.is_none()
            && current.status == crate::orders::BrokerOrderStatus::Partial
        {
            current.actual_commission = prior.actual_commission;
        }
        self.journal.validate_cancel_observation(&current)?;
        current.observed_at = prior.observed_at;
        anyhow::ensure!(
            &current == prior && current.order_date.is_some(),
            "working contract changed before cancellation"
        );
        Ok(None)
    }

    pub(crate) async fn active_for_cancel(&mut self, request_id: UUID4) -> anyhow::Result<bool> {
        if self.journal.is_production_contract(request_id) {
            self.verify_cancel_authority(request_id, now())?;
            return Ok(!self
                .journal
                .latest(request_id)
                .context("missing contract observation")?
                .status
                .is_terminal());
        }
        let (raw, at) = self.read_order_state(request_id, false).await?;
        self.check_cancel_state(request_id, raw, at)
    }

    fn check_cancel_state(
        &mut self,
        request_id: UUID4,
        raw: serde_json::Value,
        at: UnixNanos,
    ) -> anyhow::Result<bool> {
        let observation = if self.journal.execution_conflict().is_some() {
            // Do not publish fills or resolve a conflict from a cancellation
            // probe. The cancel intent itself is still journaled before I/O.
            let (obs, _) = self.decode_order_state(request_id, raw, at)?;
            self.journal.validate_cancel_observation(&obs)?;
            obs
        } else {
            // A cancellation probe checks only whether the order is still
            // active. A lagging fill count must not suppress cancellation.
            self.retain_order_state(request_id, raw, at)?
        };
        Ok(!observation.status.is_terminal())
    }

    pub(crate) fn record_order_state(
        &mut self,
        request_id: UUID4,
        raw: serde_json::Value,
        at: UnixNanos,
    ) -> anyhow::Result<BrokerOrderObservation> {
        let obs = self.retain_order_state(request_id, raw, at)?;
        let order = self
            .journal
            .order(request_id)
            .context("unknown original request")?;
        self.journal.verify_private_progress(order, &obs)?;
        Ok(obs)
    }

    fn retain_order_state(
        &mut self,
        request_id: UUID4,
        raw: serde_json::Value,
        at: UnixNanos,
    ) -> anyhow::Result<BrokerOrderObservation> {
        if self.journal.is_production_contract(request_id) {
            self.journal
                .observe_unfilled_contract(request_id, raw, at)?;
        } else {
            let (obs, total) = self.decode_order_state(request_id, raw, at)?;
            self.journal.observe_with_ioc_total(obs, total)?;
        }
        self.journal
            .latest(request_id)
            .cloned()
            .context("missing recorded broker observation")
    }

    fn decode_order_state(
        &self,
        request_id: UUID4,
        raw: serde_json::Value,
        at: UnixNanos,
    ) -> anyhow::Result<(BrokerOrderObservation, Option<i128>)> {
        use nautilus_model::financial::QuoteConvention;

        use crate::{
            orders::{BrokerOrderStatus, OrderInstruction},
            provider::InstrumentFamily,
        };

        let order = self
            .journal
            .order(request_id)
            .context("unknown original request")?;

        if self.journal.is_production_contract(request_id) {
            return Ok((
                BrokerOrderObservation::decode_unfilled_contract(order, &raw, at)?,
                None,
            ));
        }
        let mut total = None;
        let replacement = self.journal.replacement_target(request_id).is_some();

        // Apply the same price proof to startup, periodic checks and explicit
        // queries before any of them can advance the durable observation.
        if let Some(book) = &self.class_terms {
            let status: BrokerOrderStatus =
                serde_json::from_value(raw["executionReportStatus"].clone())?;

            if order.instruction() == OrderInstruction::LimitIoc {
                let prepared = order.prepared_at();
                let terms = book.resolve(order.instrument(), prepared, prepared)?;
                // Legacy class journals identify options by their quotation
                // within the isolated derivatives, delivery and bond scope.
                if order.has_futures_tick()
                    || order.family() == Some(crate::provider::InstrumentFamily::Option)
                    || order.family().is_none()
                        && matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit)
                {
                    total = order.sandbox_derivative_ioc_total(&raw, terms, status)?;
                }
            } else if order.instruction() == OrderInstruction::LimitDay
                && status == BrokerOrderStatus::Cancelled
                && matches!(
                    order.family(),
                    Some(InstrumentFamily::Future | InstrumentFamily::Option)
                )
                && crate::tbank::integer(&raw["lotsExecuted"])? == 0
            {
                crate::orders::verify_empty_derivative_cancellation(&raw)?;
                let prepared = order.prepared_at();
                let terms = book.resolve(order.instrument(), prepared, prepared)?;
                order.verify_class_limit(&raw, terms)?;
            } else if replacement
                || order.instruction() == OrderInstruction::LimitFok
                || (!status.is_terminal() && order.instruction() == OrderInstruction::LimitDay)
            {
                let prepared = order.prepared_at();
                let terms = book.resolve(order.instrument(), prepared, prepared)?;
                order.verify_class_limit(&raw, terms)?;
            }
        } else if order.is_cash_immediate_limit() {
            order.verify_immediate_limit(&raw, self.client.environment())?;
        } else if replacement && !order.is_new_cash_day_limit(&raw) {
            order.verify_cash_limit_price(&raw)?;
        }
        Ok((BrokerOrderObservation::decode(order, raw, at)?, total))
    }

    pub(crate) fn retained_request(
        &self,
        client: Option<ClientOrderId>,
        venue: Option<VenueOrderId>,
    ) -> anyhow::Result<UUID4> {
        anyhow::ensure!(
            client.is_some() || venue.is_some(),
            "explicit order identity required"
        );
        let j = self.journal();
        let c = client
            .map(|id| {
                j.request_for_client(id)
                    .context("client request not retained")
            })
            .transpose()?;
        let v = venue
            .map(|id| {
                j.request_for_venue(id.as_str())
                    .context("venue alias not retained")
            })
            .transpose()?;
        anyhow::ensure!(
            c.is_none() || v.is_none() || c == v,
            "client and venue identity conflict"
        );
        c.or(v).context("unknown original request")
    }

    pub(crate) async fn query_order_status_reports(
        &mut self,
        account: AccountId,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        crate::reports::validate_order_query(cmd)?;
        // Refresh all working orders, including any that just became terminal.
        // A terminal submission acknowledgement may lack its broker order date.
        // Complete that evidence once rather than polling every closed order.
        if !cmd.open_only {
            for id in self.journal.requests() {
                if self
                    .journal
                    .latest(id)
                    .is_some_and(|obs| obs.status.is_terminal() && obs.order_date.is_none())
                {
                    self.recover_report(account, id).await?;
                }
            }
        }
        let mut active = self.collect_orders(account, true).await?;

        if cmd.open_only {
            active.retain(|report| {
                cmd.instrument_id
                    .is_none_or(|id| id == report.instrument_id)
            });
            return Ok(active);
        }
        let reports = self.journal.retained_order_status_reports(cmd)?;
        log::debug!(
            "Collected {} T-Bank order status reports including {} working orders",
            reports.len(),
            reports
                .iter()
                .filter(|row| row.order_status.is_open())
                .count(),
        );
        Ok(reports)
    }

    // GetOrders covers active orders only. Query it both before and after
    // recovering retained orders; unknown or changing inventory is an error.
    pub(crate) async fn collect_orders(
        &mut self,
        account: AccountId,
        open_only: bool,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.reconcile_replacement().await?;
        let before = self.active_requests().await?;
        let mut active = HashSet::new();
        let mut reports = Vec::new();

        // Periodic checks should not re-query the entire terminal history.
        // Startup still verifies every retained request.
        let requests = if open_only {
            self.journal().pending()
        } else {
            self.journal().requests()
        };

        for id in requests {
            let report = self.recover_report(account, id).await?;
            if report.order_status.is_open() {
                active.insert(id.to_string());
            } else if open_only {
                continue;
            }
            reports.push(report);
        }
        let after = self.active_requests().await?;
        anyhow::ensure!(
            before == after && after == active,
            "active broker inventory incomplete or changed"
        );
        // A missing acknowledgement can acquire its venue ID during the
        // reads above. Only now can we rule out unbound private events.
        self.journal.verify_private_ownership()?;
        Ok(reports)
    }

    /// Recover the original order and construct a native status report.
    /// Its last clock is receipt time, not an invented execution timestamp.
    pub async fn recover_report(
        &mut self,
        account: AccountId,
        request_id: UUID4,
    ) -> anyhow::Result<OrderStatusReport> {
        let obs = self.recover(request_id).await?;
        let order = self
            .journal
            .order(request_id)
            .context("unknown original request")?;
        crate::reports::order_report(account, order, &obs)
    }

    /// Refresh the original broker order and return its verified execution prefix,
    /// including partial trades with unknown fees. This is order-scoped evidence,
    /// not proof of complete account history. Sparse spot orders
    /// use at most ten pages of operations for this standalone request.
    ///
    /// # Errors
    /// Returns an error if it encounters failed broker refreshes, incomplete prefixes and
    /// conflicting private trade evidence.
    pub async fn recover_execution_facts(
        &mut self,
        request_id: UUID4,
        verified: &crate::provider::VerifiedInstrument,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        self.recover(request_id).await?;
        self.active_spot_facts(request_id, verified, 10).await
    }

    fn uses_private_terminal_recovery(&self, id: UUID4) -> anyhow::Result<bool> {
        use crate::{orders::OrderInstruction, provider::InstrumentFamily};

        let order = self.journal.order(id).context("unknown spot request")?;
        Ok(order.production_bond_nominal().is_some()
            || (self.environment() == Environment::Production
                && order.instruction() == OrderInstruction::LimitDay
                && matches!(
                    order.family(),
                    Some(InstrumentFamily::Share | InstrumentFamily::Fund)
                )
                && !self.journal.private_trades_for(id)?.is_empty()))
    }

    pub(crate) async fn active_spot_facts(
        &mut self,
        id: UUID4,
        verified: &crate::provider::VerifiedInstrument,
        max_pages: usize,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        if self.class_terms.is_none()
            && let Some(obs) = self.journal.latest(id)
            && obs.lots_executed > 0
            && !self.journal.has_complete_execution_prefix(id)?
            && (obs.status == crate::orders::BrokerOrderStatus::Partial
                || (obs.status.is_terminal() && self.uses_private_terminal_recovery(id)?))
        {
            if self.environment() == Environment::Production {
                self.journal
                    .recover_production_spot_stages(&self.client, id, verified, max_pages)
                    .await?;
            } else {
                let order = self.journal.order(id).context("unknown working order")?;
                let (operation, debit) = crate::reconciliation::sandbox_operation_and_fee(
                    &self.client,
                    order,
                    obs,
                    max_pages,
                )
                .await?;
                self.journal.retain_working_spot_operation(
                    id,
                    verified,
                    operation,
                    debit.as_ref(),
                )?;
            }
        }
        self.retained_execution_facts(id, verified)
    }

    /// Collect actual-cost reports for a terminal spot order from authenticated
    /// broker operations, requiring complete pagination and exact stage matching.
    pub async fn recover_fills(
        &mut self,
        account: AccountId,
        request_id: UUID4,
        verified: &crate::provider::VerifiedInstrument,
        max_pages: usize,
    ) -> anyhow::Result<Vec<FillReport>> {
        let obs = self.recover(request_id).await?;
        self.fills_for_observation(account, request_id, &obs, verified, max_pages)
            .await
    }

    // Build reports from exactly the same cumulative observation as the order
    // report; do not perform a second state read between order and fill reports.
    pub(crate) async fn fills_for_observation(
        &mut self,
        account: AccountId,
        request_id: UUID4,
        obs: &BrokerOrderObservation,
        verified: &crate::provider::VerifiedInstrument,
        max_pages: usize,
    ) -> anyhow::Result<Vec<FillReport>> {
        let order = self
            .journal
            .order(request_id)
            .context("unknown original request")?
            .clone();
        anyhow::ensure!(
            obs.request_id == request_id,
            "execution observation request mismatch"
        );
        let latest = self
            .journal
            .latest(request_id)
            .context("missing retained observation")?;
        anyhow::ensure!(
            latest == obs,
            "execution reports require the latest retained observation"
        );

        if obs.lots_executed == 0 {
            return Ok(Vec::new());
        }
        let mut observation = obs.clone();
        if observation.status.is_terminal()
            && !self.journal.has_complete_execution_prefix(request_id)?
        {
            if self.uses_private_terminal_recovery(request_id)? {
                self.journal
                    .recover_production_spot_stages(&self.client, request_id, verified, max_pages)
                    .await?;
                observation = self
                    .journal
                    .latest(request_id)
                    .context("missing production spot observation")?
                    .clone();
            } else {
                let retained = self
                    .journal
                    .stages(request_id)
                    .context("missing execution stage inventory")?;

                anyhow::ensure!(
                    !order.is_production_delivery(),
                    "production order awaiting complete authenticated order stages"
                );
                let recovered = crate::reconciliation::terminal_operation_stages(
                    &self.client,
                    &order,
                    &observation,
                    verified,
                    max_pages,
                )
                .await?;
                crate::reports::verify_execution_prefix_extension(&retained, &recovered)?;
                observation.stages = recovered;
                self.journal.observe(observation.clone())?;
            }
        }
        let obs = &observation;
        let stages = self.journal.complete_execution_prefix(request_id)?;
        let order = &order;
        // Native FillReport has no provisional-fee authority marker. Do not
        // publish a synthetic zero fee for a real trade or infer a missing
        // fill from an order status. Research replay handles provisional fees.
        anyhow::ensure!(
            obs.status.is_terminal(),
            "confirmed partial execution retained; native fill dispatch awaits authoritative final fees"
        );
        // Final fees are immutable once retained. Reuse durable authority
        // on restart instead of making successful reconciliation depend on
        // the broker's historical operations endpoint remaining available.
        if let Some(matched) = self.journal.matched_costs(request_id) {
            anyhow::ensure!(
                matched.costs.len() == stages.len(),
                "retained cost coverage mismatch"
            );
            let by_id: std::collections::HashMap<_, _> = stages
                .iter()
                .map(|stage| (stage.trade_id.as_str(), stage))
                .collect();
            anyhow::ensure!(
                matched.costs.iter().all(|cost| by_id
                    .get(cost.stage.trade_id.as_str())
                    .is_some_and(|stage| *stage == &cost.stage)),
                "retained cost stage mismatch"
            );
            self.journal.verify_private_spot_stages(
                request_id,
                &stages,
                verified,
                Some(matched),
            )?;
            return crate::reports::fill_reports(account, order, obs, matched);
        }
        let matched = crate::reconciliation::terminal_costs(
            &self.client,
            order,
            obs,
            &stages,
            verified,
            max_pages,
        )
        .await?;
        self.journal
            .verify_private_spot_stages(request_id, &stages, verified, Some(&matched))?;
        let reports = crate::reports::fill_reports(account, order, obs, &matched)?;
        self.journal.retain_costs(request_id, matched)?;
        Ok(reports)
    }

    // A linked debit can disagree with the reported commission while the
    // quantity and consideration agree. Only retain the trade, never the fee.
    pub(crate) async fn disputed_sandbox_facts(
        &mut self,
        request: UUID4,
        verified: &crate::provider::VerifiedInstrument,
        max_pages: usize,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        anyhow::ensure!(
            self.environment() == Environment::Sandbox,
            "expected sandbox"
        );
        let order = self
            .journal
            .order(request)
            .context("missing sandbox intent")?;
        let obs = self
            .journal
            .latest(request)
            .context("missing sandbox observation")?;
        let read = || {
            crate::reconciliation::sandbox_operation_and_fee(&self.client, order, obs, max_pages)
        };
        let first = read().await?;
        let second = read().await?;
        self.journal
            .retain_disputed_sandbox_trades(request, verified, first, &second)?;
        self.retained_execution_facts(request, verified)
    }

    pub(crate) async fn active_requests(
        &self,
    ) -> anyhow::Result<std::collections::HashSet<String>> {
        crate::reconciliation::active_requests(&self.client, self.journal.account()).await
    }

    /// Submit one cancellation for an authorized active order. The
    /// cancellation acknowledgement is not a terminal order observation.
    ///
    /// # Errors
    /// Returns an error if it encounters unknown/terminal orders or repeated cancel intent;
    /// recover the original order.
    pub async fn cancel(&mut self, request_id: UUID4, target: UUID4) -> anyhow::Result<UnixNanos> {
        let order = self
            .journal
            .order(target)
            .context("unknown cancel target")?
            .clone();
        anyhow::ensure!(
            !self.journal.has_cancel_intent(target),
            "cancel already retained; reconcile instead of retrying"
        );
        let confirmation = if self.journal.is_production_contract(target) {
            self.verify_cancel_authority(target, now())?;
            let access = self.account_access().await?;
            let (raw, received) = self.read_contract_state(target).await?;
            Some((raw, received, access))
        } else {
            None
        };
        // Shutdown while queued must not leave an unsent cancellation
        // indistinguishable from a lost broker acknowledgement.
        let slot = self.client.reserve_order().await;
        let at = now();
        if let Some((raw, received, access)) = confirmation {
            let progress = self.verify_contract_cancel_state(target, raw, received, &access, at)?;
            self.journal
                .admit_cancel_with_progress(request_id, target, at, progress)?;
        } else {
            self.journal.admit_cancel(request_id, target, at)?;
        }
        let raw = slot
            .apply(&self.client, OrderRequest::Cancel, order.cancel_body())
            .await
            .context("T-Bank cancel outcome unknown; recover original request")?;
        let response: CancelResponse = serde_json::from_value(raw)?;
        let timestamp = try_datetime_to_unix_nanos(response.time)?;
        let received = crate::common::receipt_time(timestamp).await?;
        anyhow::ensure!(
            crate::orders::broker_timestamp_in_window(timestamp, at, received),
            "invalid cancel timestamp"
        );
        self.journal.acknowledge_cancel(request_id, received)?;
        Ok(timestamp)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use nautilus_common::cache::Cache;
    use nautilus_model::enums::TimeInForce;

    use super::*;
    use crate::orders::OrderInstruction;

    pub(crate) fn check_racing_contract_cancel(
        path: &Path,
        scope: &crate::class_recovery::ClassScope,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        target: UUID4,
        raw: serde_json::Value,
        at: UnixNanos,
    ) {
        let open = || {
            SandboxOrderClient::reopen_production(
                path,
                "account",
                "fixture".into(),
                1,
                scope.instrument(),
                None,
            )
            .unwrap()
        };
        let mut owner = open();
        owner
            .enable_contract_cancellation(risk.clone(), scope.book.clone(), scope.max_age_ns)
            .unwrap();
        let access = crate::accounts::AccountAccess {
            account: "account".into(),
            full_access: true,
            opened_at: Some(owner.journal.rest_spot_baseline().unwrap().opened_at),
            window: crate::accounts::ObservationWindow {
                started_at: (at.as_u64() - 3).into(),
                received_at: (at.as_u64() - 2).into(),
            },
        };
        let prior = owner.journal.latest(target).unwrap().clone();
        assert_eq!(prior.lots_executed, 0);
        let probe = owner
            .verify_contract_cancel_state(target, raw, (at.as_u64() - 1).into(), &access, at)
            .unwrap()
            .unwrap();
        let command = UUID4::new();
        let before = std::fs::read(path).unwrap();

        for case in ["missing", "venue", "terminal", "future", "limit", "date"] {
            let mut changed = probe.clone();
            match case {
                "missing" => changed.stages.clear(),
                "venue" => changed.venue_order_id = "foreign".into(),
                "terminal" => changed.status = crate::orders::BrokerOrderStatus::Cancelled,
                "future" => changed.observed_at = (at.as_u64() + 1).into(),
                "limit" => changed.stages[0].price.amount_nanos *= 2,
                "date" => changed.order_date = None,
                _ => unreachable!(),
            }
            assert!(
                owner
                    .journal
                    .admit_cancel_with_progress(command, target, at, Some(changed))
                    .is_err(),
                "{case}"
            );
        }
        assert_eq!(std::fs::read(path).unwrap(), before);
        owner
            .journal
            .admit_cancel_with_progress(command, target, at, Some(probe.clone()))
            .unwrap();
        drop(owner);
        let mut owner = open();
        assert_eq!(owner.journal.cancel_intent_at(target), Some(at));
        assert_eq!(owner.journal.latest(target), Some(&prior));
        assert!(
            owner
                .journal
                .contract_group_facts(target)
                .unwrap()
                .is_empty()
        );
        assert!(
            owner
                .journal
                .admit_cancel(UUID4::new(), target, at)
                .is_err()
        );
        let mut missing = prior;
        missing.observed_at = at;
        assert!(owner.journal.validate_listed_order(&missing).is_err());

        for case in ["id", "price", "lots", "fee", "time"] {
            let mut changed = probe.clone();
            changed.observed_at = at;
            match case {
                "id" => changed.stages[0].trade_id = "unrelated".into(),
                "price" => changed.stages[0].price.amount_nanos -= 1,
                "lots" => changed.stages[0].lots += 1,
                "fee" => changed.actual_commission.as_mut().unwrap().amount_nanos += 1,
                "time" => changed.stages[0].execution_at = at,
                _ => unreachable!(),
            }
            assert!(
                owner.journal.validate_listed_order(&changed).is_err(),
                "{case}"
            );
        }

        let mut ledger = probe.clone();
        ledger.stages[0].execution_at = 1_000_000.into();
        let mut precise = probe;
        precise.stages[0].execution_at = 1_999_999.into();
        crate::order_journal::align_cancel_probe(&mut precise, &ledger);
        assert_eq!(precise.stages, ledger.stages);
    }

    pub(crate) fn check_contract_cancellation(
        path: &Path,
        scope: &crate::class_recovery::ClassScope,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        rows: &[(UUID4, serde_json::Value)],
        cache: Option<&Cache>,
    ) {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_common::{
            cache::CacheView, clock::VirtualClock, factories::ExecutionClientFactory,
        };

        use crate::{
            accounts::{AccountAccess, ObservationWindow},
            execution_client::{
                TBankProductionExecutionConfig, TBankProductionExecutionFactory,
                TBankReconciliationConfig,
            },
        };

        let copy = path.with_file_name("cancel.jsonl");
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
            instrument: scope.instrument(),
            additional_instruments: scope.instruments()[1..]
                .iter()
                .map(|item| item.manifest.mapping.instrument)
                .collect(),
            terms: scope.book.ordered_versions(),
            max_age_ns: scope.max_age_ns,
        };
        #[cfg(feature = "python")]
        crate::python::check_cancellation_policy(config.clone(), risk);

        let mut wrong = risk.clone();
        wrong.profile.broker_account = "other".into();
        assert!(config.clone().with_derivative_cancellation(wrong).is_err());
        let policy = config.with_derivative_cancellation(risk.clone()).unwrap();
        let adapter = TBankProductionExecutionFactory
            .create(
                TraderId::from("TESTER-001"),
                "TBANK",
                policy.as_ref(),
                CacheView::new(Rc::new(RefCell::new(Cache::default()))),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .unwrap();
        assert!(!adapter.requires_netting_reduction_target());
        drop(adapter);
        let open = || {
            SandboxOrderClient::reopen_production(
                &copy,
                "account",
                "fixture".into(),
                1,
                scope.instrument(),
                None,
            )
            .unwrap()
        };
        let mut owner = open();
        let base = owner
            .journal
            .latest(rows[0].0)
            .unwrap()
            .observed_at
            .as_u64()
            + 40;
        let at = (base + 4).into();
        let access = AccountAccess {
            account: "account".into(),
            full_access: true,
            opened_at: Some(owner.journal.rest_spot_baseline().unwrap().opened_at),
            window: ObservationWindow {
                started_at: base.into(),
                received_at: (base + 1).into(),
            },
        };
        assert!(owner.verify_cancel_authority(rows[0].0, at).is_err());
        let mut altered = risk.clone();
        altered.max_batch_debit_rub_nanos += 1;
        assert!(
            owner
                .enable_contract_cancellation(altered, scope.book.clone(), scope.max_age_ns)
                .is_err()
        );
        owner
            .enable_contract_cancellation(risk.clone(), scope.book.clone(), scope.max_age_ns)
            .unwrap();

        if let Some(cache) = cache {
            crate::class_execution::tests::check_production_cancel_targets(
                &mut owner, scope, cache, at,
            );
        }

        for (target, raw) in rows {
            let check = |value, access: &AccountAccess, at| {
                owner.verify_contract_cancel_state(*target, value, (base + 3).into(), access, at)
            };
            check(raw.clone(), &access, at).unwrap();
            let mut denied = access.clone();
            denied.full_access = false;
            assert!(check(raw.clone(), &denied, at).is_err());
            assert!(check(raw.clone(), &access, (base + scope.max_age_ns + 1).into()).is_err());
            let mut changed = risk.clone();
            changed.max_batch_debit_rub_nanos += 1;
            assert!(
                owner
                    .journal
                    .verify_contract_cancellation(*target, &changed, at)
                    .is_err()
            );
            assert!(
                owner
                    .verify_cancel_authority(*target, (base + 86_400_000_000_000).into())
                    .is_err()
            );

            for field in [
                "orderId",
                "instrumentUid",
                "accountId",
                "priceType",
                "orderRequestId",
                "executionReportStatus",
            ] {
                let mut changed = raw.clone();
                changed[field] = serde_json::json!("foreign");
                assert!(check(changed, &access, at).is_err(), "{field}");
            }

            if cache.is_some() {
                let mut changed = raw.clone();
                changed["stages"][0]["tradeId"] = serde_json::json!("unrelated");
                assert!(check(changed, &access, at).is_err());
            }
        }
        assert_eq!(std::fs::read(path).unwrap(), std::fs::read(&copy).unwrap());
        let target = rows[0].0;
        let command = UUID4::new();
        owner.journal.admit_cancel(command, target, at).unwrap();
        drop(owner);
        let mut owner = open();
        assert_eq!(owner.journal.cancel_intent_at(target), Some(at));
        if let Some(cache) = cache {
            owner
                .enable_contract_cancellation(risk.clone(), scope.book.clone(), scope.max_age_ns)
                .unwrap();
            let tomorrow = (at.as_u64() + 86_400_000_000_000).into();
            assert!(owner.verify_cancel_authority(target, tomorrow).is_err());
            crate::class_execution::tests::check_production_cancel_targets(
                &mut owner, scope, cache, tomorrow,
            );
        }
        assert!(owner.journal.has_cancel_intent(target));
        assert!(
            owner
                .journal
                .admit_cancel(UUID4::new(), target, at)
                .is_err()
        );
        assert!(
            owner
                .journal
                .validate_cancel_identity(command, rows[1].0)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn private_trade_blocks_lagging_recovery_but_allows_cancel_probe(
        #[values(false, true)] production: bool,
    ) {
        use serde_json::json;

        use crate::{
            orders::tests::prepared,
            private_stream::{PrivateTrade, PrivateTradeBatch},
            recovery::tests::{reopen_working, working_journal},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("day.jsonl");
        let order = prepared();
        let id = order.request_id();
        let raw = json!({
            "orderId":"venue", "orderRequestId":id.to_string(), "instrumentUid":order.uid(),
            "direction":"ORDER_DIRECTION_BUY", "orderType":"ORDER_TYPE_LIMIT",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_NEW",
            "lotsRequested":"2", "lotsExecuted":"0",
            "initialSecurityPrice":{"currency":"rub","units":"100","nano":250_000_000},
            "orderDate":"1970-01-01T00:00:00.000000013Z"
        });
        working_journal(&path, production)
            .admit_submit(order.clone())
            .unwrap();
        let mut owner = reopen_working(&path, production, StrategyId::from("S-001"), 1);
        owner
            .record_order_state(id, raw.clone(), 14.into())
            .unwrap();
        owner
            .journal
            .observe_private(PrivateTradeBatch {
                session: UUID4::new(),
                ordinal: 1,
                stream_id: "trades".into(),
                account: order.account().into(),
                venue_order_id: "venue".into(),
                instrument_uid: order.uid().into(),
                side: order.side(),
                created_at: 15.into(),
                received_at: 16.into(),
                trades: vec![PrivateTrade {
                    trade_id: "first".into(),
                    quantity: 10,
                    quote_nanos: 100_250_000_000,
                    execution_at: 15.into(),
                }],
            })
            .unwrap();
        drop(owner);

        let mut owner = reopen_working(&path, production, StrategyId::from("S-001"), 1);
        let error = owner
            .record_order_state(id, raw.clone(), 17.into())
            .unwrap_err();
        assert!(error.to_string().contains("lags private trades"));
        assert!(owner.check_cancel_state(id, raw, 18.into()).unwrap());
        assert_eq!(owner.journal.pending(), vec![id]);
        assert_eq!(owner.journal.private_trades_for(id).unwrap().len(), 1);
    }

    #[rstest::rstest]
    fn new_cash_day_limit_requires_exact_broker_price(
        #[values(false, true)] production: bool,
        #[values(false, true)] fund: bool,
    ) {
        use serde_json::json;

        use crate::{
            orders::tests::prepared_for,
            provider::InstrumentFamily,
            recovery::tests::{reopen_working, working_journal},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("day.jsonl");
        let order = prepared_for(if fund {
            InstrumentFamily::Fund
        } else {
            InstrumentFamily::Share
        });
        let id = order.request_id();
        let mut raw = json!({
            "orderId":"venue", "orderRequestId":id.to_string(), "instrumentUid":order.uid(),
            "direction":"ORDER_DIRECTION_BUY", "orderType":"ORDER_TYPE_LIMIT",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_NEW",
            "lotsRequested":"2", "lotsExecuted":"0",
            "orderDate":"1970-01-01T00:00:00.000000013Z"
        });
        working_journal(&path, production)
            .admit_submit(order)
            .unwrap();
        let mut owner = reopen_working(&path, production, StrategyId::from("S-001"), 1);
        let before = std::fs::read(&path).unwrap();
        assert!(
            owner
                .record_order_state(id, raw.clone(), 14.into())
                .is_err()
        );

        for price in [
            json!({"currency":"usd","units":"100","nano":250_000_000}),
            json!({"currency":"rub","units":"100","nano":250_000_001}),
            json!({"currency":"rub","units":"100","nano":249_999_999}),
        ] {
            raw["initialSecurityPrice"] = price;
            assert!(
                owner
                    .record_order_state(id, raw.clone(), 14.into())
                    .is_err()
            );
        }
        assert!(owner.journal.latest(id).is_none());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        raw["initialSecurityPrice"] = json!({"currency":"rub","units":"100","nano":250_000_000});
        owner.record_order_state(id, raw, 15.into()).unwrap();
    }

    #[rstest::rstest]
    #[case("ok")]
    #[case("venue")]
    #[case("cash")]
    #[case("account")]
    #[case("history")]
    #[case("position")]
    fn working_cash_requires_one_consistent_snapshot(
        #[case] fault: &str,
        #[values(false, true)] production: bool,
    ) {
        use crate::{
            accounts::{ObservationWindow, decode},
            recovery::tests::{retain_cash_baseline, working_journal, working_pair},
        };
        let dir = tempfile::tempdir().unwrap();
        let mut journal = working_journal(&dir.path().join("cash.jsonl"), production);
        if !production {
            retain_cash_baseline(&mut journal);
        }
        let _pair = working_pair(&mut journal, true);
        let mut active = journal.active_execution_venues().unwrap();
        assert_eq!(active.len(), 2);
        let mut history = journal.rest_spot_baseline().unwrap().clone();
        let window = |t: u64| ObservationWindow {
            started_at: t.into(),
            received_at: (t + 1).into(),
        };
        let total = if fault == "cash" { 5001 } else { 5000 };
        let account = if fault == "account" {
            "other"
        } else {
            "account"
        };
        let inventory=decode(account,
            serde_json::json!({"accountId":account,"money":[{"currency":"rub","units":total-100}],
                "blocked":[{"currency":"rub","units":100}]}),
            serde_json::json!({"accountId":account,"positions":[{
                "instrumentType":"currency","ticker":"RUB000UTSTOM",
                "instrumentUid":"rub","positionUid":"rub-pos","quantity":{"units":total},"blockedLots":{"units":100}
            }]}),
            &[],(window(12),window(13))).unwrap();

        match fault {
            "venue" => {
                active.clear();
            }
            "history" => history.as_of = 9.into(),
            "position" => {
                history
                    .positions
                    .insert(InstrumentId::from("TEST.MOEX"), rust_decimal::Decimal::ONE);
            }
            _ => {}
        }
        let result = ActiveCashSnapshot::reconcile(&journal, &active, &[], history, inventory);
        if fault == "ok" {
            let snapshot = result.unwrap();
            assert_eq!(
                snapshot.balance.locked.as_decimal(),
                rust_decimal::Decimal::from(100)
            );
            assert_eq!(
                snapshot.balance.free.as_decimal(),
                rust_decimal::Decimal::from(4900)
            );
        } else {
            assert!(result.is_err());
        }
    }

    #[rstest::rstest]
    #[case::before_portfolio(11, 100, 25, false)]
    #[case::at_portfolio(12, 100, 25, true)]
    #[case::between(13, 100, 25, true)]
    #[case::at_positions(14, 100, 25, true)]
    #[case::after_positions(15, 100, 25, false)]
    #[case::changed_split(13, 101, 24, false)]
    #[case::released(13, 125, 0, false)]
    fn spot_history_interval_requires_stable_inventory_around_operations(
        #[case] through: u64,
        #[case] free: i64,
        #[case] locked: i64,
        #[case] valid: bool,
    ) {
        use crate::accounts::{ObservationWindow, decode};

        let window = |t: u64| ObservationWindow {
            started_at: t.into(),
            received_at: (t + 1).into(),
        };
        let read = |t, free, locked| {
            decode(
                "a",
                serde_json::json!({"accountId":"a","money":[{"currency":"rub","units":free}],
                    "blocked":[{"currency":"rub","units":locked}]}),
                serde_json::json!({"accountId":"a","positions":[{
                    "instrumentType":"currency","ticker":"RUB000UTSTOM",
                    "instrumentUid":"rub","positionUid":"rub-pos",
                    "quantity":{"units":125},"blockedLots":{"units":locked}
                }]}),
                &[],
                (window(t), window(t + 1)),
            )
            .unwrap()
        };
        let before = read(10, 100, 25);
        let after = read(14, free, locked);
        assert_eq!(
            verify_spot_interval(&before, through.into(), &after, 16.into(), 6).is_ok(),
            valid
        );
        assert!(verify_spot_interval(&before, through.into(), &after, 17.into(), 6).is_err());
    }

    #[rstest::rstest]
    fn released_limit_repricing_preserves_exclusive_route(
        #[values(false, true)] production: bool,
        #[values(None, Some(1), Some(2))] reduce_at: Option<u64>,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    ) {
        use nautilus_model::{
            data::QuoteTick,
            enums::{OrderType, TriggerType},
            events::{OrderEventAny, OrderReleased},
            identifiers::ClientId,
            orders::{Order, OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Price, Quantity},
        };
        use rust_decimal::Decimal;

        use crate::{
            execution_client::retained_replacement_updates,
            orders::{BrokerOrderStatus, OrderInstruction, tests::fixture},
            provider::InstrumentFamily,
            recovery::tests::{reopen_working, working_account, working_journal},
        };

        let (mut verified, terms) = fixture();
        let account = working_account(production);
        let trigger = OrderTestBuilder::new(OrderType::StopLimit)
            .instrument_id(terms.instrument)
            .side(side)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .trigger_price(Price::from("100.25"))
            .time_in_force(TimeInForce::Day)
            .emulation_trigger(TriggerType::BidAsk)
            .build();
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .client_order_id(trigger.client_order_id())
            .side(side)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .time_in_force(TimeInForce::Day)
            .build();
        let mut leg = native.init_event().clone();
        leg.trigger_instrument_id = Some(terms.instrument);
        let release = OrderReleased::new(
            native.trader_id(),
            native.strategy_id(),
            terms.instrument,
            native.client_order_id(),
            Price::from("100.25"),
            UUID4::new(),
            10.into(),
            10.into(),
            None,
        );
        let mut cached = OrderAny::from_events(vec![
            OrderEventAny::Initialized(trigger.init_event().clone()),
            OrderEventAny::Initialized(leg),
            OrderEventAny::Released(release),
        ])
        .unwrap();
        let command = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            Some(ClientId::from("TBANK")),
            None,
            UUID4::new(),
            10.into(),
        );
        let mut original =
            PreparedOrder::from_command("account", &command, &verified, &terms, 11.into(), 10)
                .unwrap();
        let submitted =
            original.submission_event(&command, account, Some(release.event_id), 12.into());
        cached.apply(OrderEventAny::Submitted(submitted)).unwrap();
        cached
            .apply(TestOrderEventStubs::accepted(
                &cached,
                account,
                VenueOrderId::from("V0"),
            ))
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("release.jsonl");
        let mut journal = working_journal(&path, production);
        let mut obs = BrokerOrderObservation {
            request_id: original.request_id(),
            venue_order_id: "V0".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 2,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 14.into(),
            order_date: Some(13.into()),
        };
        journal.admit_submit(original).unwrap();
        journal.observe(obs.clone()).unwrap();
        drop(journal);

        for step in 1..=2_u64 {
            let at = 15 + step * 10;
            verified.observed_at = at.into();
            let mut owner = reopen_working(&path, production, native.strategy_id(), 2);
            let target = obs.request_id;
            let prior = owner.journal.order(target).unwrap();
            assert!(owner.journal.verify_working_limits(&[target]).is_err());
            let cents = if side == OrderSide::Buy {
                10025 + step
            } else {
                10025 - step
            };
            let lots = if reduce_at.is_some_and(|at| step >= at) {
                1_i64
            } else {
                2
            };
            let mut next = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                native.client_order_id(),
                &verified,
                &terms,
                side,
                OrderInstruction::LimitDay,
                Decimal::from(lots * 10),
                Some(Decimal::from(cents) / Decimal::from(100)),
                at.into(),
                10,
            )
            .unwrap();
            assert!(
                owner
                    .cash_reprice_window(prior, &next, &cached, InstrumentFamily::Share, 10)
                    .is_err()
            );
            owner.max_reprice_book_age_ns = Some(5);
            owner.require_exchange_session = true;

            for family in [InstrumentFamily::Share, InstrumentFamily::Fund] {
                assert_eq!(
                    owner
                        .cash_reprice_window(prior, &next, &cached, family, 10)
                        .unwrap(),
                    Some(5)
                );
            }
            assert!(
                owner
                    .cash_reprice_window(prior, &next, &cached, InstrumentFamily::Bond, 10)
                    .is_err()
            );
            let bid = if side == OrderSide::Buy {
                "100.30"
            } else {
                "100.20"
            };
            let ask = if side == OrderSide::Buy {
                "100.31"
            } else {
                "100.21"
            };
            let quote = QuoteTick::new(
                terms.instrument,
                Price::from(bid),
                Price::from(ask),
                Quantity::from(10),
                Quantity::from(10),
                at.into(),
                at.into(),
            );
            next.retain_reprice_book(target, &[target], account, quote, at.into(), 5);
            assert!(owner.journal.admit_replace(target, next.clone()).is_err());
            let mut wrong = next.clone();
            wrong.bind_reprice_release(UUID4::new()).unwrap();
            assert!(owner.journal.admit_replace(target, wrong).is_err());
            next.bind_reprice_release(release.event_id).unwrap();
            let id = next.request_id();
            owner.journal.admit_replace(target, next).unwrap();
            drop(owner);
            let mut owner = reopen_working(&path, production, native.strategy_id(), 2);
            assert_eq!(owner.journal.unconfirmed_replacement(), Some(id));
            obs.status = BrokerOrderStatus::Cancelled;
            obs.observed_at = (at + 1).into();
            owner.journal.observe(obs.clone()).unwrap();
            obs.request_id = id;
            obs.lots_requested = lots;
            obs.status = BrokerOrderStatus::New;
            obs.venue_order_id = format!("V{step}");
            obs.order_date = Some((at + 2).into());
            obs.observed_at = (at + 3).into();
            owner.journal.observe(obs.clone()).unwrap();
            owner.journal.confirm_replace(id).unwrap();
            let rows = owner.journal.order_submissions().unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].request_id, id);
            assert_eq!(rows[0].pending_replacement_id, None);
            assert_eq!(rows[0].initial_request_id, command.command_id);
            assert_eq!(rows[0].submitted, Some(submitted));
            assert_eq!(rows[0].release_id(), Some(release.event_id));
            assert!(owner.journal.verify_working_limits(&[id]).is_err());
            let updates = retained_replacement_updates(&owner.journal, id, &cached).unwrap();
            assert_eq!(updates.len(), 1);
            cached.apply(updates.into_iter().next().unwrap()).unwrap();
            assert_eq!(cached.quantity().as_decimal(), Decimal::from(lots * 10));
            assert_eq!(
                cached.venue_order_id().unwrap().as_str(),
                obs.venue_order_id
            );
        }
    }

    #[rstest::rstest]
    #[case(TimeInForce::Ioc, "TIME_IN_FORCE_FILL_AND_KILL")]
    #[case(TimeInForce::Fok, "TIME_IN_FORCE_FILL_OR_KILL")]
    fn sandbox_immediate_price_improvement_requires_exact_executed_amount(
        #[case] tif: TimeInForce,
        #[case] wire: &str,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
        #[values(false, true)] fund: bool,
        #[values(false, true)] released: bool,
    ) {
        use nautilus_model::{
            enums::OrderType,
            identifiers::ClientId,
            orders::{Order, builder::OrderTestBuilder},
            types::{Price, Quantity},
        };
        use serde_json::json;

        use crate::{
            orders::tests::fixture,
            provider::InstrumentFamily,
            recovery::tests::{reopen_working, working_account, working_journal},
        };

        let (mut verified, terms) = fixture();
        if fund {
            verified.manifest.family = InstrumentFamily::Fund;
        }
        let account = working_account(false);
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(side)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .time_in_force(tif)
            .build();
        let strategy = native.strategy_id();
        let cmd = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            Some(ClientId::from("TBANK")),
            None,
            UUID4::new(),
            10.into(),
        );
        let mut order =
            PreparedOrder::from_command("account", &cmd, &verified, &terms, 11.into(), 10).unwrap();
        let id = order.request_id();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ioc.jsonl");
        drop(working_journal(&path, false));
        let mut owner = reopen_working(&path, false, strategy, 1);

        order.initial_submission_event(&cmd, account, released.then(UUID4::new), 12.into());
        owner.journal.admit_submit(order.clone()).unwrap();
        let body = order.request_body().unwrap();
        let (price, worse) = if side == OrderSide::Buy {
            (100, 101)
        } else {
            (101, 100)
        };
        let raw = json!({
            "orderId":"venue", "orderRequestId":id.to_string(), "instrumentUid":order.uid(),
            "direction":body["direction"], "orderType":"ORDER_TYPE_LIMIT",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
            "lotsRequested":"2", "lotsExecuted":"2", "timeInForce":wire,
            "orderDate":"1970-01-01T00:00:00.000000013Z",
            "initialSecurityPrice":{"currency":"rub","units":price.to_string()},
            "executedOrderPrice":{"currency":"rub","units":(price*20).to_string(),"nano":0}
        });
        assert!(
            order
                .verify_immediate_limit(&raw, Environment::Production)
                .is_err()
        );
        assert!(order.verify_cash_limit_price(&raw).is_err());
        let before = std::fs::read(&path).unwrap();

        for (pointer, value) in [
            ("/executedOrderPrice/nano", json!(1)),
            ("/executedOrderPrice/currency", json!("usd")),
            ("/executedOrderPrice", json!(null)),
            ("/initialSecurityPrice/currency", json!("usd")),
            ("/lotsExecuted", json!("0")),
            ("/timeInForce", json!("TIME_IN_FORCE_DAY")),
            (
                "/executionReportStatus",
                json!("EXECUTION_REPORT_STATUS_NEW"),
            ),
        ] {
            let mut bad = raw.clone();
            *bad.pointer_mut(pointer)
                .unwrap_or_else(|| panic!("missing {pointer}")) = value;
            assert!(owner.record_order_state(id, bad, 15.into()).is_err());
        }
        let mut bad = raw.clone();
        bad["initialSecurityPrice"]["units"] = json!(worse.to_string());
        bad["executedOrderPrice"]["units"] = json!((worse * 20).to_string());
        assert!(owner.record_order_state(id, bad, 15.into()).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let mut partial = raw.clone();
        partial["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        partial["lotsExecuted"] = json!("1");
        partial["executedOrderPrice"]["units"] = json!((price * 10).to_string());
        assert_eq!(
            owner.decode_order_state(id, partial, 15.into()).is_ok(),
            tif == TimeInForce::Ioc
        );
        owner.record_order_state(id, raw, 15.into()).unwrap();
        drop(owner);
        let owner = reopen_working(&path, false, strategy, 1);
        let report = crate::reports::order_report(
            account,
            owner.journal.order(id).unwrap(),
            owner.journal.latest(id).unwrap(),
        )
        .unwrap();
        assert_eq!(report.time_in_force, tif);
        assert_eq!(report.price, Some(Price::from("100.25")));
        assert_eq!(report.filled_qty, Quantity::from(20));
    }

    fn check_private_delivery(
        path: &std::path::Path,
        journal: &mut OrderJournal,
        order: &PreparedOrder,
        verified: &crate::provider::VerifiedInstrument,
        matched: &crate::reports::MatchedCosts,
    ) {
        use crate::private_stream::{PrivateTrade, PrivateTradeBatch};

        let id = order.request_id();
        let stages = journal.complete_execution_prefix(id).unwrap();
        let last = stages.last().unwrap();
        let obs = journal.latest(id).unwrap();
        let batch = PrivateTradeBatch {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "delivery".into(),
            account: order.account().into(),
            venue_order_id: obs.venue_order_id.clone(),
            instrument_uid: order.uid().into(),
            side: order.side(),
            created_at: last.execution_at,
            received_at: obs.observed_at,
            trades: vec![PrivateTrade {
                trade_id: last.trade_id.clone(),
                quantity: order.native_units(last.lots).unwrap(),
                quote_nanos: last.price.amount_nanos,
                execution_at: last.execution_at,
            }],
        };
        let dir = tempfile::tempdir().unwrap();
        let copy = dir.path().join("conflict.jsonl");
        std::fs::copy(path, &copy).unwrap();
        let mut isolated =
            OrderJournal::reopen_scoped(&copy, order.account(), Some(order.instrument())).unwrap();
        let mut wrong = batch.clone();
        wrong.trades[0].quote_nanos += 1;
        assert!(isolated.observe_private(wrong).is_err());
        assert!(isolated.execution_conflict().is_some());
        assert!(isolated.verify_private_recovery_inventory().is_err());
        journal.observe_private(batch).unwrap();
        assert!(
            journal
                .verify_private_spot_stages(id, &stages, verified, None)
                .is_err()
        );
        let mut listing = verified.clone();
        listing.source["instrument"]["nominal"]["units"] = serde_json::json!("1");
        assert!(
            journal
                .verify_private_spot_stages(id, &stages, &listing, Some(matched))
                .is_err()
        );
        journal
            .verify_private_spot_stages(id, &stages, verified, Some(matched))
            .unwrap();
    }

    #[rstest::rstest]
    fn production_delivery_ioc_restores_only_executed_lots_and_final_fees(
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
        #[values(false, true)] private: bool,
    ) {
        use nautilus_model::{
            enums::OrderStatus,
            financial::QuoteConvention,
            orders::{Order, builder::OrderTestBuilder},
            types::{Price, Quantity},
        };
        use rust_decimal::Decimal;
        use serde_json::json;

        use crate::{
            orders::tests::fixture,
            provider::InstrumentFamily,
            recovery::tests::{reopen_working, working_account, working_journal},
        };

        let (mut verified, mut terms) = fixture();
        verified.manifest.family = InstrumentFamily::Currency;
        verified.source =
            json!({"instrument":{"currency":"rub","nominal":{"currency":"kzt","units":"100"}}});
        terms.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
            quote_nominal: Decimal::from(100),
        };
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(side)
            .quantity(Quantity::from(30))
            .price(Price::from("100.25"))
            .time_in_force(TimeInForce::Ioc)
            .build();
        let strategy = native.strategy_id();
        let account = working_account(true);
        let cmd = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            None,
            None,
            UUID4::new(),
            10.into(),
        );
        let mut order =
            PreparedOrder::from_command("account", &cmd, &verified, &terms, 11.into(), 10).unwrap();
        order.bind_production_delivery(&verified, &terms).unwrap();
        order.initial_submission_event(&cmd, account, None, 12.into());
        let id = order.request_id();
        let body = order.request_body().unwrap();
        assert_eq!(body["timeInForce"], "TIME_IN_FORCE_FILL_AND_KILL");
        assert_eq!(body["confirmMarginTrade"], false);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ioc.jsonl");
        drop(working_journal(&path, true));
        let reopen = || reopen_working(&path, true, strategy, 1);
        let mut owner = reopen();
        let mut risk = owner.risk.take().unwrap();
        risk.allow_immediate_limits = true;
        owner
            .set_delivery_policy(
                risk,
                DeliveryPolicy {
                    fok: false,
                    ioc: true,
                },
            )
            .unwrap();
        assert!(owner.permits_delivery(order.instruction()));
        assert!(!owner.permits_delivery(crate::orders::OrderInstruction::LimitFok));
        owner.journal.admit_submit(order.clone()).unwrap();
        drop(owner);

        let mut owner = reopen();
        assert!(!owner.permits_delivery(order.instruction()));
        assert!(owner.journal.admit_submit(order.clone()).is_err());
        let time = "1970-01-01T00:00:00.000000014Z";
        let price = json!({"currency":"rub","units":"1","nano":2_500_000});
        let mut raw = json!({
            "orderId":"venue","orderRequestId":id.to_string(),"instrumentUid":order.uid(),
            "direction":body["direction"],"orderType":"ORDER_TYPE_LIMIT",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
            "lotsRequested":"3","lotsExecuted":"2","timeInForce":"TIME_IN_FORCE_FILL_AND_KILL",
            "orderDate":"1970-01-01T00:00:00.000000013Z","initialSecurityPrice":price,
            "executedOrderPrice":{"currency":"rub","units":"20","nano":50_000_000},
            "stages":[
                {"tradeId":"a","quantity":"1","executionTime":time,"price":price},
                {"tradeId":"b","quantity":"1","executionTime":time,"price":price}
            ]
        });
        owner
            .record_order_state(id, raw.clone(), 15.into())
            .unwrap();
        assert!(
            owner
                .journal
                .spot_execution_facts(account, id, &verified)
                .is_err()
        );
        drop(owner);

        let mut owner = reopen();
        raw["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        raw["executedCommission"] = json!({"currency":"rub","units":"1","nano":10_000_000});
        let obs = owner.record_order_state(id, raw, 16.into()).unwrap();
        assert!(
            owner
                .journal
                .spot_execution_facts(account, id, &verified)
                .is_err()
        );
        let (kind, units, nano) = if side == OrderSide::Buy {
            ("OPERATION_TYPE_BUY", "-20", -50_000_000)
        } else {
            ("OPERATION_TYPE_SELL", "20", 50_000_000)
        };
        let operation = json!({
            "id":"venue","brokerAccountId":"account","instrumentUid":order.uid(),"positionUid":"pos",
            "type":kind,"state":"OPERATION_STATE_EXECUTED","quantity":"30","quantityDone":"20","quantityRest":"10",
            "payment":{"currency":"rub","units":units,"nano":nano},
            "commission":{"currency":"rub","units":"-1","nano":-10_000_000},
            "tradesInfo":{"trades":[
                {"num":"b","quantity":"10","date":time,"price":price},
                {"num":"a","quantity":"10","date":time,"price":price}
            ]}
        });
        let costs = |op| {
            crate::reports::match_terminal_costs_at_precision(
                &order,
                &obs,
                &obs.stages,
                &verified,
                op,
                true,
                false,
            )
        };
        let mut wrong = operation.clone();
        wrong["quantity"] = json!("40");
        wrong["quantityRest"] = json!("20");
        assert!(costs(wrong).is_err());
        let mut wrong = operation.clone();
        wrong["commission"]["nano"] = json!(-10_000_001);
        assert!(costs(wrong).is_err());
        let mut wrong = operation.clone();
        wrong["tradesInfo"]["trades"][1]["num"] = json!("b");
        assert!(costs(wrong).is_err());
        let matched = costs(operation).unwrap();
        let mut shifted = matched.clone();
        shifted.costs[0].commission.amount_nanos += 1;
        shifted.costs[1].commission.amount_nanos -= 1;
        assert!(crate::reports::fill_reports(account, &order, &obs, &shifted).is_err());
        assert!(owner.journal.retain_costs(id, shifted).is_err());

        if private {
            check_private_delivery(&path, &mut owner.journal, &order, &verified, &matched);
        }
        owner.journal.retain_costs(id, matched).unwrap();
        drop(owner);

        let owner = reopen();
        let report =
            crate::reports::order_report(account, &order, owner.journal.latest(id).unwrap())
                .unwrap();
        assert_eq!(report.order_status, OrderStatus::Canceled);
        assert_eq!(report.time_in_force, TimeInForce::Ioc);
        assert_eq!(report.quantity, Quantity::from(30));
        assert_eq!(report.filled_qty, Quantity::from(20));
        owner.journal.verify_private_inventory().unwrap();
        let facts = owner
            .journal
            .spot_execution_facts(account, id, &verified)
            .unwrap();
        assert_eq!(facts.len(), 2);
        for fact in facts {
            let fill = fact.into_final_report().unwrap();
            assert_eq!(fill.last_qty, Quantity::from(10));
            assert_eq!(fill.last_px, Price::from("100.25"));
            assert_eq!(fill.commission.currency, Currency::RUB());
            assert_eq!(fill.commission.as_decimal(), Decimal::new(505, 3));
        }
    }

    #[rstest::rstest]
    #[case::empty(false, false)]
    #[case::filled(true, false)]
    #[case::private(true, true)]
    fn production_delivery_checks_wallet_before_durable_fok_recovery(
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
        #[case] filled: bool,
        #[case] private: bool,
    ) {
        use nautilus_model::{
            enums::OrderType,
            financial::QuoteConvention,
            orders::{Order, builder::OrderTestBuilder},
            types::{Price, Quantity},
        };
        use rust_decimal::Decimal;
        use serde_json::json;

        use crate::{
            accounts::ReportedCurrency,
            orders::tests::fixture,
            private_stream::{PrivateTrade, PrivateTradeBatch},
            production_risk,
            provider::InstrumentFamily,
            recovery::tests::{reopen_working, working_account, working_journal},
            risk::OrderFunding,
        };

        let (mut verified, mut terms) = fixture();
        verified.manifest.family = InstrumentFamily::Currency;
        verified.source =
            json!({"instrument":{"currency":"rub","nominal":{"currency":"kzt","units":"100"}}});
        terms.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
            quote_nominal: Decimal::from(100),
        };
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(side)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .time_in_force(TimeInForce::Fok)
            .build();
        let strategy = native.strategy_id();
        let cmd = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            None,
            None,
            UUID4::new(),
            10.into(),
        );
        let mut order =
            PreparedOrder::from_command("account", &cmd, &verified, &terms, 11.into(), 10).unwrap();
        order.bind_production_delivery(&verified, &terms).unwrap();
        order.initial_submission_event(&cmd, working_account(true), None, 12.into());
        let body = order.request_body().unwrap();
        assert_eq!(body["price"]["nano"], 2_500_000);
        assert_eq!(body["confirmMarginTrade"], false);
        let id = order.request_id();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("delivery.jsonl");
        drop(working_journal(&path, true));
        let mut owner = reopen_working(&path, true, strategy, 1);
        let (_, mut snapshot, at) = production_risk::tests::setup();
        snapshot
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos = 5_000_000_000_000;
        snapshot.reported_cash_exposure_rub_nanos = Some(0);
        let budget = PurchaseBudget {
            proposed: PurchaseCost::new(
                &order,
                &ProductionOrderPreview {
                    lots: 2,
                    max_lots: 2,
                    funding: OrderFunding::OwnFunds,
                    principal: Money::from("20.05 RUB"),
                    accrued_interest: None,
                    commission: Money::from("1 RUB"),
                    estimated_cash_movement: Money::from("21.05 RUB"),
                },
            )
            .unwrap(),
            peers: vec![],
            sale_fees: HashMap::new(),
        };
        let check = |owner: &SandboxOrderClient, snapshot: &crate::accounts::AccountObservation| {
            owner.check_production_risk(
                strategy,
                &order,
                snapshot,
                at,
                2,
                (side == OrderSide::Buy).then_some(&budget),
            )
        };
        assert!(check(&owner, &snapshot).is_err());
        let mut risk = owner.risk.take().unwrap();
        risk.allow_immediate_limits = true;
        owner
            .set_delivery_policy(
                risk,
                DeliveryPolicy {
                    fok: true,
                    ioc: false,
                },
            )
            .unwrap();
        assert!(!owner.permits_delivery(crate::orders::OrderInstruction::LimitIoc));
        snapshot.currency_rows.push(ReportedCurrency {
            uid: order.uid().into(),
            position_uid: "pos".into(),
            quantity: Decimal::ONE,
        });
        assert!(check(&owner, &snapshot).is_err());
        snapshot.currency_rows[0].quantity = if side == OrderSide::Buy {
            Decimal::ZERO
        } else {
            Decimal::from(20)
        };
        check(&owner, &snapshot).unwrap();
        owner.journal.admit_submit(order.clone()).unwrap();
        assert!(check(&owner, &snapshot).is_err());
        drop(owner);

        let mut owner = reopen_working(&path, true, strategy, 1);
        assert!(owner.journal.admit_submit(order.clone()).is_err());
        let mut raw = json!({
            "orderId":"venue", "orderRequestId":id.to_string(), "instrumentUid":order.uid(),
            "direction":body["direction"], "orderType":"ORDER_TYPE_LIMIT",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
            "lotsRequested":"2", "lotsExecuted":"1", "timeInForce":"TIME_IN_FORCE_FILL_OR_KILL",
            "orderDate":"1970-01-01T00:00:00.000000013Z",
            "initialSecurityPrice":{"currency":"rub","units":"1","nano":2_500_000}
        });
        assert!(
            owner
                .record_order_state(id, raw.clone(), 15.into())
                .is_err()
        );

        if filled {
            let time = "1970-01-01T00:00:00.000000014Z";
            let price = raw["initialSecurityPrice"].clone();
            raw["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_FILL");
            raw["lotsExecuted"] = json!("2");
            raw["executedOrderPrice"] = json!({"currency":"rub","units":"20","nano":50_000_000});
            raw["executedCommission"] = json!({"currency":"rub","units":"1"});
            raw["stages"] =
                json!([{"tradeId":"trade","quantity":"2","executionTime":time,"price":price}]);
            owner.record_order_state(id, raw, 15.into()).unwrap();
            let obs = owner.journal.latest(id).unwrap();
            let (kind, units, nano) = if side == OrderSide::Buy {
                ("OPERATION_TYPE_BUY", "-20", -50_000_000)
            } else {
                ("OPERATION_TYPE_SELL", "20", 50_000_000)
            };
            let operation = json!({
                "id":"venue","brokerAccountId":"account","instrumentUid":order.uid(),"positionUid":"pos",
                "type":kind,"state":"OPERATION_STATE_EXECUTED","quantity":"20","quantityDone":"20",
                "payment":{"currency":"rub","units":units,"nano":nano},
                "commission":{"currency":"rub","units":"-1"},
                "tradesInfo":{"trades":[{"num":"trade","quantity":"20","date":time,"price":price}]}
            });
            let costs = crate::reports::match_terminal_costs_at_precision(
                &order,
                obs,
                &obs.stages,
                &verified,
                operation,
                true,
                false,
            )
            .unwrap();

            if private {
                check_private_delivery(&path, &mut owner.journal, &order, &verified, &costs);
            }
            owner.journal.retain_costs(id, costs).unwrap();
            drop(owner);
            let owner = reopen_working(&path, true, strategy, 1);
            owner.journal.verify_private_inventory().unwrap();
            let facts = owner
                .journal
                .spot_execution_facts(working_account(true), id, &verified)
                .unwrap();
            assert_eq!(facts.len(), 1);
            assert_eq!(facts[0].last_px, Price::from("100.25"));
            assert_eq!(facts[0].last_qty, Quantity::from(20));
            return;
        }
        raw["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        raw["lotsExecuted"] = json!("0");
        owner.record_order_state(id, raw, 15.into()).unwrap();
        let opening = owner.journal.rest_spot_baseline().unwrap();
        assert!(
            owner
                .verify_delivery_ledger(opening, std::slice::from_ref(&verified))
                .unwrap()
                .is_empty()
        );

        // A flat wallet and a cancelled local order do not explain a
        // private trade from an unknown venue order after reconnect.
        owner
            .journal
            .observe_private(PrivateTradeBatch {
                session: UUID4::new(),
                ordinal: 1,
                stream_id: "delivery".into(),
                account: order.account().into(),
                venue_order_id: "external".into(),
                instrument_uid: order.uid().into(),
                side,
                created_at: 16.into(),
                received_at: 17.into(),
                trades: vec![PrivateTrade {
                    trade_id: "unknown".into(),
                    quantity: order.native_units(1).unwrap(),
                    quote_nanos: 1_002_500_000,
                    execution_at: 16.into(),
                }],
            })
            .unwrap();
        drop(owner);

        let owner = reopen_working(&path, true, strategy, 1);
        let opening = owner.journal.rest_spot_baseline().unwrap();
        assert!(
            owner
                .verify_delivery_ledger(opening, &[verified])
                .unwrap_err()
                .to_string()
                .contains("unresolved private trade inventory")
        );
    }

    #[rstest::rstest]
    #[case(TimeInForce::Ioc, "TIME_IN_FORCE_FILL_AND_KILL")]
    #[case(TimeInForce::Fok, "TIME_IN_FORCE_FILL_OR_KILL")]
    fn production_immediate_limit_requires_consent_and_recovers_without_it(
        #[case] tif: TimeInForce,
        #[case] wire: &str,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
        #[values(false, true)] fund: bool,
        #[values(false, true)] released: bool,
    ) {
        use nautilus_model::{
            enums::OrderType,
            identifiers::ClientId,
            orders::{Order, builder::OrderTestBuilder},
            types::{Price, Quantity},
        };
        use serde_json::json;

        use crate::{
            accounts::Holding,
            orders::tests::fixture,
            production_risk,
            provider::InstrumentFamily,
            recovery::tests::{reopen_working, working_account, working_journal},
            risk::OrderFunding,
        };

        let (mut verified, terms) = fixture();
        if fund {
            verified.manifest.family = InstrumentFamily::Fund;
        }
        let account = working_account(true);
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(side)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .time_in_force(tif)
            .build();
        let strategy = native.strategy_id();
        let cmd = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            Some(ClientId::from("TBANK")),
            None,
            UUID4::new(),
            10.into(),
        );
        let mut order =
            PreparedOrder::from_command("account", &cmd, &verified, &terms, 11.into(), 10).unwrap();
        let id = order.request_id();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ioc.jsonl");
        drop(working_journal(&path, true));
        let mut owner = reopen_working(&path, true, strategy, 1);
        assert!(owner.journal.admit_submit(order.clone()).is_err());
        let release_id = released.then(UUID4::new);
        let event = order.initial_submission_event(&cmd, account, release_id, 12.into());
        if released {
            assert_eq!(event.causation_id, release_id);
            let mut foreign = order.clone();
            foreign.submission_event(&cmd, working_account(false), release_id, 12.into());
            assert!(owner.journal.admit_submit(foreign).is_err());
        }
        let body = order.request_body().unwrap();
        assert_eq!(body["timeInForce"], wire);
        assert_eq!(body["confirmMarginTrade"], false);
        let (_, mut snapshot, at) = production_risk::tests::setup();
        snapshot
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos = 5_000_000_000_000;
        snapshot.reported_cash_exposure_rub_nanos = Some(0);
        let preview = ProductionOrderPreview {
            lots: 2,
            max_lots: 2,
            funding: OrderFunding::OwnFunds,
            principal: Money::from("2005 RUB"),
            accrued_interest: None,
            commission: Money::from("1 RUB"),
            estimated_cash_movement: Money::from("2006 RUB"),
        };
        let budget = PurchaseBudget {
            proposed: PurchaseCost::new(&order, &preview).unwrap(),
            peers: vec![],
            sale_fees: HashMap::new(),
        };
        let check = |owner: &SandboxOrderClient, snapshot: &crate::accounts::AccountObservation| {
            owner.check_production_risk(
                strategy,
                &order,
                snapshot,
                at,
                2,
                (side == OrderSide::Buy).then_some(&budget),
            )
        };
        assert!(check(&owner, &snapshot).is_err());
        owner.risk.as_mut().unwrap().allow_immediate_limits = true;
        if side == OrderSide::Sell {
            assert!(check(&owner, &snapshot).is_err());
            snapshot.holdings.push(Holding {
                instrument: terms.instrument,
                uid: "uid".into(),
                position_uid: "pos".into(),
                terms_id: "terms".into(),
                quantity: 20,
                unblocked: 20,
                blocked: 0,
            });
        } else {
            assert!(
                owner
                    .check_production_risk(strategy, &order, &snapshot, at, 2, None)
                    .is_err()
            );
        }
        check(&owner, &snapshot).unwrap();
        owner.risk.as_mut().unwrap().max_order_value_rub_nanos = Some(2_004_999_999_999);
        assert!(check(&owner, &snapshot).is_err());
        owner.risk.as_mut().unwrap().max_order_value_rub_nanos = Some(2_005_000_000_000);
        check(&owner, &snapshot).unwrap();
        owner.risk.as_mut().unwrap().max_order_value_rub_nanos = None;
        owner.journal.admit_submit(order.clone()).unwrap();
        assert!(check(&owner, &snapshot).is_err());
        let mut raw = json!({
            "orderId":"venue", "orderRequestId":id.to_string(), "instrumentUid":order.uid(),
            "direction":body["direction"], "orderType":"ORDER_TYPE_LIMIT",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_CANCELLED",
            "lotsRequested":"2", "lotsExecuted":"0", "timeInForce":"TIME_IN_FORCE_DAY",
            "orderDate":"1970-01-01T00:00:00.000000013Z",
            "initialSecurityPrice":{"currency":"rub","units":"100","nano":250_000_000}
        });
        assert!(
            owner
                .record_order_state(id, raw.clone(), 15.into())
                .is_err()
        );
        raw["timeInForce"] = json!(wire);
        let mut wrong = raw.clone();
        wrong["initialSecurityPrice"]["nano"] = json!(250_000_001);
        assert!(owner.record_order_state(id, wrong, 15.into()).is_err());
        assert!(owner.journal.latest(id).is_none());
        let mut partial = raw.clone();
        partial["lotsExecuted"] = json!("1");
        assert_eq!(
            BrokerOrderObservation::decode(&order, partial, 15.into()).is_ok(),
            tif == TimeInForce::Ioc
        );

        if fund {
            raw.as_object_mut().unwrap().remove("timeInForce");
        }
        owner.record_order_state(id, raw, 15.into()).unwrap();
        let ack = crate::private_stream::PrivateOrderState {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "orders".into(),
            account: "account".into(),
            venue_order_id: "venue".into(),
            request_id: Some(id.to_string()),
            instrument_uid: order.uid().into(),
            side,
            status: crate::orders::BrokerOrderStatus::New,
            order_type: 1,
            time_in_force: if tif == TimeInForce::Ioc { 2 } else { 3 },
            lot_size: 10,
            requested: 2,
            executed: 0,
            left: 2,
            cancelled: 0,
            created_at: Some(12.into()),
            completion_at: None,
            received_at: 14.into(),
            trades: vec![],
            provisional: false,
        };
        let mut invalid = ack.clone();
        invalid.time_in_force = 1;
        assert!(owner.journal.observe_private_state(invalid).is_err());

        if fund {
            let mut late = ack;
            late.received_at = 16.into();
            assert!(owner.journal.observe_private_state(late).is_err());
            drop(owner);
            owner = reopen_working(&path, true, strategy, 1);
            let mut first = owner.journal.latest(id).unwrap().clone();
            first.observed_at = 17.into();
            let mut second = first.clone();
            assert!(
                owner
                    .journal
                    .retain_rechecked_immediate_cancellation([first.clone(), second.clone()])
                    .is_err()
            );
            second.observed_at = 18.into();
            let mut changed = second.clone();
            changed.order_date = Some(14.into());
            assert!(
                owner
                    .journal
                    .retain_rechecked_immediate_cancellation([first.clone(), changed])
                    .is_err()
            );
            assert!(owner.journal.require_consistent_executions().is_err());
            owner
                .journal
                .retain_rechecked_immediate_cancellation([first, second])
                .unwrap();
        } else {
            owner.journal.observe_private_state(ack).unwrap();
        }
        assert!(owner.journal.private_state("venue").is_none());
        drop(owner);
        let owner = reopen_working(&path, true, strategy, 1);
        assert!(!owner.risk.as_ref().unwrap().allow_immediate_limits);
        let report = crate::reports::order_report(
            account,
            owner.journal.order(id).unwrap(),
            owner.journal.latest(id).unwrap(),
        )
        .unwrap();
        assert_eq!(report.time_in_force, tif);
        if released {
            assert_eq!(
                owner.retained_release_submission(&report).unwrap(),
                Some(event)
            );
            let mut altered = report;
            altered.time_in_force = TimeInForce::Day;
            assert!(owner.retained_release_submission(&altered).is_err());
        } else {
            assert_eq!(
                crate::recovery::retained_submission(&owner.journal, &native, &report).unwrap(),
                Some(event)
            );
        }
    }

    #[rstest::rstest]
    fn production_cash_list_reduction_requires_scope_and_current_member(
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    ) {
        use nautilus_model::{
            events::OrderEventAny,
            identifiers::ClientId,
            orders::{Order, stubs::TestOrderEventStubs},
            types::Quantity,
        };

        use crate::{
            order_list,
            orders::{BrokerOrderStatus, tests::fixture},
            recovery::tests::{reopen_with_limits, working_account, working_journal},
        };

        let (verified, terms) = fixture();
        let client = ClientId::from("TBANK");
        let account = working_account(true);
        let (cache, cmd) = order_list::tests::cash_limits(client, terms.instrument, side);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        drop(working_journal(&path, true));
        let mut owner = reopen_with_limits(&path, true, cmd.strategy_id, 3, 2, 40);
        owner.risk.as_mut().unwrap().allow_order_lists = true;
        let legs = order_list::cash_commands(&cache, &owner, client, cmd.trader_id, &cmd).unwrap();
        let leg = &legs[0];
        let mut wire = leg.clone();
        wire.order_init.order_list_id = None;
        let mut original =
            PreparedOrder::from_command("account", &wire, &verified, &terms, 11.into(), 5).unwrap();
        let submitted = original.submission_event(leg, account, None, 12.into());
        let mut order = cache.try_order_owned(&leg.client_order_id).unwrap();
        order.apply(OrderEventAny::Submitted(submitted)).unwrap();
        order
            .apply(TestOrderEventStubs::accepted(
                &order,
                account,
                VenueOrderId::from("V1"),
            ))
            .unwrap();
        owner.journal.admit_submit(original.clone()).unwrap();
        owner
            .journal
            .observe(BrokerOrderObservation {
                request_id: original.request_id(),
                venue_order_id: "V1".into(),
                status: BrokerOrderStatus::New,
                lots_requested: 2,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 14.into(),
                order_date: Some(13.into()),
            })
            .unwrap();
        let prepare = |units| {
            let change = ModifyOrder::new(
                cmd.trader_id,
                Some(client),
                cmd.strategy_id,
                cmd.instrument_id,
                leg.client_order_id,
                order.venue_order_id(),
                Some(Quantity::from(units)),
                None,
                None,
                UUID4::new(),
                14.into(),
                None,
                None,
                None,
            );
            original.prepare_replacement(&change, &order, &verified, &terms, 15.into(), 5)
        };
        assert!(prepare(30).is_err());
        assert!(prepare(15).is_err());
        let revised = prepare(10).unwrap();
        assert_eq!(revised.native_price(), original.native_price());
        owner.risk.as_mut().unwrap().allow_order_lists = false;
        assert!(owner.list_reduction(&original, &revised, &order).is_err());
        owner.risk.as_mut().unwrap().allow_order_lists = true;
        assert_eq!(
            owner.list_reduction(&original, &revised, &order).unwrap(),
            Some((order.order_list_id().unwrap(), order.init_id()))
        );
        order.set_order_list_id(OrderListId::from("OTHER"));
        assert!(owner.list_reduction(&original, &revised, &order).is_err());
    }

    #[rstest::rstest]
    fn cash_list_shared_reference_checks_each_limit(
        #[values(false, true)] production: bool,
        #[values(false, true)] fund: bool,
    ) {
        use nautilus_model::{identifiers::ClientId, types::Price};

        use crate::{
            order_list,
            orders::tests::fixture,
            provider::InstrumentFamily,
            recovery::tests::{reopen_with_limits, working_journal},
        };

        let (mut verified, terms) = fixture();
        if fund {
            verified.manifest.family = InstrumentFamily::Fund;
        }
        let client = ClientId::from("TBANK");
        let (cache, list) = order_list::tests::cash_pair(client, terms.instrument);
        let mut legs = order_list::list_commands(
            &cache,
            Environment::Sandbox,
            client,
            list.trader_id,
            terms.instrument,
            &list,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        drop(working_journal(&path, production));
        let owner = reopen_with_limits(&path, production, list.strategy_id, 3, 2, 40);
        let book = TermsBook::new(vec![terms]).unwrap();
        let prepare = |cmd: &SubmitOrder, reference: &crate::provider::VerifiedInstrument| {
            owner.cash_order_from_reference(
                cmd,
                cmd.ts_init,
                reference,
                &book,
                30_000_000_000,
                &HashSet::new(),
            )
        };

        for leg in &mut legs {
            leg.order_init.order_list_id = None;
        }
        legs[1].order_init.price = Some(Price::from("100.26"));
        assert!(prepare(&legs[1], &verified).is_err());
        verified.observed_at = now();
        let first = prepare(&legs[0], &verified).unwrap();
        let second = prepare(&legs[1], &verified).unwrap();
        assert_ne!(first.cash_limit().unwrap(), second.cash_limit().unwrap());
        assert_eq!(second.request_id(), legs[1].command_id);
        legs[1].order_init.price = Some(Price::from("100.261"));
        assert!(prepare(&legs[1], &verified).is_err());
        legs[1].instrument_id = "OTHER.MOEX".parse().unwrap();
        legs[1].order_init.instrument_id = legs[1].instrument_id;
        legs[1].order_init.price = legs[0].order_init.price;
        assert!(prepare(&legs[1], &verified).is_err());
    }

    #[rstest::rstest]
    fn production_mixed_cash_lists_count_pending_limits_per_listing() {
        use crate::recovery::tests::{reopen_with_limits, working_journal, working_pair_on};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        let mut journal = working_journal(&path, true);
        let _pair = working_pair_on(&mut journal, true, true);
        drop(journal);
        let strategy = StrategyId::from("CASH-001");
        let mut owner = reopen_with_limits(&path, true, strategy, 4, 2, 60);
        let risk = owner.risk.as_mut().unwrap();
        risk.allow_order_lists = true;
        risk.allow_mixed_cash_lists = true;
        let check = |owner: &SandboxOrderClient, ids: [&str; 2]| {
            owner.verify_cash_list_members(strategy, ids.into_iter().map(InstrumentId::from))
        };
        check(&owner, ["SECOND.MOEX", "NEXT.MOEX"]).unwrap();
        assert!(check(&owner, ["TEST.MOEX", "SECOND.MOEX"]).is_err());
        assert!(check(&owner, ["SECOND.MOEX", "TEST.MOEX"]).is_err());
        owner
            .risk
            .as_mut()
            .unwrap()
            .max_working_orders_per_instrument = 3;
        check(&owner, ["SECOND.MOEX", "TEST.MOEX"]).unwrap();
        owner.risk.as_mut().unwrap().max_working_orders = 3;
        assert!(check(&owner, ["SECOND.MOEX", "NEXT.MOEX"]).is_err());
    }

    #[rstest::rstest]
    fn production_mixed_cash_list_checks_every_remaining_leg(
        #[values(1, 2)] per_instrument: usize,
        #[values(OrderSide::Buy, OrderSide::Sell)] first_side: OrderSide,
        #[values(OrderSide::Buy, OrderSide::Sell)] second_side: OrderSide,
    ) {
        use nautilus_model::{financial::ExactMoney, identifiers::ClientId};

        use crate::{
            accounts::{AccountObservation, Holding},
            order_list,
            orders::tests::fixture,
            production_risk,
            provider::InstrumentFamily,
            recovery::tests::{reopen_with_limits, working_account, working_journal},
            risk::OrderFunding,
        };

        let (mut first, terms) = fixture();
        let (mut fund, mut dated) = fixture();
        let (_, mut snapshot, at) = production_risk::tests::setup();
        first.observed_at = at;
        fund.observed_at = at;
        let other = InstrumentId::from("SECOND.MOEX");
        fund.manifest.mapping.instrument = other;
        fund.manifest.mapping.uid = "second".into();
        fund.manifest.position_uid = "second-position".into();
        fund.manifest.family = InstrumentFamily::Fund;
        fund.manifest.mapping.lot_size = 5;
        dated.instrument = other;
        dated.id = "fund".into();
        dated.money.lot_size = rust_decimal::Decimal::from(5);
        fund.terms_id = dated.id.clone();
        let client = ClientId::from("TBANK");
        let (cache, cmd) = order_list::tests::cash_members(
            client,
            [(terms.instrument, first_side), (other, second_side)],
        );
        let strategy = cmd.strategy_id;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        drop(working_journal(&path, true));
        let mut owner = reopen_with_limits(&path, true, strategy, 2, per_instrument, 20);
        let commands = |owner: &SandboxOrderClient| {
            order_list::cash_commands(&cache, owner, client, cmd.trader_id, &cmd)
        };
        owner.risk.as_mut().unwrap().allow_order_lists = true;
        assert!(commands(&owner).is_err());
        owner.risk.as_mut().unwrap().allow_mixed_cash_lists = true;
        assert_eq!(
            owner
                .verify_cash_list_scope(terms.instrument, strategy, 2)
                .is_ok(),
            per_instrument == 2
        );
        let limit = owner
            .risk
            .as_mut()
            .unwrap()
            .profile
            .limits
            .remove(&other)
            .unwrap();
        assert!(commands(&owner).is_err());
        owner
            .risk
            .as_mut()
            .unwrap()
            .profile
            .limits
            .insert(other, limit);
        let legs: Vec<_> = commands(&owner)
            .unwrap()
            .into_iter()
            .map(Arc::new)
            .collect();
        let rub = |amount_nanos| ExactMoney {
            currency: Currency::RUB(),
            amount_nanos,
        };
        snapshot.money.push(rub(5_000_000_000_000));
        snapshot.reported_cash_exposure_rub_nanos = Some(0);
        snapshot.reported_portfolio_value = Some(rub(5_000_000_000_000));
        let mut budget = CashListBudget::default();
        let mut prepared = Vec::new();

        for (leg, (item, contract)) in legs.iter().zip([(first, terms), (fund, dated)]) {
            let mut wire = leg.as_ref().clone();
            wire.order_init.order_list_id = None;
            let order =
                PreparedOrder::from_command("account", &wire, &item, &contract, at, 1).unwrap();
            let sell = order.side() == OrderSide::Sell;

            if sell {
                snapshot.holdings.push(Holding {
                    instrument: contract.instrument,
                    uid: item.manifest.mapping.uid,
                    position_uid: item.manifest.position_uid,
                    terms_id: contract.id,
                    quantity: 20,
                    unblocked: 20,
                    blocked: 0,
                });
            }
            budget
                .record_estimate(
                    &order,
                    &ProductionOrderPreview {
                        funding: OrderFunding::OwnFunds,
                        lots: order.lots(),
                        max_lots: order.lots(),
                        principal: Money::from("2005 RUB"),
                        accrued_interest: None,
                        commission: Money::from("1 RUB"),
                        estimated_cash_movement: Money::from(if sell {
                            "2004 RUB"
                        } else {
                            "2006 RUB"
                        }),
                    },
                )
                .unwrap();
            prepared.push(order);
        }
        let mut head = prepared.remove(0);
        head.initial_submission_event(&legs[0], working_account(true), None, at);
        order_list::retain_tail(&mut head, &legs[1..]);
        budget.tail = prepared;
        let check =
            |owner: &SandboxOrderClient, snapshot: &AccountObservation, budget: &CashListBudget| {
                owner.check_production_list(strategy, &head, snapshot, at, 1, budget)
            };
        check(&owner, &snapshot, &budget).unwrap();
        owner.risk.as_mut().unwrap().max_order_value_rub_nanos = Some(2_004_999_999_999);
        assert!(check(&owner, &snapshot, &budget).is_err());
        owner.risk.as_mut().unwrap().max_order_value_rub_nanos = Some(2_005_000_000_000);
        check(&owner, &snapshot, &budget).unwrap();
        owner.risk.as_mut().unwrap().max_order_value_rub_nanos = None;
        let mut short = snapshot.clone();
        short.reported_portfolio_value = Some(rub(4_997_000_000_000));
        assert!(check(&owner, &short, &budget).is_err());
        let mut stale = owner.risk.clone().unwrap();
        stale.profile.day_start_secs += 86400;
        let original = owner.risk.replace(stale);
        assert!(check(&owner, &snapshot, &budget).is_err());
        owner.risk = original;
        owner
            .risk
            .as_mut()
            .unwrap()
            .profile
            .limits
            .get_mut(&other)
            .unwrap()
            .max_order_units = 19;
        assert!(check(&owner, &snapshot, &budget).is_err());
        owner
            .risk
            .as_mut()
            .unwrap()
            .profile
            .limits
            .get_mut(&other)
            .unwrap()
            .max_order_units = 20;

        if let Some(position) = snapshot.holdings.last_mut() {
            position.unblocked -= 1;
            position.blocked += 1;
            assert!(check(&owner, &snapshot, &budget).is_err());
            let position = snapshot.holdings.last_mut().unwrap();
            position.unblocked += 1;
            position.blocked -= 1;
        }

        if !budget.purchases.is_empty() {
            let gross = if budget.purchases.len() == 2 {
                0
            } else {
                2_005_000_000_000
            };
            snapshot.reported_cash_exposure_rub_nanos = Some(gross + 1);
            assert!(check(&owner, &snapshot, &budget).is_err());
            snapshot.reported_cash_exposure_rub_nanos = Some(gross);
            let request = *budget.purchases.keys().next().unwrap();
            let quote = budget.purchases.remove(&request).unwrap();
            assert!(check(&owner, &snapshot, &budget).is_err());
            budget.purchases.insert(request, quote);
        }
        check(&owner, &snapshot, &budget).unwrap();
        owner.journal.admit_submit(head.clone()).unwrap();
        assert!(commands(&owner).is_err());
        assert!(check(&owner, &snapshot, &budget).is_err());
    }

    #[rstest::rstest]
    fn production_working_cash_rechecks_other_listing_after_restart(
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
        #[values(false, true)] fund: bool,
    ) {
        use nautilus_model::{financial::ExactMoney, identifiers::ClientOrderId};
        use rust_decimal::Decimal;

        use crate::{
            accounts::Holding,
            orders::{
                BrokerOrderStatus,
                tests::{fixture, prepared},
            },
            production_risk,
            provider::InstrumentFamily,
            recovery::tests::{reopen_with_limits, working_journal},
            risk::OrderFunding,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("working.jsonl");
        let mut journal = working_journal(&path, true);
        let mut budget = CashListBudget::default();
        let (mut verified, mut terms) = fixture();
        terms.instrument = InstrumentId::from("SECOND.MOEX");
        verified.manifest.mapping.instrument = terms.instrument;
        verified.manifest.mapping.uid = "second-uid".into();
        verified.manifest.ticker = "SECOND".into();
        verified.manifest.position_uid = "second-pos".into();
        if fund {
            verified.manifest.family = InstrumentFamily::Fund;
        }
        let order = prepared();
        let mut quote = ProductionOrderPreview {
            lots: 2,
            max_lots: 2,
            funding: OrderFunding::OwnFunds,
            principal: Money::from("2005 RUB"),
            accrued_interest: None,
            commission: Money::from("1 RUB"),
            estimated_cash_movement: Money::from("2006 RUB"),
        };
        budget.reserve_working_order(&order, &quote, true).unwrap();
        if side == OrderSide::Sell {
            quote.estimated_cash_movement = Money::from("2004 RUB");
        }

        for index in 0..2 {
            let request = UUID4::new();
            let peer = PreparedOrder::prepare(
                "account",
                request,
                ClientOrderId::from(format!("peer-{index}").as_str()),
                &verified,
                &terms,
                side,
                OrderInstruction::LimitDay,
                Decimal::from(20),
                Some(Decimal::new(10025, 2)),
                11.into(),
                5,
            )
            .unwrap();
            budget.reserve_working_order(&peer, &quote, false).unwrap();
            if index == 0 {
                journal.admit_submit(peer).unwrap();
            } else {
                journal.admit_production_peer(peer).unwrap();
            }
            journal
                .observe(BrokerOrderObservation {
                    request_id: request,
                    venue_order_id: format!("V{index}"),
                    status: BrokerOrderStatus::New,
                    lots_requested: 2,
                    lots_executed: 0,
                    actual_commission: None,
                    stages: vec![],
                    observed_at: 13.into(),
                    order_date: Some(12.into()),
                })
                .unwrap();
        }
        drop(journal);
        assert!(budget.verify(Money::from("2007.99 RUB"), 0).is_err());
        budget.verify(Money::from("2008 RUB"), 0).unwrap();
        let mut costs = budget.purchase_budget(&order).unwrap();
        let (profile, mut snapshot, at) = production_risk::tests::setup();
        let strategy = profile.strategy_id;
        let mut owner = reopen_with_limits(&path, true, strategy, 3, 2, 40);
        let rub = |amount_nanos| ExactMoney {
            currency: Currency::RUB(),
            amount_nanos,
        };
        snapshot.money.push(rub(2_008_000_000_000));
        snapshot.reported_cash_exposure_rub_nanos = Some(0);
        snapshot.reported_portfolio_value = Some(rub(4_998_000_000_001));
        if side == OrderSide::Sell {
            snapshot.holdings.push(Holding {
                instrument: terms.instrument,
                uid: verified.manifest.mapping.uid,
                position_uid: verified.manifest.position_uid,
                terms_id: terms.id,
                quantity: 40,
                unblocked: 0,
                blocked: 40,
            });
        } else {
            snapshot.blocked_money.push(rub(4_010_000_000_000));
            owner
                .risk
                .as_mut()
                .unwrap()
                .exposure
                .as_mut()
                .unwrap()
                .max_gross_exposure_rub_nanos = 6_015_000_000_000;
        }
        let check = |owner: &SandboxOrderClient,
                     snapshot: &crate::accounts::AccountObservation,
                     costs: &PurchaseBudget| {
            owner.check_production_risk(strategy, &order, snapshot, at, 1, Some(costs))
        };
        check(&owner, &snapshot, &costs).unwrap();
        snapshot.reported_portfolio_value = Some(rub(4_998_000_000_000));
        assert_eq!(
            check(&owner, &snapshot, &costs).unwrap_err().to_string(),
            "production daily equity floor reached or invalid"
        );
        snapshot.reported_portfolio_value = Some(rub(4_998_000_000_001));
        if side == OrderSide::Sell {
            snapshot.holdings[0].quantity = 39;
            snapshot.holdings[0].blocked = 39;
            assert_eq!(
                check(&owner, &snapshot, &costs).unwrap_err().to_string(),
                "short sale outside cash profile"
            );
            snapshot.holdings[0].quantity = 40;
            snapshot.holdings[0].blocked = 40;
            let id = *costs.sale_fees.keys().next().unwrap();
            let fee = costs.sale_fees.remove(&id).unwrap();
            assert!(check(&owner, &snapshot, &costs).is_err());
            costs.sale_fees.insert(UUID4::new(), fee);
            assert!(check(&owner, &snapshot, &costs).is_err());
        } else {
            owner
                .risk
                .as_mut()
                .unwrap()
                .profile
                .limits
                .get_mut(&terms.instrument)
                .unwrap()
                .max_position_units = 39;
            assert_eq!(
                check(&owner, &snapshot, &costs).unwrap_err().to_string(),
                "production position limit exceeded"
            );
        }
    }

    #[rstest::rstest]
    fn production_cash_list_reserves_all_remaining_requests(
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
        #[values(false, true)] fund: bool,
    ) {
        use nautilus_model::{financial::ExactMoney, identifiers::ClientId};

        use crate::{
            accounts::{AccountObservation, Holding},
            order_list,
            orders::tests::fixture,
            production_risk,
            provider::InstrumentFamily,
            recovery::tests::{reopen_with_limits, working_account, working_journal},
            risk::OrderFunding,
        };

        let (mut verified, terms) = fixture();
        let (_, mut snapshot, at) = production_risk::tests::setup();
        verified.observed_at = at;
        if fund {
            verified.manifest.family = InstrumentFamily::Fund;
        }
        let client = ClientId::from("TBANK");
        let account = working_account(true);
        let (cache, cmd) = order_list::tests::cash_limits(client, terms.instrument, side);
        let strategy = cmd.strategy_id;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        drop(working_journal(&path, true));
        let mut owner = reopen_with_limits(&path, true, strategy, 3, 2, 40);
        let commands = |owner: &SandboxOrderClient| {
            order_list::cash_commands(&cache, owner, client, cmd.trader_id, &cmd)
        };
        assert!(commands(&owner).is_err());
        owner.risk.as_mut().unwrap().allow_order_lists = true;
        let legs: Vec<_> = commands(&owner)
            .unwrap()
            .into_iter()
            .map(Arc::new)
            .collect();
        assert!(
            owner
                .verify_cash_list_scope(terms.instrument, strategy, 3)
                .is_err()
        );
        assert!(
            owner
                .verify_cash_list_scope(terms.instrument, StrategyId::from("OTHER-001"), 2)
                .is_err()
        );
        let mut replacement = CashListBudget::default();
        let mut budget = CashListBudget::default();
        let mut prepared = Vec::new();
        let rub = |amount_nanos| ExactMoney {
            currency: Currency::RUB(),
            amount_nanos,
        };
        snapshot.money.push(rub(5_000_000_000_000));
        snapshot.reported_cash_exposure_rub_nanos = Some(0);
        snapshot.reported_portfolio_value = Some(rub(5_000_000_000_000));

        if side == OrderSide::Sell {
            snapshot.holdings.push(Holding {
                instrument: terms.instrument,
                uid: "uid".into(),
                position_uid: "pos".into(),
                terms_id: "terms".into(),
                quantity: 40,
                unblocked: 40,
                blocked: 0,
            });
        }

        for leg in &legs {
            let mut wire = leg.as_ref().clone();
            wire.order_init.order_list_id = None;
            let order =
                PreparedOrder::from_command("account", &wire, &verified, &terms, at, 1).unwrap();
            let quote = ProductionOrderPreview {
                lots: 2,
                max_lots: 2,
                funding: OrderFunding::OwnFunds,
                principal: Money::from("2005 RUB"),
                accrued_interest: None,
                commission: Money::from("1 RUB"),
                estimated_cash_movement: Money::from(if side == OrderSide::Buy {
                    "2006 RUB"
                } else {
                    "2004 RUB"
                }),
            };
            replacement
                .reserve_working_order(&order, &quote, prepared.is_empty())
                .unwrap();
            budget.record_estimate(&order, &quote).unwrap();
            prepared.push(order);
        }
        let (short, exact) = if side == OrderSide::Buy {
            ("2006.99 RUB", "2007 RUB")
        } else {
            ("1.99 RUB", "2 RUB")
        };
        assert!(replacement.verify(Money::from(short), 0).is_err());
        replacement.verify(Money::from(exact), 0).unwrap();
        assert_eq!(replacement.fees, 2_000_000_000);
        assert_eq!(
            replacement.purchases.len(),
            if side == OrderSide::Buy { 2 } else { 0 }
        );
        let mut first = prepared.remove(0);
        first.initial_submission_event(&legs[0], account, None, at);
        order_list::retain_tail(&mut first, &legs[1..]);
        first.validate().unwrap();
        budget.tail = prepared;
        let check =
            |owner: &SandboxOrderClient, snapshot: &AccountObservation, budget: &CashListBudget| {
                owner.check_production_list(strategy, &first, snapshot, at, 1, budget)
            };
        check(&owner, &snapshot, &budget).unwrap();
        let tail = budget.tail.pop().unwrap();
        assert!(check(&owner, &snapshot, &budget).is_err());
        budget.tail.push(tail);
        snapshot.reported_portfolio_value = Some(rub(4_997_000_000_000));
        assert!(check(&owner, &snapshot, &budget).is_err());
        snapshot.reported_portfolio_value = Some(rub(5_000_000_000_000));

        if side == OrderSide::Buy {
            snapshot.reported_cash_exposure_rub_nanos = Some(1);
            assert!(check(&owner, &snapshot, &budget).is_err());
            snapshot.reported_cash_exposure_rub_nanos = Some(0);
            snapshot.money[0] = rub(4_011_999_999_999);
            assert!(check(&owner, &snapshot, &budget).is_err());
            snapshot.money[0] = rub(5_000_000_000_000);
            let limit = owner
                .risk
                .as_mut()
                .unwrap()
                .profile
                .limits
                .get_mut(&terms.instrument)
                .unwrap();
            limit.max_position_units = 39;
            assert!(check(&owner, &snapshot, &budget).is_err());
            owner
                .risk
                .as_mut()
                .unwrap()
                .profile
                .limits
                .get_mut(&terms.instrument)
                .unwrap()
                .max_position_units = 40;
            let next = legs[1].command_id;
            let quote = budget.purchases.remove(&next).unwrap();
            assert!(check(&owner, &snapshot, &budget).is_err());
            budget.purchases.insert(next, quote);
        } else {
            snapshot.holdings[0].quantity = 39;
            assert!(check(&owner, &snapshot, &budget).is_err());
            snapshot.holdings[0].quantity = 40;
        }
        check(&owner, &snapshot, &budget).unwrap();
        // A deposit must not mask a loss once both order fees are reserved.
        // Confirm this through the same admission path after journal recovery.
        let funded_path = dir.path().join("funded.jsonl");
        let mut funded = working_journal(&funded_path, true);
        let mut history = funded.rest_spot_baseline().unwrap().clone();
        history.as_of = at;
        history.cash_nanos += 3_000_000_000;
        history.transfers = Some(vec![crate::history_recovery::CashTransferPosting {
            operation_id: "funding".into(),
            at,
            amount_nanos: 3_000_000_000,
        }]);
        funded.retain_rest_spot_baseline(history).unwrap();
        drop(funded);
        let mut reopened = reopen_with_limits(&funded_path, true, strategy, 3, 2, 40);
        reopened.risk.as_mut().unwrap().allow_order_lists = true;
        assert!(check(&reopened, &snapshot, &budget).is_err());
        let mut improved = snapshot.clone();
        improved.reported_portfolio_value = Some(rub(5_000_000_000_001));
        check(&reopened, &improved, &budget).unwrap();
        assert!(reopened.journal.pending().is_empty());
        assert!(owner.journal.pending().is_empty());
        owner.journal.admit_submit(first.clone()).unwrap();
        assert!(check(&owner, &snapshot, &budget).is_err());
        assert!(
            owner
                .verify_cash_list_scope(terms.instrument, strategy, 2)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case(OrderSide::Buy)]
    #[case(OrderSide::Sell)]
    fn cash_preview_shares_wallet_across_equity_and_bond(#[case] side: OrderSide) {
        use rust_decimal::Decimal;

        use crate::{
            accounts::{AccountAccess, Holding},
            orders::tests::{bond_fixture, prepared},
            production_cash::{OrderFunding, ProductionCashAudit},
            production_risk::CashExposureLimits,
        };

        let equity = prepared();
        let (mut issue, mut terms) = bond_fixture();
        terms.instrument = InstrumentId::from("BOND.MOEX");
        issue.manifest.mapping.instrument = terms.instrument;
        issue.manifest.mapping.uid = "bond".into();
        issue.manifest.position_uid = "bond-pos".into();
        let bond = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("bond"),
            &issue,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::ONE,
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap()
        .with_production_bond_nominal(Decimal::from(1000))
        .unwrap();
        let buy = side == OrderSide::Buy;
        let mut estimates = [
            (
                equity,
                ProductionOrderPreview {
                    funding: OrderFunding::OwnFunds,
                    lots: 2,
                    max_lots: 2,
                    principal: Money::from("2005 RUB"),
                    accrued_interest: None,
                    commission: Money::from("1 RUB"),
                    estimated_cash_movement: Money::from("2006 RUB"),
                },
            ),
            (
                bond,
                ProductionOrderPreview {
                    funding: OrderFunding::OwnFunds,
                    lots: 1,
                    max_lots: 1,
                    principal: Money::from("1000 RUB"),
                    accrued_interest: Some(Money::from("2 RUB")),
                    commission: Money::from("0.50 RUB"),
                    estimated_cash_movement: Money::from(if buy {
                        "1002.50 RUB"
                    } else {
                        "1001.50 RUB"
                    }),
                },
            ),
        ];
        let (_, mut inventory, _) = crate::production_risk::tests::setup();
        inventory.reported_cash_exposure_rub_nanos = Some(1_000_000_000_000);
        inventory.bond_exposure_adjustment = Some(2_000_000_000);
        inventory.holdings.push(Holding {
            instrument: terms.instrument,
            uid: "bond".into(),
            position_uid: "bond-pos".into(),
            terms_id: terms.id,
            unblocked: 1,
            blocked: 0,
            quantity: 1,
        });
        let access = AccountAccess {
            account: "account".into(),
            full_access: true,
            opened_at: None,
            window: inventory.positions_window,
        };
        let balance = |value: &str| {
            let free = Money::from_str_exact(value).unwrap();
            AccountBalance::new_checked(free, Money::zero(Currency::RUB()), free).unwrap()
        };
        let mut cut = ProductionCashAudit {
            access,
            inventory,
            balance: balance(if buy { "3008.50 RUB" } else { "2006.50 RUB" }),
        };
        let mut before = cut.inventory.clone();
        let limits = CashExposureLimits {
            max_purchase_rub_nanos: 2_006_000_000_000,
            max_gross_exposure_rub_nanos: if buy {
                4_009_000_000_000
            } else {
                3_007_000_000_000
            },
        };
        let check = |before: &crate::accounts::AccountObservation,
                     cut: &ProductionCashAudit,
                     estimates: &[_],
                     caps| {
            CashListBudget::verify_previews(before, cut, estimates, Some(caps))
        };
        check(&before, &cut, &estimates, limits).unwrap();
        estimates.reverse();
        check(&before, &cut, &estimates, limits).unwrap();
        let mut tight = limits;
        tight.max_purchase_rub_nanos -= 1;
        assert!(check(&before, &cut, &estimates, tight).is_err());
        tight = limits;
        tight.max_gross_exposure_rub_nanos -= 1;
        assert!(check(&before, &cut, &estimates, tight).is_err());
        before.bond_exposure_adjustment = Some(2_000_000_001);
        assert!(check(&before, &cut, &estimates, limits).is_err());
        before = cut.inventory.clone();
        cut.inventory.bond_exposure_adjustment = None;
        assert!(check(&before, &cut, &estimates, limits).is_err());
        cut.inventory = before.clone();
        cut.balance = balance(if buy { "3008.49 RUB" } else { "2006.49 RUB" });
        assert!(check(&before, &cut, &estimates, limits).is_err());
        cut.balance = balance("5000 RUB");
        estimates[0].1.max_lots = 0;
        assert!(check(&before, &cut, &estimates, limits).is_err());
        estimates[0].1.max_lots = 1;

        if !buy {
            cut.inventory.holdings.clear();
            assert!(check(&before, &cut, &estimates, limits).is_err());
        }
    }

    #[rstest::rstest]
    fn cash_preview_applies_verified_transfers_position_limits_and_commission() {
        use crate::{
            production_cash::{OrderFunding, ProductionCashAudit},
            production_risk::tests::daily_audit,
        };

        let (mut profile, mut history) = daily_audit();
        let at = history.window.received_at;
        let free = Money::from("2006 RUB");
        history.account.balance =
            AccountBalance::new_checked(free, Money::zero(Currency::RUB()), free).unwrap();
        history.account.access.full_access = true;
        history
            .account
            .inventory
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos = 2_006_000_000_000;
        profile.opening_equity_rub_nanos = 2_006_000_000_000;
        profile.max_daily_loss_rub_nanos = 1_000_000_000;
        let before = history.account.inventory.clone();
        let mut cut = ProductionCashAudit {
            access: history.account.access.clone(),
            inventory: before.clone(),
            balance: history.account.balance,
        };
        let (mut item, terms) = crate::orders::tests::fixture();
        item.observed_at = at;
        let equity = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("profile"),
            &item,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            20.into(),
            Some(rust_decimal::Decimal::new(10025, 2)),
            at,
            5,
        )
        .unwrap();
        let estimates = [(
            equity,
            ProductionOrderPreview {
                funding: OrderFunding::OwnFunds,
                lots: 2,
                max_lots: 2,
                principal: Money::from("2005 RUB"),
                accrued_interest: None,
                commission: Money::from("1 RUB"),
                estimated_cash_movement: Money::from("2006 RUB"),
            },
        )];
        let budget = CashListBudget::verify_previews(&before, &cut, &estimates, None).unwrap();
        let check = |audit: &_, risk: &_, account: &_| {
            budget.check_preview_profile(audit, risk, &before, account, &estimates, 1)
        };
        // The net withdrawal of one nanoruble puts performance just above the floor.
        check(&history, &profile, &cut).unwrap();
        history.transfers[1].amount_nanos += 1;
        assert!(check(&history, &profile, &cut).is_err());
        history.transfers[1].amount_nanos -= 1;
        let id = estimates[0].0.instrument();
        profile.limits.get_mut(&id).unwrap().max_position_units -= 1;
        assert!(check(&history, &profile, &cut).is_err());
        profile.limits.get_mut(&id).unwrap().max_position_units += 1;
        check(&history, &profile, &cut).unwrap();
        cut.access.full_access = false;
        assert!(check(&history, &profile, &cut).is_err());
    }

    #[rstest::rstest]
    fn mixed_cash_list_requires_separate_title_and_shared_fees() {
        use rust_decimal::Decimal;

        use crate::{
            accounts::Holding,
            orders::tests::{fixture, prepared},
        };

        let head = prepared();
        let (mut fund, mut terms) = fixture();
        terms.instrument = InstrumentId::from("SECOND.MOEX");
        fund.manifest.mapping.instrument = terms.instrument;
        fund.manifest.mapping.uid = "fund".into();
        fund.manifest.position_uid = "fund-pos".into();
        fund.manifest.family = crate::provider::InstrumentFamily::Fund;
        let sale = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("sale"),
            &fund,
            &terms,
            OrderSide::Sell,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        let mut budget = CashListBudget::default();
        budget.include(Money::from("2006 RUB"), 0).unwrap();
        budget.include(Money::from("1 RUB"), 0).unwrap();
        budget.tail.push(sale);
        let (_, mut inventory, _) = crate::production_risk::tests::setup();
        let free = Money::from("2007 RUB");
        assert!(budget.verify_inventory(&head, free, &inventory).is_err());
        inventory.holdings.push(Holding {
            instrument: terms.instrument,
            uid: "fund".into(),
            position_uid: "fund-pos".into(),
            terms_id: terms.id,
            unblocked: 19,
            blocked: 1,
            quantity: 20,
        });
        assert!(budget.verify_inventory(&head, free, &inventory).is_err());
        let row = inventory.holdings.last_mut().unwrap();
        row.unblocked = 20;
        row.blocked = 0;
        budget.verify_inventory(&head, free, &inventory).unwrap();
        assert!(
            budget
                .verify_inventory(&head, Money::from("2006.99 RUB"), &inventory)
                .is_err()
        );
        inventory
            .holdings
            .last_mut()
            .unwrap()
            .position_uid
            .push('2');
        assert!(budget.verify_inventory(&head, free, &inventory).is_err());
    }

    #[rstest::rstest]
    fn cash_list_requires_all_fees_and_unblocked_units() {
        let mut budget = CashListBudget::default();
        budget.include(Money::from("0.01 RUB"), 0).unwrap();
        budget.include(Money::from("100.01 RUB"), 0).unwrap();
        budget.include(Money::from("99.99 RUB"), 0).unwrap();
        assert!(budget.verify(Money::from("200 RUB"), 0).is_err());
        budget.verify(Money::from("200.01 RUB"), 0).unwrap();
        assert!(budget.verify(Money::from("200.01 USD"), 0).is_err());
        let mut sale = CashListBudget::default();
        sale.include(Money::from("0.01 RUB"), 10).unwrap();
        sale.include(Money::from("0.02 RUB"), 20).unwrap();
        assert!(sale.verify(Money::from("0.02 RUB"), 30).is_err());
        assert!(sale.verify(Money::from("0.03 RUB"), 29).is_err());
        sale.verify(Money::from("0.03 RUB"), 30).unwrap();
        assert!(sale.include(Money::from("0.01 RUB"), i64::MAX).is_err());
        assert!(sale.include(Money::from("-0.01 RUB"), 0).is_err());
    }

    #[rstest::rstest]
    fn opening_quantities_require_a_complete_unique_cut() {
        let selected = HashSet::from(["one", "two"]);
        let row = |id: &str, qty: i64| serde_json::json!({"id":id,"quantity":qty.to_string()});
        let read = |rows: &[serde_json::Value]| opening_quantities(rows, &selected);
        let first = read(&[row("two", 2), row("one", 1), row("unrelated", 0)]).unwrap();
        assert_eq!(first, read(&[row("one", 1), row("two", 2)]).unwrap());
        assert_ne!(first, read(&[row("one", 1), row("two", 3)]).unwrap());
        assert!(read(&[row("one", 1)]).is_err());
        assert!(read(&[row("one", 1), row("two", 2), row("two", 2)]).is_err());
        assert!(read(&[row("one", 1), row("two", 0)]).is_err());
    }

    #[rstest::rstest]
    fn short_margin_consent_is_exclusive_to_sandbox_futures_entries() {
        use nautilus_model::financial::QuoteConvention;
        use rust_decimal::Decimal;

        use crate::{orders::OrderInstruction, provider::InstrumentFamily};

        let (mut verified, mut terms) = crate::orders::tests::bond_fixture();
        verified.manifest.family = InstrumentFamily::Future;
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::ONE,
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("short.jsonl");
        OrderJournal::create(&path, "account").unwrap();
        let token = || "test-token".to_owned().into();
        let mut owner = SandboxOrderClient::reopen_class(
            &path,
            "account",
            token(),
            1,
            Arc::new(TermsBook::new(vec![terms.clone()]).unwrap()),
        )
        .unwrap();
        let prepare = |side, lots: i64| {
            let mut order = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("short"),
                &verified,
                &terms,
                side,
                OrderInstruction::LimitDay,
                Decimal::from(lots),
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap();
            order.short_strategy = Some(StrategyId::from("SHORT-001"));
            order
        };

        for side in [OrderSide::Buy, OrderSide::Sell] {
            let order = prepare(side, 1);
            let mut body = order.request_body().unwrap();
            assert_eq!(body["confirmMarginTrade"], false);
            owner.apply_short_consent(&order, &mut body).unwrap();
            assert_eq!(body["confirmMarginTrade"], side == OrderSide::Sell);
            let next = prepare(side, 2);
            let mut body = next.replace_body(&order, "venue").unwrap();
            owner.apply_short_consent(&next, &mut body).unwrap();
            assert_eq!(body["confirmMarginTrade"], side == OrderSide::Sell);
        }
        let order = prepare(OrderSide::Sell, 1);
        let mut body = order.request_body().unwrap();
        owner.client = TBankClient::new(Environment::Production, token(), 1).unwrap();
        assert!(owner.apply_short_consent(&order, &mut body).is_err());
        assert_eq!(body["confirmMarginTrade"], false);
        drop(owner);
        let owner = SandboxOrderClient::reopen(&path, "account", token(), 1).unwrap();
        assert!(owner.apply_short_consent(&order, &mut body).is_err());
        assert_eq!(body["confirmMarginTrade"], false);
    }

    #[rstest::rstest]
    fn paired_cash_reads_require_closed_sandbox_inventory(#[values(false, true)] production: bool) {
        use nautilus_model::orders::Order;

        use crate::{
            orders::BrokerOrderStatus,
            recovery::tests::{reopen_working, working_journal, working_pair},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("closed.jsonl");
        let mut journal = working_journal(&path, production);
        let pair = working_pair(&mut journal, true);
        let strategy = pair.snapshots[0].1.strategy_id();
        let requests = journal.requests();
        assert_eq!(requests.len(), 2);
        drop(journal);

        for id in &requests {
            let mut owner = reopen_working(&path, production, strategy, 2);
            assert!(!owner.can_pair_cash_reads(&HashSet::new()));
            let mut closed = owner.journal.latest(*id).unwrap().clone();
            closed.status = BrokerOrderStatus::Cancelled;
            closed.observed_at = 15.into();
            owner.journal.observe(closed).unwrap();
        }

        let owner = reopen_working(&path, production, strategy, 2);
        assert_eq!(owner.can_pair_cash_reads(&HashSet::new()), !production);
        assert!(!owner.can_pair_cash_reads(&HashSet::from([requests[0].to_string()])));
    }

    #[tokio::test]
    async fn class_recovery_refuses_unknown_requests_and_production_transport() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scope.jsonl");
        OrderJournal::create(&path, "account").unwrap();
        let mut owner =
            SandboxOrderClient::reopen(&path, "account", "test-token".to_owned().into(), 1)
                .unwrap();
        assert!(owner.recover_sandbox_orders(&[]).await.unwrap().is_empty());
        let requests = [UUID4::new(), UUID4::new()];
        for ids in [&requests[..1], &requests[..]] {
            let error = owner.recover_sandbox_orders(ids).await.unwrap_err();
            assert!(error.to_string().contains("unknown original request"));
            assert!(owner.journal().requests().is_empty());
        }
        owner.client =
            TBankClient::new(Environment::Production, "test-token".to_owned().into(), 1).unwrap();
        assert!(owner.recover_sandbox_orders(&[]).await.is_err());
    }

    #[rstest::rstest]
    fn cancel_during_execution_conflict_preserves_quarantine(
        #[values(false, true)] production: bool,
        #[values(false, true)] same_order: bool,
    ) {
        use serde_json::json;

        use crate::{
            orders::{BrokerOrderStatus, tests::prepared},
            recovery::tests::{reopen_working, working_journal, working_pair_on},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("conflict.jsonl");
        let mut journal = working_journal(&path, production);
        let scope = journal.production_instrument();
        working_pair_on(&mut journal, true, true);
        let id = journal.request_for_venue("V0").unwrap();
        let active = json!({
            "orderId":"V0", "orderRequestId":id.to_string(), "instrumentUid":"uid",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
            "lotsRequested":"2","lotsExecuted":"1","direction":"ORDER_DIRECTION_BUY",
            "orderType":"ORDER_TYPE_LIMIT","orderDate":"1970-01-01T00:00:00.000000012Z"
        });
        let conflicting = if same_order {
            id
        } else {
            journal.request_for_venue("V1").unwrap()
        };
        let mut conflict = journal.latest(conflicting).unwrap().clone();
        conflict.status = BrokerOrderStatus::Partial;
        conflict.lots_executed = 1;
        journal.observe(conflict.clone()).unwrap();
        let retained = journal.latest(id).unwrap().clone();
        conflict.observed_at = 14.into();
        conflict.status = BrokerOrderStatus::New;
        conflict.lots_executed = 0;
        assert!(journal.observe(conflict).is_err());
        let evidence = journal.execution_conflict().unwrap().clone();
        assert!(
            journal
                .admit_submit(prepared())
                .unwrap_err()
                .to_string()
                .contains("retained execution conflict")
        );
        drop(journal);

        let mut owner = reopen_working(&path, production, "S-001".into(), 2);
        let original = std::fs::read(&path).unwrap();
        assert!(
            owner
                .record_order_state(id, active.clone(), 15.into())
                .is_err()
        );

        for (field, value) in [
            ("orderId", json!("foreign")),
            ("orderRequestId", json!(UUID4::new().to_string())),
            ("orderDate", json!("1970-01-01T00:00:00.000000013Z")),
            ("direction", json!("ORDER_DIRECTION_SELL")),
            ("instrumentUid", json!("other")),
        ] {
            let mut changed = active.clone();
            changed[field] = value;
            assert!(owner.check_cancel_state(id, changed, 15.into()).is_err());
        }
        assert!(
            owner
                .check_cancel_state(id, active.clone(), retained.observed_at)
                .is_err()
        );
        let mut terminal = active.clone();
        terminal["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        assert!(!owner.check_cancel_state(id, terminal, 15.into()).unwrap());
        assert!(owner.check_cancel_state(id, active, 16.into()).unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), original);
        let command = UUID4::new();
        owner.journal.admit_cancel(command, id, 17.into()).unwrap();
        owner
            .journal
            .acknowledge_cancel(command, 18.into())
            .unwrap();
        drop(owner);

        let mut journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        assert!(journal.has_cancel_intent(id));
        assert!(journal.admit_cancel(UUID4::new(), id, 19.into()).is_err());
        assert_eq!(journal.execution_conflict(), Some(&evidence));
        assert_eq!(journal.latest(id), Some(&retained));
        assert!(
            journal
                .admit_submit(prepared())
                .unwrap_err()
                .to_string()
                .contains("retained execution conflict")
        );
    }

    #[rstest::rstest]
    fn sparse_order_state_preserves_acceptance_across_restart_without_copying_fees() {
        use serde_json::json;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sparse.jsonl");
        let order = crate::orders::tests::prepared();
        let request = order.request_id();
        OrderJournal::create(&path, "account")
            .unwrap()
            .admit_submit(order)
            .unwrap();
        let reopen = || {
            SandboxOrderClient::reopen(&path, "account", "test-token".to_owned().into(), 1).unwrap()
        };
        let mut raw = json!({
            "orderId":"venue", "orderRequestId":request.to_string(), "instrumentUid":"uid",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
            "lotsRequested":"2","lotsExecuted":"1","direction":"ORDER_DIRECTION_BUY",
            "orderType":"ORDER_TYPE_LIMIT","orderDate":"1970-01-01T00:00:00.000000012Z",
            "executedCommission":{"currency":"rub","units":"1"}
        });
        let mut owner = reopen();
        let first = owner
            .record_order_state(request, raw.clone(), 13.into())
            .unwrap();
        assert!(first.actual_commission.is_some());
        raw.as_object_mut().unwrap().remove("orderDate");
        raw.as_object_mut().unwrap().remove("executedCommission");
        let later = owner
            .record_order_state(request, raw.clone(), 14.into())
            .unwrap();
        assert_eq!(later.order_date, Some(12.into()));
        assert!(later.actual_commission.is_none());
        assert_eq!(owner.journal.latest(request), Some(&later));
        drop(owner);

        let retained = std::fs::read(&path).unwrap();
        let mut owner = reopen();
        assert_eq!(owner.journal.latest(request), Some(&later));
        raw["orderDate"] = json!("1970-01-01T00:00:00.000000013Z");
        assert!(
            owner
                .record_order_state(request, raw.clone(), 15.into())
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), retained);
        raw["orderDate"] = json!(null);
        raw["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        let terminal = owner.record_order_state(request, raw, 16.into()).unwrap();
        let report = crate::reports::order_report(
            AccountId::from("TBANK_SANDBOX-account"),
            owner.journal.order(request).unwrap(),
            &terminal,
        )
        .unwrap();
        assert_eq!(report.ts_accepted, UnixNanos::from(12_u64));
        assert_eq!(report.ts_last, UnixNanos::from(16_u64));
        drop(owner);
        assert_eq!(reopen().journal.latest(request), Some(&terminal));
    }

    #[rstest::rstest]
    #[case::bond(true)]
    #[case::currency(false)]
    fn class_fok_recovery_checks_intent_before_journaling(
        #[case] bond: bool,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    ) {
        use nautilus_model::{
            enums::OrderType,
            financial::QuoteConvention,
            identifiers::ClientId,
            orders::{Order, builder::OrderTestBuilder},
            types::{Price, Quantity},
        };
        use rust_decimal::Decimal;
        use serde_json::json;

        use crate::{orders::tests::bond_fixture, provider::InstrumentFamily};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("class.jsonl");
        let (mut verified, mut terms) = bond_fixture();
        if !bond {
            verified.manifest.family = InstrumentFamily::Currency;
            terms.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(100),
            };
        }
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(side)
            .quantity(Quantity::from(2))
            .price(Price::from("100.00"))
            .time_in_force(TimeInForce::Fok)
            .build();
        let cmd = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            Some(ClientId::from("TBANK")),
            None,
            UUID4::new(),
            10.into(),
        );
        let mut order =
            PreparedOrder::from_command("account", &cmd, &verified, &terms, 11.into(), 5).unwrap();
        let request = order.request_id();
        order.initial_submission_event(
            &cmd,
            AccountId::from("TBANK_SANDBOX-account"),
            None,
            12.into(),
        );
        let body = order.request_body().unwrap();
        assert_eq!(body["timeInForce"], "TIME_IN_FORCE_FILL_OR_KILL");
        assert_eq!(body["price"]["units"], if bond { "100" } else { "1" });
        OrderJournal::create(&path, "account")
            .unwrap()
            .admit_submit(order)
            .unwrap();
        let book = Arc::new(TermsBook::new(vec![terms]).unwrap());
        let reopen = || {
            SandboxOrderClient::reopen_class(
                &path,
                "account",
                "test-token".to_owned().into(),
                1,
                Arc::clone(&book),
            )
            .unwrap()
        };
        let mut owner = reopen();
        let mut raw = json!({
            "orderId":"venue", "orderRequestId":request.to_string(),"instrumentUid":"uid",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_CANCELLED",
            "lotsRequested":"2","lotsExecuted":"0","direction":body["direction"],
            "orderType":"ORDER_TYPE_LIMIT","timeInForce":body["timeInForce"],
            "initialSecurityPrice":{"currency":"rub","units":if bond {"1000"} else {"1"}}
        });
        let mut fill = raw.clone();
        fill["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_FILL");
        fill["lotsExecuted"] = json!("2");
        let (better, worse) = match (bond, side) {
            (true, OrderSide::Buy) => ("999", "1001"),
            (true, OrderSide::Sell) => ("1001", "999"),
            (false, OrderSide::Buy) => ("0", "1"),
            (false, OrderSide::Sell) => ("1", "0"),
        };

        if !bond {
            fill["initialSecurityPrice"]["nano"] = json!(500_000_000);
        }
        fill["initialSecurityPrice"]["units"] = json!(better);
        owner
            .decode_order_state(request, fill.clone(), 13.into())
            .unwrap();
        fill["initialSecurityPrice"]["units"] = json!(worse);
        assert!(owner.decode_order_state(request, fill, 13.into()).is_err());
        let retained = std::fs::read(&path).unwrap();

        for (field, wrong) in [
            ("timeInForce", json!("TIME_IN_FORCE_FILL_AND_KILL")),
            ("lotsExecuted", json!("1")),
            (
                "initialSecurityPrice",
                json!({"currency":"rub","units":"101"}),
            ),
            ("initialSecurityPrice", json!(null)),
        ] {
            let mut changed = raw.clone();
            changed[field] = wrong;
            assert!(
                owner
                    .record_order_state(request, changed, 13.into())
                    .is_err()
            );
            assert!(owner.journal.latest(request).is_none());
        }
        assert_eq!(std::fs::read(&path).unwrap(), retained);
        if side == OrderSide::Sell {
            raw.as_object_mut().unwrap().remove("timeInForce");
        }
        owner.record_order_state(request, raw, 14.into()).unwrap();
        drop(owner);
        let owner = reopen();
        let original = owner.journal.order(request).unwrap();
        assert!(original.retained_event(&native).unwrap().is_some());
        assert_eq!(owner.journal.latest(request).unwrap().lots_executed, 0);
        assert!(owner.journal.pending().is_empty());
    }

    #[rstest::rstest]
    fn derivative_ioc_recovery_binds_improvement_to_operation_across_restart(
        #[values(false, true)] future: bool,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
        #[values(false, true)] partial: bool,
        #[values(false, true)] settled_first: bool,
    ) {
        use nautilus_model::financial::QuoteConvention;
        use rust_decimal::Decimal;
        use serde_json::json;

        use crate::{
            orders::{OrderInstruction, tests::bond_fixture},
            provider::InstrumentFamily,
            reports::SandboxSettlementEvidence,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ioc.jsonl");
        let (mut verified, mut terms) = bond_fixture();
        let (currency, price, multiplier) = if future {
            verified.manifest.family = InstrumentFamily::Future;
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };
            ("pt.", -10_i64, 25_i64)
        } else {
            verified.manifest.family = InstrumentFamily::Option;
            terms.money.quotation = QuoteConvention::CurrencyPerUnit;
            ("rub", 10, 1)
        };
        let sign = if side == OrderSide::Buy { 1 } else { -1 };
        let limit = price + sign;
        let request = UUID4::new();
        let order = PreparedOrder::prepare(
            "account",
            request,
            ClientOrderId::from("ioc"),
            &verified,
            &terms,
            side,
            OrderInstruction::LimitIoc,
            Decimal::from(2),
            Some(Decimal::from(limit)),
            11.into(),
            5,
        )
        .unwrap();
        let body = order.request_body().unwrap();
        OrderJournal::create(&path, "account")
            .unwrap()
            .admit_submit(order)
            .unwrap();
        let book = Arc::new(TermsBook::new(vec![terms.clone()]).unwrap());
        let reopen = || {
            SandboxOrderClient::reopen_class(
                &path,
                "account",
                "token".to_owned().into(),
                1,
                Arc::clone(&book),
            )
            .unwrap()
        };
        let qty = if partial { 1 } else { 2 };
        let amount = price * qty * multiplier;
        let quoted = json!({"currency":currency,"units":price.to_string()});
        let raw = json!({
            "orderId":"venue","orderRequestId":request.to_string(),"instrumentUid":"uid",
            "executionReportStatus":if partial {"EXECUTION_REPORT_STATUS_CANCELLED"} else {"EXECUTION_REPORT_STATUS_FILL"},
            "lotsRequested":"2","lotsExecuted":qty.to_string(),"direction":body["direction"],
            "orderType":"ORDER_TYPE_LIMIT","executedCommission":{"currency":"rub","units":"1"},
            "initialSecurityPrice":quoted,"executedOrderPrice":{"currency":"rub","units":amount.to_string()}
        });
        let proof = |px: i64| {
            let operation = json!({
                "id":"venue","brokerAccountId":"account","instrumentUid":"uid","positionUid":"pos",
                "state":"OPERATION_STATE_EXECUTED","type":if sign == 1 {"OPERATION_TYPE_BUY"} else {"OPERATION_TYPE_SELL"},
                "quantity":"2","quantityDone":qty.to_string(),"quantityRest":(2-qty).to_string(),
                "commission":{"currency":"rub","units":"-1"},
                "payment":{"currency":"rub","units":(-sign * px * qty * multiplier).to_string()},
                "tradesInfo":{"trades":[{"num":"A","quantity":qty.to_string(),"date":"1970-01-01T00:00:00.000000012Z",
                    "price":{"currency":currency,"units":px.to_string()}}]}
            });
            let fee = json!({"id":"fee","parentOperationId":"venue","brokerAccountId":"account","type":"OPERATION_TYPE_BROKER_FEE",
                "state":"OPERATION_STATE_EXECUTED","payment":{"currency":"rub","units":"-1"}});
            vec![(
                request,
                SandboxSettlementEvidence::new(&verified, &terms, operation, Some(&fee)).unwrap(),
            )]
        };
        let mut owner = reopen();
        let bytes = std::fs::read(&path).unwrap();

        let mut empty = raw.clone();
        empty["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        empty["lotsExecuted"] = json!("0");
        empty["executedOrderPrice"] = serde_json::Value::Null;
        assert!(
            owner
                .decode_order_state(request, empty.clone(), 14.into())
                .is_err()
        );
        empty["initialSecurityPrice"]["units"] = json!(limit.to_string());
        assert!(
            owner
                .decode_order_state(request, empty, 14.into())
                .unwrap()
                .1
                .is_none()
        );
        let mut stages = raw.clone();
        stages["stages"] = json!([{"tradeId":"A","quantity":qty.to_string(),"executionTime":"1970-01-01T00:00:00.000000012Z",
            "price":{"currency":currency,"units":limit.to_string()}}]);
        assert!(
            owner
                .record_order_state(request, stages, 14.into())
                .is_err()
        );

        for (field, wrong) in [
            ("timeInForce", json!("TIME_IN_FORCE_DAY")),
            ("lotsExecuted", json!("3")),
            (
                "executedOrderPrice",
                json!({"currency":"rub","units":(amount+1).to_string()}),
            ),
            (
                "initialSecurityPrice",
                json!({"currency":currency,"units":(limit+sign).to_string()}),
            ),
            (
                "initialSecurityPrice",
                json!({"currency":"usd","units":price.to_string()}),
            ),
            ("initialSecurityPrice", serde_json::Value::Null),
        ] {
            let mut changed = raw.clone();
            changed[field] = wrong;
            assert!(
                owner
                    .record_order_state(request, changed, 14.into())
                    .is_err()
            );
        }
        assert_eq!(std::fs::read(&path).unwrap(), bytes);

        if settled_first {
            let observation = BrokerOrderObservation::decode(
                owner.journal.order(request).unwrap(),
                raw.clone(),
                14.into(),
            )
            .unwrap();
            owner.journal.observe(observation).unwrap();
            owner.retain_class_settlements(proof(price)).unwrap();
        } else {
            owner
                .record_order_state(request, raw.clone(), 14.into())
                .unwrap();
        }
        drop(owner);
        let mut owner = reopen();
        let bytes = std::fs::read(&path).unwrap();
        let mut changed = raw.clone();
        changed["initialSecurityPrice"]["units"] = json!(limit.to_string());
        changed["executedOrderPrice"]["units"] = json!((limit * qty * multiplier).to_string());
        assert!(
            owner
                .record_order_state(request, changed, 15.into())
                .is_err()
        );
        assert!(owner.retain_class_settlements(proof(limit)).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        owner
            .record_order_state(request, raw.clone(), 16.into())
            .unwrap();
        owner.retain_class_settlements(proof(price)).unwrap();
        drop(owner);
        let mut owner = reopen();
        let settled = std::fs::read(&path).unwrap();
        let refreshed = owner
            .record_order_state(request, raw.clone(), 18.into())
            .unwrap();
        assert_eq!(refreshed.observed_at, UnixNanos::from(18_u64));
        assert!(
            owner
                .record_order_state(request, raw.clone(), 17.into())
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), settled);

        let mut stages = raw;
        stages["stages"] = json!([{"tradeId":"A","quantity":qty.to_string(),"executionTime":"1970-01-01T00:00:00.000000012Z",
            "price":{"currency":currency,"units":price.to_string()}}]);
        owner
            .record_order_state(request, stages.clone(), 19.into())
            .unwrap();
        let detailed = std::fs::read(&path).unwrap();
        assert!(detailed.len() > settled.len());
        drop(owner);
        let mut owner = reopen();
        owner
            .record_order_state(request, stages, 20.into())
            .unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), detailed);
        assert_eq!(
            owner.journal.order(request).unwrap().native_price(),
            Some(Decimal::from(limit))
        );
    }

    #[rstest::rstest]
    fn derivative_day_cancellation_requires_zero_settlement_before_recovery(
        #[values(false, true)] future: bool,
        #[values(false, true)] acknowledged: bool,
    ) {
        use nautilus_model::financial::QuoteConvention;
        use rust_decimal::Decimal;
        use serde_json::json;

        use crate::{
            orders::{OrderInstruction, tests::bond_fixture},
            provider::InstrumentFamily,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("day.jsonl");
        let (mut verified, mut terms) = bond_fixture();
        let currency = if future {
            verified.manifest.family = InstrumentFamily::Future;
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };
            "pt."
        } else {
            verified.manifest.family = InstrumentFamily::Option;
            terms.money.quotation = QuoteConvention::CurrencyPerUnit;
            "rub"
        };
        let request = UUID4::new();
        let order = PreparedOrder::prepare(
            "account",
            request,
            ClientOrderId::from("day"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::TWO,
            Some(Decimal::TEN),
            11.into(),
            5,
        )
        .unwrap();
        OrderJournal::create(&path, "account")
            .unwrap()
            .admit_submit(order)
            .unwrap();
        let book = Arc::new(TermsBook::new(vec![terms]).unwrap());
        let reopen = || {
            SandboxOrderClient::reopen_class(
                &path,
                "account",
                "test-token".to_owned().into(),
                1,
                Arc::clone(&book),
            )
            .unwrap()
        };
        let mut owner = reopen();
        let zero = json!({"currency":"rub","units":"0","nano":0});
        let mut raw = json!({
            "orderId":"venue","orderRequestId":request.to_string(),"instrumentUid":"uid",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_NEW",
            "lotsRequested":"2","lotsExecuted":"0","direction":"ORDER_DIRECTION_BUY",
            "orderType":"ORDER_TYPE_LIMIT","orderDate":"1970-01-01T00:00:00.000000012Z",
            "initialSecurityPrice":{"currency":currency,"units":"10"},
            "initialCommission":{"currency":"rub","units":"1"},
            "stages":[],"executedOrderPrice":zero,"executedCommission":zero,"serviceCommission":zero,
        });

        let before = std::fs::read(&path).unwrap();

        for field in [
            "executedOrderPrice",
            "executedCommission",
            "serviceCommission",
        ] {
            let mut changed = raw.clone();
            changed[field]["nano"] = json!(1);
            assert!(
                owner
                    .record_order_state(request, changed, 13.into())
                    .is_err()
            );
            assert_eq!(std::fs::read(&path).unwrap(), before);
            assert!(owner.journal.latest(request).is_none());
        }

        if acknowledged {
            owner
                .record_order_state(request, raw.clone(), 13.into())
                .unwrap();
        }
        raw["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        let saved = std::fs::read(&path).unwrap();

        for (field, value) in [
            (
                "initialSecurityPrice",
                json!({"currency":currency,"units":"9"}),
            ),
            ("initialSecurityPrice", json!(null)),
            ("executedOrderPrice", json!({"currency":"rub","nano":1})),
            ("executedCommission", json!({"currency":"rub","units":"1"})),
            ("serviceCommission", json!({"currency":"usd","units":"0"})),
            ("stages", json!(null)),
        ] {
            let mut changed = raw.clone();
            changed[field] = value;
            assert!(
                owner
                    .record_order_state(request, changed, 14.into())
                    .is_err()
            );
            assert_eq!(std::fs::read(&path).unwrap(), saved);
            assert_eq!(owner.journal.pending(), vec![request]);
        }
        owner
            .record_order_state(request, raw.clone(), 15.into())
            .unwrap();
        drop(owner);
        let saved = std::fs::read(&path).unwrap();
        let mut owner = reopen();
        let progress = owner.journal.order_progress();
        owner
            .record_order_state(request, raw.clone(), 17.into())
            .unwrap();
        assert_eq!(
            owner.journal.latest(request).unwrap().observed_at,
            UnixNanos::from(17)
        );
        assert_eq!(owner.journal.order_progress(), progress);
        assert!(
            owner
                .record_order_state(request, raw.clone(), 16.into())
                .is_err()
        );
        raw["executedCommission"]["nano"] = json!(1);
        assert!(owner.record_order_state(request, raw, 18.into()).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), saved);
        drop(owner);
        let owner = reopen();
        assert_eq!(
            owner.journal.latest(request).unwrap().observed_at,
            UnixNanos::from(15)
        );
        assert!(owner.journal.pending().is_empty());
        assert_eq!(owner.journal.latest(request).unwrap().lots_executed, 0);
    }

    #[rstest::rstest]
    fn class_recovery_verifies_working_prices_before_journaling() {
        use nautilus_model::identifiers::ClientOrderId;
        use rust_decimal::Decimal;
        use serde_json::json;

        use crate::orders::{OrderInstruction, tests::bond_fixture};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bond.jsonl");
        let (verified, terms) = bond_fixture();
        let request = UUID4::new();
        let order = PreparedOrder::prepare(
            "account",
            request,
            ClientOrderId::from("bond"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(2),
            Some(Decimal::new(485, 1)),
            11.into(),
            5,
        )
        .unwrap();
        OrderJournal::create(&path, "account")
            .unwrap()
            .admit_submit(order)
            .unwrap();
        let reopen = |terms| {
            SandboxOrderClient::reopen_class(
                &path,
                "account",
                "test-token".to_owned().into(),
                1,
                Arc::new(TermsBook::new(vec![terms]).unwrap()),
            )
            .unwrap()
        };
        let mut raw = json!({
            "orderId":"venue", "orderRequestId":request.to_string(),"instrumentUid":"uid",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_NEW",
            "lotsRequested":"2","lotsExecuted":"0","direction":"ORDER_DIRECTION_BUY",
            "orderType":"ORDER_TYPE_LIMIT",
            "initialSecurityPrice":{"currency":"pt.","units":"48","nano":500_000_000}
        });
        let mut changed = terms.clone();
        changed.id.push_str("-other");
        assert!(
            reopen(changed)
                .record_order_state(request, raw.clone(), 12.into())
                .is_err()
        );
        let mut owner = reopen(terms.clone());
        assert!(owner.journal.latest(request).is_none());
        owner
            .record_order_state(request, raw.clone(), 13.into())
            .unwrap();
        raw["initialSecurityPrice"] = json!({"currency":"rub","units":"485"});
        owner
            .record_order_state(request, raw.clone(), 14.into())
            .unwrap();
        let retained = std::fs::read(&path).unwrap();
        raw["initialSecurityPrice"]["nano"] = json!(1);
        assert!(
            owner
                .record_order_state(request, raw.clone(), 15.into())
                .is_err()
        );
        raw["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
        raw["lotsExecuted"] = json!("1");
        raw["initialSecurityPrice"] = json!(null);
        assert!(owner.record_order_state(request, raw, 16.into()).is_err());
        drop(owner);
        assert_eq!(std::fs::read(&path).unwrap(), retained);
        let owner = reopen(terms);
        let latest = owner.journal.latest(request).unwrap();
        assert_eq!(latest.observed_at, UnixNanos::from(14_u64));
        assert_eq!(latest.lots_executed, 0);
    }

    #[rstest::rstest]
    fn missing_replacement_must_leave_exact_peer_inventory_after_restart() {
        use rust_decimal::Decimal;

        use crate::{
            orders::{BrokerOrderStatus, OrderInstruction, tests::fixture},
            recovery::tests::working_pair,
        };

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("missing.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let pair = working_pair(&mut journal, true);
        let target = pair.snapshots[0].0;
        let peer = pair.snapshots[1].0;
        let (_, terms) = fixture();
        let client = journal.order(target).unwrap().client_order_id();
        let request = UUID4::new();
        let revised = PreparedOrder::prepare(
            "account",
            request,
            client,
            &pair.instruments[0],
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(10),
            Some(Decimal::from(100)),
            15.into(),
            5,
        )
        .unwrap();
        journal.admit_replace(target, revised).unwrap();
        assert!(journal.abandon_replace(request).is_err());
        let mut old = journal.latest(target).unwrap().clone();
        old.status = BrokerOrderStatus::Cancelled;
        old.observed_at = 17.into();
        journal.observe(old).unwrap();
        let peers = HashSet::from([peer.to_string()]);
        let empty = HashSet::new();
        assert!(verify_replacement_inventory(&peers, &empty, peers.clone(), None).is_err());
        assert!(verify_replacement_inventory(&empty, &empty, peers.clone(), None).is_err());
        verify_replacement_inventory(&peers, &peers, peers.clone(), None).unwrap();
        journal.abandon_replace(request).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        assert!(journal.unconfirmed_replacement().is_none());
        assert_eq!(journal.pending(), vec![peer]);
        assert_eq!(journal.request_for_client(client), Some(target));
        let rows = journal.order_submissions().unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.pending_replacement_id.is_none()));
        assert!(
            rows.iter()
                .all(|row| row.request_id == row.initial_request_id)
        );
        assert!(rows.iter().all(|row| row.request_id != request));
        assert_eq!(journal.request_for_venue("V1"), Some(peer));
    }

    #[rstest::rstest]
    #[case::confirmed(true, false)]
    #[case::peer_cancel(false, true)]
    #[case::lost_peer_ack(false, false)]
    fn concurrent_replacement_preserves_peer_across_reopen(
        #[values((false, false), (true, false), (false, true), (true, true))] scope: (bool, bool),
        #[case] confirmed: bool,
        #[case] cancel: bool,
    ) {
        use nautilus_common::messages::execution::ModifyOrder;
        use nautilus_model::{
            enums::OrderStatus,
            events::{OrderEventAny, OrderPendingUpdate},
            identifiers::ClientId,
            orders::Order,
            types::Quantity,
        };

        use crate::{
            orders::{BrokerOrderStatus, tests::fixture},
            recovery::{
                RecoveryFeeEvidence, WorkingAction,
                tests::{
                    reopen_with_limits, retain_cash_baseline, working_account, working_journal,
                    working_pair_on,
                },
            },
        };
        let (production, same) = scope;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("peer.jsonl");
        let account = working_account(production);
        let mut journal = working_journal(&path, production);
        let anchor = journal.production_instrument();
        if same && !production {
            retain_cash_baseline(&mut journal);
        }
        let pair = working_pair_on(&mut journal, confirmed || cancel, same);
        let mut snapshots = pair.snapshots;
        let verified = pair.instruments;
        let target = snapshots[0].0;
        let peer_id = snapshots[1].0;

        if cancel {
            journal
                .admit_cancel(UUID4::new(), peer_id, 14.into())
                .unwrap();
        }
        let original = journal.order(target).unwrap();
        let (_, terms) = fixture();
        let cached = &mut snapshots[0].1;
        let trader = cached.trader_id();
        let command = ModifyOrder::new(
            trader,
            Some(ClientId::from("TBANK")),
            cached.strategy_id(),
            cached.instrument_id(),
            cached.client_order_id(),
            cached.venue_order_id(),
            Some(Quantity::from(10)),
            None,
            None,
            UUID4::new(),
            14.into(),
            None,
            None,
            None,
        );
        let pending = OrderPendingUpdate::new(
            trader,
            cached.strategy_id(),
            cached.instrument_id(),
            cached.client_order_id(),
            Some(account),
            UUID4::new(),
            14.into(),
            14.into(),
            false,
            cached.venue_order_id(),
            cached.pending_update_quantity(command.quantity),
            Some(command.command_id),
        );
        cached.apply(OrderEventAny::PendingUpdate(pending)).unwrap();
        let revised = original
            .prepare_replacement(&command, cached, &verified[0], &terms, 15.into(), 5)
            .unwrap();
        let request = revised.request_id();
        drop(journal);
        let owner = reopen_with_limits(
            &path,
            production,
            snapshots[0].1.strategy_id(),
            2,
            if same { 2 } else { 1 },
            40,
        );
        let fees = RecoveryFeeEvidence::capture(&pair.cache, account, &snapshots).unwrap();
        let check = |target, command| {
            fees.working_limits(
                &owner,
                account,
                trader,
                &snapshots,
                &verified,
                WorkingAction::Replace(&[(target, command)]),
            )
        };
        assert!(check(target, UUID4::new()).is_err());
        assert!(check(peer_id, request).is_err());
        let result = check(target, request);
        drop(owner);
        let mut journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();

        if !confirmed {
            assert!(result.is_err());
            assert!(journal.admit_replace(target, revised).is_err());
            assert!(journal.unconfirmed_replacement().is_none());
            return;
        }
        assert_eq!(
            result.unwrap(),
            HashSet::from([target.to_string(), peer_id.to_string()])
        );
        journal.admit_replace(target, revised).unwrap();
        drop(journal);
        let mut journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        assert_eq!(journal.unconfirmed_replacement(), Some(request));
        let mut old = journal.latest(target).unwrap().clone();
        old.status = BrokerOrderStatus::Cancelled;
        old.observed_at = 17.into();
        journal.observe(old).unwrap();
        let replacement = BrokerOrderObservation {
            request_id: request,
            venue_order_id: "new".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 1,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 18.into(),
            order_date: Some(16.into()),
        };
        let peers = HashSet::from([peer_id.to_string()]);
        let after = HashSet::from([request.to_string(), peer_id.to_string()]);
        let foreign = HashSet::from([request.to_string(), UUID4::new().to_string()]);
        assert!(
            verify_replacement_inventory(&after, &foreign, peers.clone(), Some(&replacement))
                .is_err()
        );
        assert!(
            verify_replacement_inventory(&foreign, &foreign, peers.clone(), Some(&replacement))
                .is_err()
        );
        assert!(
            verify_replacement_inventory(&peers, &peers, peers.clone(), Some(&replacement))
                .is_err()
        );
        verify_replacement_inventory(&after, &after, peers.clone(), Some(&replacement)).unwrap();
        let terminal = BrokerOrderObservation {
            status: BrokerOrderStatus::Cancelled,
            ..replacement.clone()
        };
        verify_replacement_inventory(&peers, &peers, peers.clone(), Some(&terminal)).unwrap();
        journal.observe(replacement).unwrap();
        journal.confirm_replace(request).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        assert_eq!(
            journal.pending().into_iter().collect::<HashSet<_>>(),
            HashSet::from([peer_id, request])
        );
        assert_eq!(journal.request_for_venue("V1"), Some(peer_id));
        let mut cached = snapshots[0].1.clone();
        let updates =
            crate::execution_client::retained_replacement_updates(&journal, request, &cached)
                .unwrap();
        assert_eq!(updates.len(), 1);
        cached.apply(updates.into_iter().next().unwrap()).unwrap();
        assert_eq!(cached.venue_order_id(), Some(VenueOrderId::from("new")));
        assert_eq!(cached.quantity(), Quantity::from(10));
        assert_eq!(cached.status(), OrderStatus::Accepted);
        assert!(
            crate::execution_client::retained_replacement_updates(&journal, request, &cached)
                .unwrap()
                .is_empty()
        );
        assert!(
            crate::execution_client::retained_replacement_updates(
                &journal,
                peer_id,
                &snapshots[1].1
            )
            .unwrap()
            .is_empty()
        );
    }

    #[tokio::test]
    async fn production_dispatch_requires_command_preparation_and_final_check_on_profile_day() {
        use crate::production_risk::{AdmissionDenied, ProductionAdmissionRisk};

        let (profile, _, midnight) = crate::production_risk::tests::setup();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cash.journal");
        let (mut verified, terms) = crate::orders::tests::fixture();
        drop(OrderJournal::create_scoped(&path, "account", Some(terms.instrument)).unwrap());
        let owner = SandboxOrderClient::reopen_production(
            &path,
            "account",
            "fixture".into(),
            10,
            terms.instrument,
            Some(ProductionAdmissionRisk {
                max_order_value_rub_nanos: None,
                profile,
                max_working_orders: 1,
                max_working_orders_per_instrument: 1,
                allow_order_lists: false,
                allow_mixed_cash_lists: false,
                allow_immediate_limits: false,
                exposure: None,
            }),
        )
        .unwrap();
        let start = midnight.as_u64();
        let end = start + 86_400_000_000_000;
        let age = 10;

        for (command, prepared, checked, allowed) in [
            (Some(start), start, start, true),
            (Some(end - 2), end - 1, end - 1, true),
            (None, start, start, false),
            (Some(start - 1), start, start, false),
            (Some(start - 1), start - 1, start, false),
            (Some(start), start - 1, start, false),
            (Some(end - 2), end - 1, end, false),
        ] {
            verified.observed_at = prepared.into();
            let order = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("client"),
                &verified,
                &terms,
                OrderSide::Buy,
                crate::orders::OrderInstruction::LimitDay,
                20.into(),
                Some(100.into()),
                prepared.into(),
                age,
            )
            .unwrap();
            let slot = DispatchSlot {
                slot: owner.client.reserve_order().await,
                command: command.map(|at| (at.into(), age)),
                bond_sale: None,
            };
            let result = slot.verify(&owner, &order, checked.into());
            if allowed {
                result.unwrap();
            } else {
                assert!(
                    result.err().is_some_and(|e| e.is::<AdmissionDenied>()),
                    "{command:?} {prepared} {checked}"
                );
            }
        }
        owner.check_dispatch_day((end - 1).into()).unwrap();
        let expired = owner.check_dispatch_day(end.into()).unwrap_err();
        assert!(!expired.is::<AdmissionDenied>());
        assert!(owner.journal().requests().is_empty());
    }

    #[rstest::rstest]
    fn production_bond_state_checks_identity_and_working_limit_before_journaling(
        #[values(false, true)] partial: bool,
        #[values(false, true)] points: bool,
        #[values(false, true)] floating: bool,
    ) {
        use serde_json::json;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bond.journal");
        let (verified, terms) = if floating {
            crate::orders::tests::floating_bond_fixture()
        } else {
            crate::orders::tests::bond_fixture()
        };
        let request = UUID4::new();
        let order = PreparedOrder::prepare(
            "account",
            request,
            ClientOrderId::from("BOND"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            2.into(),
            Some(99.into()),
            11.into(),
            5,
        )
        .unwrap()
        .with_production_bond_nominal(verified.production_bond_nominal().unwrap())
        .unwrap();
        crate::recovery::tests::working_journal(&path, true)
            .admit_submit(order)
            .unwrap();
        let reopen = || {
            SandboxOrderClient::reopen_production(
                &path,
                "account",
                "fixture".into(),
                1,
                terms.instrument,
                None,
            )
            .unwrap()
        };
        let mut owner = reopen();
        let mut raw = json!({
            "orderId":"venue","orderRequestId":request.to_string(),"accountId":"account",
            "instrumentUid":"uid","positionUid":"pos","direction":"ORDER_DIRECTION_BUY",
            "orderType":"ORDER_TYPE_LIMIT","executionReportStatus":"EXECUTION_REPORT_STATUS_NEW",
            "orderDate":"1970-01-01T00:00:00.000000012Z",
            "lotsRequested":"2","lotsExecuted":"0","priceType":"PRICE_TYPE_CURRENCY",
            "initialSecurityPrice":{"currency":"rub","units":"990"}
        });

        if points {
            raw["initialSecurityPrice"] = json!({"currency":"pt.","units":"99"});
            raw["priceType"] = json!("PRICE_TYPE_POINT");
        }

        if partial {
            raw["lotsExecuted"] = json!("1");
            raw["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
            raw["stages"] = json!([{"tradeId":"one","executionTime":"1970-01-01T00:00:00.000000013Z",
                "quantity":"1","price":{"currency":"rub","units":"980"}}]);
        }
        let before = std::fs::read(&path).unwrap();

        for (field, value) in [
            ("accountId", json!("foreign")),
            ("positionUid", json!("other")),
            (
                "priceType",
                json!(if points {
                    "PRICE_TYPE_CURRENCY"
                } else {
                    "PRICE_TYPE_POINT"
                }),
            ),
            ("initialSecurityPrice", json!(null)),
        ] {
            let mut changed = raw.clone();
            changed[field] = value;
            assert!(
                owner
                    .record_order_state(request, changed, 14.into())
                    .is_err()
            );
        }
        let mut changed = raw.clone();
        changed["initialSecurityPrice"]["nano"] = json!(1);
        assert!(
            owner
                .record_order_state(request, changed, 14.into())
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        owner
            .record_order_state(request, raw.clone(), 15.into())
            .unwrap();
        drop(owner);

        let mut owner = reopen();
        let before = std::fs::read(&path).unwrap();
        raw["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        raw["accountId"] = json!("foreign");
        assert!(
            owner
                .check_cancel_state(request, raw.clone(), 16.into())
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        raw["accountId"] = json!("account");
        raw.as_object_mut().unwrap().remove("initialSecurityPrice");
        assert!(!owner.check_cancel_state(request, raw, 17.into()).unwrap());
        drop(owner);
        assert!(
            reopen()
                .journal
                .latest(request)
                .unwrap()
                .status
                .is_terminal()
        );
    }

    #[tokio::test]
    async fn missing_bond_sale_quote_blocks_submit_and_replace_before_journaling() {
        use crate::production_risk::AdmissionDenied;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bond.journal");
        let (mut verified, terms) = crate::orders::tests::bond_fixture();
        let instrument = terms.instrument;
        drop(OrderJournal::create_scoped(&path, "account", Some(instrument)).unwrap());
        let mut owner = SandboxOrderClient::reopen_production(
            &path,
            "account",
            "fixture".into(),
            1,
            instrument,
            None,
        )
        .unwrap();
        let before = std::fs::read(&path).unwrap();
        let at = now();
        verified.observed_at = at;
        let age = 30_000_000_000;
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("SALE"),
            &verified,
            &terms,
            OrderSide::Sell,
            OrderInstruction::LimitDay,
            3.into(),
            Some(90.into()),
            at,
            age,
        )
        .unwrap()
        .with_production_bond_nominal(1000.into())
        .unwrap();
        assert!(owner.requires_bond_sale_quote(&order));
        assert!(
            owner
                .reserve_dispatch(&order, age, None, None)
                .await
                .is_err()
        );
        let slot = DispatchSlot {
            slot: owner.client.reserve_order().await,
            command: None,
            bond_sale: None,
        };
        let err = owner
            .submit_after_admission(order.clone(), age, Some(slot), None, || {
                panic!("unquoted sale reached publication")
            })
            .await
            .unwrap_err();
        assert!(matches!(
            err.downcast_ref::<AdmissionDenied>(),
            Some(AdmissionDenied::Risk)
        ));
        let slot = DispatchSlot {
            slot: owner.client.reserve_order().await,
            command: None,
            bond_sale: None,
        };
        let err = owner
            .dispatch_replacement(UUID4::new(), order, serde_json::json!({}), None, slot, None)
            .await
            .unwrap_err();
        assert!(matches!(
            err.downcast_ref::<AdmissionDenied>(),
            Some(AdmissionDenied::Risk)
        ));
        assert!(owner.journal().requests().is_empty());
        drop(owner);
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let journal = OrderJournal::reopen_scoped(&path, "account", Some(instrument)).unwrap();
        assert!(journal.requests().is_empty());
    }

    #[tokio::test]
    async fn ordinary_sandbox_cash_session_check_is_opt_in_but_release_is_mandatory() {
        let order = crate::orders::tests::prepared();
        let directory = tempfile::tempdir().unwrap();
        let mut owner = SandboxOrderClient::create(
            &directory.path().join("cash.journal"),
            order.account(),
            "fixture".to_owned().into(),
            10,
        )
        .unwrap();
        let mut mapping = crate::provider::tests::manifest().mapping;
        mapping.uid = "different-uid".into();
        owner
            .verify_cash_session(&mapping, &order, false)
            .await
            .unwrap();

        for (strict, released) in [(false, true), (true, false), (true, true)] {
            owner.require_exchange_session = strict;
            let error = owner
                .verify_cash_session(&mapping, &order, released)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("cash session mapping differs"));
            assert!(owner.journal().requests().is_empty());
        }
    }

    pub(crate) fn purchase_opening(
        future: bool,
        path: &Path,
    ) -> (
        crate::provider::VerifiedInstrument,
        DatedTerms,
        OrderJournal,
    ) {
        use nautilus_model::financial::QuoteConvention;
        use rust_decimal::Decimal;

        use crate::{
            history_recovery::{CashTransferPosting, ReconciledSpotHistory},
            orders::tests::fixture,
            provider::InstrumentFamily,
        };
        let (mut item, mut terms) = fixture();
        if future {
            item.manifest.family = InstrumentFamily::Future;
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::ONE,
            };
        } else {
            item.manifest.family = InstrumentFamily::Option;
            item.manifest.expected_underlying_units = Some(Decimal::from(2));
        }
        let mut journal =
            OrderJournal::create_scoped(path, "account", Some(terms.instrument)).unwrap();
        journal
            .retain_rest_spot_baseline(ReconciledSpotHistory {
                account: "account".into(),
                opened_at: 1.into(),
                as_of: 10.into(),
                cash_nanos: 100_000_000_000,
                positions: HashMap::new(),
                executions: vec![],
                orders: HashMap::new(),
                contract_postings: Some(std::collections::BTreeMap::new()),
                bond_principal: vec![],
                bond_coupons: vec![],
                dividends: vec![],
                transfers: Some(vec![CashTransferPosting {
                    operation_id: "deposit".into(),
                    at: 5.into(),
                    amount_nanos: 100_000_000_000,
                }]),
            })
            .unwrap();
        (item, terms, journal)
    }

    pub(crate) fn released_purchase(native: &OrderAny, at: UnixNanos) -> OrderAny {
        released_contract(native, 1.into(), at)
    }

    pub(crate) fn released_contract(native: &OrderAny, held: UnixNanos, at: UnixNanos) -> OrderAny {
        use nautilus_model::{
            enums::TriggerType,
            events::{OrderEventAny, OrderReleased},
            orders::{Order, OrderTestBuilder},
        };
        let trigger = OrderTestBuilder::new(OrderType::StopLimit)
            .instrument_id(native.instrument_id())
            .client_order_id(native.client_order_id())
            .trader_id(native.trader_id())
            .strategy_id(native.strategy_id())
            .side(native.order_side())
            .reduce_only(native.is_reduce_only())
            .quantity(native.quantity())
            .price(native.price().unwrap())
            .trigger_price(native.price().unwrap())
            .time_in_force(native.time_in_force())
            .emulation_trigger(TriggerType::BidAsk)
            .ts_init(held)
            .build();
        let mut leg = native.init_event().clone();
        leg.trigger_instrument_id = Some(native.instrument_id());
        let release = OrderReleased::new(
            native.trader_id(),
            native.strategy_id(),
            native.instrument_id(),
            native.client_order_id(),
            native.price().unwrap(),
            UUID4::new(),
            at,
            at,
            None,
        );
        OrderAny::from_events(vec![
            OrderEventAny::Initialized(trigger.init_event().clone()),
            OrderEventAny::Initialized(leg),
            OrderEventAny::Released(release),
        ])
        .unwrap()
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn production_derivative_admission_precedes_publication(
        #[values(
            ContractTriggers::None,
            ContractTriggers::Purchase,
            ContractTriggers::Both
        )]
        triggers: ContractTriggers,
        #[values(false, true)] future: bool,
        #[values(TimeInForce::Day, TimeInForce::Ioc)] tif: TimeInForce,
    ) {
        use nautilus_model::{
            identifiers::ClientId,
            orders::{Order, OrderTestBuilder},
            types::{Price, Quantity},
        };
        use rust_decimal::Decimal;

        use crate::{
            execution_client::DerivativeMode,
            production_risk::{AdmissionDenied, ProductionDerivativeRisk, tests::setup},
            provider::DerivativeOrderPreview,
        };

        let triggered = triggers.requires(OrderSide::Buy);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("purchase.jsonl");
        let account = Environment::Production.account_id("account").unwrap();
        let (mut item, terms, journal) = purchase_opening(future, &path);
        let anchor = Some(terms.instrument);
        let client = ClientId::from("TBANK");
        let age = 30_000_000_000;
        let at = now();
        item.observed_at = at;
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(OrderSide::Buy)
            .time_in_force(tif)
            .quantity(Quantity::from(10))
            .price(Price::from("1.25"))
            .ts_init(at)
            .build();
        let native = if triggered {
            released_purchase(&native, at)
        } else {
            native
        };
        let mut cmd = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            at,
        );
        let mut cache = Cache::default();
        cache
            .add_order(native.clone(), None, Some(client), false)
            .unwrap();
        let trigger = if triggered {
            cmd.order_init = crate::orders::DerivativeRelease::capture(&native)
                .unwrap()
                .limit;
            journal
                .admission_writer()
                .retain_release(&cache, client, &cmd, &item)
                .unwrap();
            crate::orders::resolve_local_release(
                &mut cmd,
                &native,
                &cache,
                client,
                Environment::Production,
            )
            .unwrap();
            let mut changed = cmd.clone();
            changed.ts_init = 1.into();
            assert!(
                journal
                    .check_contract_command(client, &changed, &item)
                    .is_err()
            );
            Some(crate::orders::DerivativeRelease::capture(&native).unwrap())
        } else {
            journal
                .retain_admission(&cache, client, &cmd, &item)
                .unwrap();
            None
        };
        let opening = journal.rest_spot_baseline().unwrap().clone();
        drop(journal);
        let mut owner = SandboxOrderClient::reopen_production(
            &path,
            "account",
            "fixture".into(),
            1,
            terms.instrument,
            None,
        )
        .unwrap();
        owner.class_terms = Some(Arc::new(TermsBook::new(vec![terms.clone()]).unwrap()));
        let batch =
            crate::provider::DerivativeBatch::purchase(&cmd, std::slice::from_ref(&item)).unwrap();
        let original = batch.standalone_command().unwrap();
        assert_eq!(original.command_id, cmd.command_id);
        assert_eq!(original.ts_init, cmd.ts_init);
        assert_eq!(original.client_id, cmd.client_id);
        assert!(batch.check_journal(owner.journal()).is_err());
        owner
            .journal()
            .check_contract_command(client, original, &item)
            .unwrap();
        let mut order = batch
            .prepare(0, "account", &item, &terms, 0, (at, age))
            .unwrap();
        assert_eq!(
            order,
            PreparedOrder::from_command("account", &cmd, &item, &terms, at, age).unwrap()
        );
        let cause = trigger.as_ref().map(|t| t.release.event_id);
        order.derivative_release = trigger;
        let event = order.initial_submission_event(&cmd, account, cause, at);
        owner.contract_reductions = triggers == ContractTriggers::Both;
        let (mut profile, _, _) = setup();
        profile.strategy_id = cmd.strategy_id;
        let seconds = at.as_u64() / 1_000_000_000;
        profile.day_start_secs = seconds - (seconds + 10_800) % 86_400;
        profile.opening_equity_rub_nanos = opening.cash_nanos;
        profile.max_daily_loss_rub_nanos = 1_000_000_000;
        let risk = ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 30_000_000_000,
            min_free_rub_nanos: 50_000_000_000,
        };
        let rub =
            |cents| Money::from_decimal_exact(Decimal::new(cents, 2), Currency::RUB()).unwrap();
        let quote = DerivativeOrderPreview {
            account_id: account,
            instrument_id: terms.instrument,
            side: OrderSide::Buy,
            lots: 1,
            max_lots: 1,
            position_units: 0,
            projected_units: 10,
            required_cash: rub(2501),
            remaining_cash: rub(7499),
            commission: rub(1),
            exchange_limit_orders: true,
            observed_at: at,
        };
        let price = |quote| {
            SubmissionRisk::opening_purchase(
                &risk,
                &opening,
                &item,
                &order,
                &quote,
                opening.cash_nanos,
                rub(10_000),
            )
        };
        assert!(
            price(DerivativeOrderPreview {
                exchange_limit_orders: false,
                ..quote
            })
            .is_err()
        );
        assert!(
            price(DerivativeOrderPreview {
                max_lots: 0,
                ..quote
            })
            .is_err()
        );
        let before = std::fs::read(&path).unwrap();
        let mode = if tif == TimeInForce::Day {
            DerivativeMode::Day
        } else {
            DerivativeMode::Ioc
        };

        let timing = if triggered {
            "changed_release_time"
        } else {
            "stale"
        };

        for change in [
            "policy", "profile", "cancel", "clock", "event", "session", "missing", timing,
        ] {
            let mut profile = risk.clone();
            let mut submitted = order.clone();
            let mut estimate = quote;
            let mut command = Some((at, age));
            owner.contract_triggers = match change {
                "policy" if triggered => ContractTriggers::None,
                "policy" => ContractTriggers::Purchase,
                _ => triggers,
            };
            owner.derivative_mode = mode;
            owner.require_exchange_session = true;

            match change {
                "profile" => profile.min_free_rub_nanos += 1,
                "cancel" => owner.derivative_mode = DerivativeMode::CancelOnly,
                "clock" => command = None,
                "event" => {
                    submitted.initial_submission_event(&cmd, account, None, at);
                }
                "session" => owner.require_exchange_session = false,
                "policy" | "missing" => {}
                "changed_release_time" => command = Some(((at.as_u64() - 1).into(), age)),
                "stale" => {
                    let start = UnixNanos::from(at.as_u64() - age - 1);
                    estimate.observed_at = start;
                    command = Some((start, age * 2));
                }
                _ => unreachable!(),
            }
            owner.derivative_risk = (change != "missing").then_some(profile);
            let slot = owner
                .reserve_dispatch(&submitted, age, None, command)
                .await
                .unwrap();
            let error = owner
                .submit_after_admission(
                    submitted,
                    age,
                    Some(slot),
                    Some(price(estimate).unwrap()),
                    || panic!("invalid purchase reached publication"),
                )
                .await
                .unwrap_err();
            assert!(
                matches!(
                    (change, error.downcast_ref::<AdmissionDenied>()),
                    ("stale", Some(AdmissionDenied::Stale))
                ) || change != "stale"
                    && matches!(
                        error.downcast_ref::<AdmissionDenied>(),
                        Some(AdmissionDenied::Risk)
                    ),
                "{change}: {error:#}"
            );
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
        owner.derivative_risk = Some(risk.clone());
        let SubmissionRisk::PricedContract(priced) = price(quote).unwrap() else {
            panic!("expected priced purchase");
        };
        let expired = UnixNanos::from(at.as_u64() + age + 1);
        let stale = owner
            .recheck_priced_contract(*priced, &order, Some((at, age)), expired, age)
            .unwrap_err();
        assert!(matches!(
            stale.downcast_ref::<AdmissionDenied>(),
            Some(AdmissionDenied::Stale)
        ));
        let slot = owner
            .reserve_dispatch(&order, age, None, Some((at, age)))
            .await
            .unwrap();
        let error = owner
            .submit_after_admission(
                order.clone(),
                age,
                Some(slot),
                Some(price(quote).unwrap()),
                || anyhow::bail!("publication interrupted"),
            )
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "publication interrupted");
        assert_eq!(
            owner.verify_cancel_authority(cmd.command_id, now()).is_ok(),
            tif == TimeInForce::Day
        );
        assert!(owner.deny_contract_purchase(&cmd).is_err());
        drop(owner);
        let journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        assert!(journal.check_contract_command(client, &cmd, &item).is_err());
        assert_eq!(journal.pending(), vec![cmd.command_id]);
        assert_eq!(
            journal.order(cmd.command_id).unwrap().contract_submission(),
            Some(event)
        );
        assert!(journal.local_contracts().active());
        assert_eq!(
            journal.has_protective_exit(),
            triggers == ContractTriggers::Both
        );
    }

    #[rstest::rstest]
    #[case::option(OrderInstruction::LimitIoc, false, 0, 20)]
    #[case::future(OrderInstruction::LimitDay, true, 0, 20)]
    #[case::short(OrderInstruction::LimitIoc, true, 0, -20)]
    #[case::cover(OrderInstruction::LimitIoc, true, -20, 0)]
    #[case::exit(OrderInstruction::LimitIoc, false, 20, 0)]
    #[tokio::test]
    async fn derivative_admission_replays_after_lost_publication(
        #[case] instruction: OrderInstruction,
        #[case] future: bool,
        #[case] held: i64,
        #[case] projected: i64,
    ) {
        use nautilus_model::{
            financial::QuoteConvention,
            orders::{Order, OrderTestBuilder},
            types::{Price, Quantity},
        };
        use rust_decimal::Decimal;

        use crate::{
            orders::tests::fixture,
            production_risk::{AdmissionDenied, ProductionDerivativeRisk, tests::setup},
            provider::InstrumentFamily,
        };

        let (mut verified, mut terms) = fixture();
        verified.manifest.family = if future {
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::ONE,
            };
            InstrumentFamily::Future
        } else {
            InstrumentFamily::Option
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("profiled.jsonl");
        drop(OrderJournal::create(&path, "account").unwrap());
        let mut owner = SandboxOrderClient::reopen_class(
            &path,
            "account",
            "fixture".into(),
            10,
            Arc::new(TermsBook::new(vec![terms.clone()]).unwrap()),
        )
        .unwrap();
        let at = now();
        verified.observed_at = at;
        let age = 30_000_000_000;
        let side = if projected > held {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(side)
            .time_in_force(if instruction == OrderInstruction::LimitDay {
                TimeInForce::Day
            } else {
                TimeInForce::Ioc
            })
            .quantity(Quantity::from(20))
            .price(Price::from("100.00"))
            .build();
        let cmd =
            SubmitOrder::from_order(&native, native.trader_id(), None, None, UUID4::new(), at);
        let mut order = PreparedOrder::prepare(
            "account",
            cmd.command_id,
            cmd.client_order_id,
            &verified,
            &terms,
            side,
            instruction,
            20.into(),
            Some(100.into()),
            at,
            age,
        )
        .unwrap();
        let mut max_short_units = HashMap::new();

        if held < 0 || projected < 0 {
            order.short_strategy = Some(cmd.strategy_id);
            max_short_units.insert(order.instrument(), 20);
        }

        if held != 0 {
            order.reduction = Some((
                cmd.strategy_id,
                nautilus_common::cache::netting_position_id(order.instrument(), cmd.strategy_id),
            ));
        }
        let event = order.initial_submission_event(&cmd, owner.account_id().unwrap(), None, at);
        let (mut profile, _, _) = setup();
        profile.strategy_id = cmd.strategy_id;
        let seconds = at.as_u64() / 1_000_000_000;
        profile.day_start_secs = seconds - (seconds + 10_800) % 86_400;
        owner.derivative_risk = Some(ProductionDerivativeRisk {
            profile,
            max_short_units,
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 10,
        });
        let funding = DerivativeFunding {
            held,
            projected,
            debit: Decimal::new(90, 9),
            queue_debit: Decimal::new(100, 9),
            remaining: Decimal::new(10, 9),
            adjusted_equity_nanos: 902,
            fees_nanos: 1,
        };

        for change in [
            "missing",
            "debit",
            "queue",
            "free",
            "loss",
            "units",
            "direction",
        ] {
            let mut proof = funding.clone();
            match change {
                "debit" => proof.debit = Decimal::new(101, 9),
                "queue" => proof.queue_debit = Decimal::new(101, 9),
                "free" => proof.remaining = Decimal::new(9, 9),
                "loss" => proof.fees_nanos += 1,
                "units" => proof.projected = if projected < 0 { -30 } else { 30 },
                "direction" => proof.held = projected,
                "missing" => {}
                _ => unreachable!(),
            }
            let slot = owner
                .reserve_dispatch(&order, age, None, None)
                .await
                .unwrap();
            let error = owner
                .submit_after_admission(
                    order.clone(),
                    age,
                    Some(slot),
                    (change != "missing").then_some(SubmissionRisk::Derivative(proof)),
                    || panic!("invalid risk admission reached publication"),
                )
                .await
                .unwrap_err();
            assert!(
                matches!(
                    error.downcast_ref::<AdmissionDenied>(),
                    Some(AdmissionDenied::Risk)
                ),
                "{change}: {error:#}"
            );
            assert!(owner.journal().requests().is_empty());
        }

        let slot = owner
            .reserve_dispatch(&order, age, None, None)
            .await
            .unwrap();
        let error = owner
            .submit_after_admission(
                order.clone(),
                age,
                Some(slot),
                Some(SubmissionRisk::Derivative(funding)),
                || anyhow::bail!("publication interrupted"),
            )
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "publication interrupted");
        drop(owner);

        let journal = OrderJournal::reopen(&path, "account").unwrap();
        assert_eq!(journal.pending(), vec![cmd.command_id]);
        let retained = journal.order(cmd.command_id).unwrap();
        assert_eq!(retained.direct_submission(), Some(event));
        assert_eq!(
            retained.request_body().unwrap(),
            order.request_body().unwrap()
        );
        drop(journal);

        let json = OrderJournal::read_derivative_admissions_json(&path, "account", None).unwrap();
        let rows: Vec<serde_json::Value> = serde_json::from_str(&json).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["client_order_id"], cmd.client_order_id.to_string());
        assert_eq!(rows[0]["admission"]["request"], cmd.command_id.to_string());
        assert_eq!(rows[0]["admission"]["funding"]["projected"], projected);
        assert_eq!(rows[0]["admission"]["funding"]["fees_nanos"], 1);

        let original = std::fs::read_to_string(&path).unwrap();
        for (field, invalid) in [
            ("adjusted_equity_nanos", 901),
            ("projected", if projected < 0 { -10 } else { 10 }),
            ("max_order_units", 10),
            ("day_start_secs", 75600),
            ("min_free_rub_nanos", 11),
            ("max_batch_debit_rub_nanos", 99),
        ] {
            let mut lines = original.lines().map(str::to_owned).collect::<Vec<_>>();
            let last = lines.last_mut().unwrap();
            let record: serde_json::Value = serde_json::from_str(last).unwrap();
            let evidence = &record["DerivativeSubmit"]["admission"];
            let previous = match field {
                "adjusted_equity_nanos" | "projected" => &evidence["funding"][field],
                "max_order_units" => &evidence["risk"]["profile"]["limits"]["TEST.MOEX"][field],
                "day_start_secs" => &evidence["risk"]["profile"][field],
                _ => &evidence["risk"][field],
            };
            assert!(previous.is_number());
            *last = last.replace(
                &format!("\"{field}\":{previous}"),
                &format!("\"{field}\":{invalid}"),
            );
            std::fs::write(&path, lines.join("\n") + "\n").unwrap();
            assert!(OrderJournal::reopen(&path, "account").is_err(), "{field}");
        }
    }

    #[rstest::rstest]
    fn derivative_admission_list_quantities_survive_restart(#[values(false, true)] future: bool) {
        use nautilus_model::{financial::QuoteConvention, identifiers::ClientId};
        use rust_decimal::Decimal;

        use crate::{
            order_list,
            orders::{BrokerOrderStatus, tests::fixture},
            production_risk::{ProductionDerivativeRisk, tests::setup},
            provider::InstrumentFamily,
        };

        let (mut verified, mut terms) = fixture();
        verified.manifest.family = if future {
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::ONE,
            };
            InstrumentFamily::Future
        } else {
            InstrumentFamily::Option
        };
        let (mut profile, _, at) = setup();
        verified.observed_at = at;
        let client = ClientId::from("TBANK");
        let (cache, list) = order_list::tests::cash_pair(client, terms.instrument);
        let legs = order_list::list_commands(
            &cache,
            Environment::Sandbox,
            client,
            list.trader_id,
            terms.instrument,
            &list,
        )
        .unwrap();
        profile.strategy_id = list.strategy_id;
        profile
            .limits
            .get_mut(&terms.instrument)
            .unwrap()
            .max_position_units = 50;
        let risk = ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 10,
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("list.jsonl");
        let journal = OrderJournal::create(&path, "account").unwrap();
        journal
            .retain_list_admission(&cache, client, &legs, &verified)
            .unwrap();
        drop(journal);

        for (index, cmd) in legs.iter().enumerate() {
            let mut journal = OrderJournal::reopen(&path, "account").unwrap();
            let mut order = PreparedOrder::prepare(
                "account",
                cmd.command_id,
                cmd.client_order_id,
                &verified,
                &terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                20.into(),
                Some(Decimal::new(10025, 2)),
                at,
                100,
            )
            .unwrap();
            order.initial_submission_event(
                cmd,
                Environment::Sandbox.account_id("account").unwrap(),
                None,
                at,
            );

            if index == 0 {
                order_list::retain_tail(&mut order, &[Arc::new(legs[1].clone())]);
            }
            let proof = |risk: &ProductionDerivativeRisk, projected| {
                DerivativeAdmission::new(
                    risk,
                    &order,
                    DerivativeFunding {
                        held: 0,
                        projected,
                        debit: Decimal::new(90, 9),
                        queue_debit: Decimal::ZERO,
                        remaining: Decimal::new(10, 9),
                        adjusted_equity_nanos: 902,
                        fees_nanos: 1,
                    },
                    at,
                )
                .unwrap()
            };
            let before = std::fs::read(&path).unwrap();

            for projected in [30, 50] {
                assert!(
                    journal
                        .admit_derivative(order.clone(), proof(&risk, projected))
                        .is_err()
                );
            }

            if index != 0 {
                let mut changed = risk.clone();
                changed.max_batch_debit_rub_nanos += 1;
                let error = journal
                    .admit_derivative(order.clone(), proof(&changed, 40))
                    .unwrap_err();
                assert!(error.is::<crate::production_risk::AdmissionDenied>());
                let copy = dir.path().join("cancelled.jsonl");
                std::fs::write(&copy, &before).unwrap();
                let mut cancelled = OrderJournal::reopen(&copy, "account").unwrap();
                let mut observation = cancelled.latest(legs[0].command_id).unwrap().clone();
                observation.status = BrokerOrderStatus::Cancelled;
                cancelled.observe(observation).unwrap();
                assert!(cancelled.pending().is_empty());
                let prior = std::fs::read(&copy).unwrap();
                assert!(cancelled.admit_submit(order.clone()).is_err());
                assert!(
                    cancelled
                        .admit_derivative(order.clone(), proof(&risk, 20))
                        .is_err()
                );
                assert_eq!(std::fs::read(&copy).unwrap(), prior);
            }
            assert_eq!(std::fs::read(&path).unwrap(), before);
            journal
                .admit_derivative(order.clone(), proof(&risk, 40))
                .unwrap();
            // Simulate a crash before the broker observation. A canonical
            // record with an altered projection must fail on read as well.
            let original = std::fs::read_to_string(&path).unwrap();
            let copy = dir.path().join("changed.jsonl");
            let (prefix, submit) = original.trim_end().rsplit_once('\n').unwrap();
            let changed = submit.replace(r#""projected":40"#, r#""projected":50"#);
            assert_ne!(changed, submit);
            std::fs::write(&copy, format!("{prefix}\n{changed}\n")).unwrap();
            let error = OrderJournal::reopen(&copy, "account").unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("derivative admission differs from working exposure")
            );

            journal
                .observe(BrokerOrderObservation {
                    request_id: order.request_id(),
                    venue_order_id: format!("venue-{index}"),
                    status: BrokerOrderStatus::New,
                    lots_requested: 2,
                    lots_executed: 0,
                    actual_commission: None,
                    stages: Vec::new(),
                    observed_at: at,
                    order_date: Some(at),
                })
                .unwrap();
        }
        let recovered = OrderJournal::reopen(&path, "account").unwrap();
        assert_eq!(recovered.pending().len(), 2);

        for id in recovered.pending() {
            let member = recovered.order(id).unwrap();
            assert_eq!(
                recovered.derivative_day_owner(member).unwrap(),
                Some(list.strategy_id)
            );
        }
    }

    #[rstest::rstest]
    #[case::future(false, true)]
    #[case::option(false, false)]
    #[case::future_list(true, true)]
    #[case::option_list(true, false)]
    fn derivative_admission_rechecks_working_peers_after_reopen(
        #[case] list: bool,
        #[case] future: bool,
    ) {
        use nautilus_model::{
            financial::QuoteConvention,
            orders::{Order, OrderTestBuilder},
            types::{Price, Quantity},
        };
        use rust_decimal::Decimal;

        use crate::{
            orders::{BrokerOrderStatus, tests::fixture},
            production_risk::{AdmissionDenied, ProductionDerivativeRisk, tests::setup},
            provider::InstrumentFamily,
        };

        let (mut verified, mut terms) = fixture();
        verified.manifest.family = if future {
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::ONE,
            };
            InstrumentFamily::Future
        } else {
            InstrumentFamily::Option
        };
        let (mut profile, _, at) = setup();
        verified.observed_at = at;
        let observed_at = UnixNanos::from(at.as_u64() + 1);
        let prepare = |id: &str| {
            let mut builder = OrderTestBuilder::new(OrderType::Limit);
            builder
                .instrument_id(terms.instrument)
                .client_order_id(ClientOrderId::from(id))
                .side(OrderSide::Buy)
                .time_in_force(TimeInForce::Day)
                .quantity(Quantity::from(10))
                .price(Price::from("100.00"));
            if list {
                builder.order_list_id(OrderListId::from("LIST"));
            }
            let native = builder.build();
            let cmd =
                SubmitOrder::from_order(&native, native.trader_id(), None, None, UUID4::new(), at);
            let mut order = PreparedOrder::prepare(
                "account",
                cmd.command_id,
                cmd.client_order_id,
                &verified,
                &terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                10.into(),
                Some(100.into()),
                at,
                100,
            )
            .unwrap();
            order.initial_submission_event(
                &cmd,
                Environment::Sandbox.account_id("account").unwrap(),
                None,
                at,
            );
            (order, cmd)
        };
        let (mut first, head) = prepare("O-1");
        let (second, tail) = prepare("O-2");
        if list {
            crate::order_list::retain_tail(&mut first, &[Arc::new(tail)]);
        }
        profile.strategy_id = head.strategy_id;
        let risk = ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 10,
        };
        let proof = |order: &PreparedOrder, projected, time| {
            DerivativeAdmission::new(
                &risk,
                order,
                DerivativeFunding {
                    held: 0,
                    projected,
                    debit: Decimal::new(90, 9),
                    queue_debit: Decimal::ZERO,
                    remaining: Decimal::new(10, 9),
                    adjusted_equity_nanos: 902,
                    fees_nanos: 1,
                },
                time,
            )
            .unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peers.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let (projected, invalid) = if list { (20, 10) } else { (10, 20) };
        assert!(
            journal
                .admit_derivative(first.clone(), proof(&first, invalid, at))
                .is_err()
        );
        journal
            .admit_derivative(first.clone(), proof(&first, projected, at))
            .unwrap();
        let mut observation = BrokerOrderObservation {
            request_id: first.request_id(),
            venue_order_id: "venue-first".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 1,
            lots_executed: 0,
            actual_commission: None,
            stages: Vec::new(),
            observed_at,
            order_date: Some(at),
        };
        journal.observe(observation.clone()).unwrap();
        drop(journal);
        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        let before = std::fs::read(&path).unwrap();
        let error = journal.admit_submit(second.clone()).unwrap_err();
        assert!(matches!(
            error.downcast_ref::<AdmissionDenied>(),
            Some(AdmissionDenied::Risk)
        ));

        for invalid in [proof(&second, 10, observed_at), proof(&second, 20, at)] {
            assert!(journal.admit_derivative(second.clone(), invalid).is_err());
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let copy = dir.path().join("cancel.jsonl");
        std::fs::write(&copy, before).unwrap();
        let mut cancelling = OrderJournal::reopen(&copy, "account").unwrap();
        cancelling
            .admit_cancel(UUID4::new(), first.request_id(), observed_at)
            .unwrap();
        assert!(cancelling.has_profiled_working_orders());
        observation.status = BrokerOrderStatus::Cancelled;
        observation.observed_at = UnixNanos::from(at.as_u64() + 2);
        cancelling.observe(observation).unwrap();
        assert!(!cancelling.has_profiled_working_orders());

        journal
            .admit_derivative(second.clone(), proof(&second, 20, observed_at))
            .unwrap();
        drop(journal);
        assert_eq!(
            OrderJournal::reopen(&path, "account")
                .unwrap()
                .pending()
                .len(),
            2
        );
    }

    #[rstest::rstest]
    #[case::future(false, true)]
    #[case::option(false, false)]
    #[case::future_list(true, true)]
    #[case::option_list(true, false)]
    fn derivative_replacement_replays_each_revision_with_its_own_risk(
        #[case] list: bool,
        #[case] future: bool,
    ) {
        use nautilus_model::{
            financial::QuoteConvention,
            orders::{Order, OrderTestBuilder},
            types::{Price, Quantity},
        };
        use rust_decimal::Decimal;

        use crate::{
            orders::{BrokerOrderStatus, tests::fixture},
            production_risk::{ProductionDerivativeRisk, tests::setup},
            provider::InstrumentFamily,
        };

        let (mut verified, mut terms) = fixture();
        verified.manifest.family = if future {
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::ONE,
            };
            InstrumentFamily::Future
        } else {
            InstrumentFamily::Option
        };
        let (mut profile, _, at) = setup();
        verified.observed_at = at;
        let mut builder = OrderTestBuilder::new(OrderType::Limit);
        builder
            .instrument_id(terms.instrument)
            .side(OrderSide::Buy)
            .time_in_force(TimeInForce::Day)
            .quantity(Quantity::from(20))
            .price(Price::from("100.00"));
        let list_id = OrderListId::from("LIST");
        if list {
            builder.order_list_id(list_id);
        }
        let native = builder.build();
        let cmd =
            SubmitOrder::from_order(&native, native.trader_id(), None, None, UUID4::new(), at);
        profile.strategy_id = cmd.strategy_id;
        let risk = ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 10,
        };
        let funding = |projected| DerivativeFunding {
            held: 0,
            projected,
            debit: Decimal::new(90, 9),
            queue_debit: Decimal::ZERO,
            remaining: Decimal::new(10, 9),
            adjusted_equity_nanos: 902,
            fees_nanos: 1,
        };
        let prepare = |id, units: i64, price: i64, time| {
            PreparedOrder::prepare(
                "account",
                id,
                cmd.client_order_id,
                &verified,
                &terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                units.into(),
                Some(price.into()),
                time,
                100,
            )
            .unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("revisions.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let mut original = prepare(cmd.command_id, 20, 100, at);
        let event = original.initial_submission_event(
            &cmd,
            Environment::Sandbox.account_id("account").unwrap(),
            None,
            at,
        );
        let admission = DerivativeAdmission::new(&risk, &original, funding(20), at).unwrap();
        journal
            .admit_derivative(original.clone(), admission)
            .unwrap();
        let instant = |offset: u64| UnixNanos::from(at.as_u64() + offset);
        let mut observed = BrokerOrderObservation {
            request_id: cmd.command_id,
            venue_order_id: "venue-original".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 2,
            lots_executed: 0,
            actual_commission: None,
            stages: Vec::new(),
            observed_at: instant(2),
            order_date: Some(instant(1)),
        };
        journal.observe(observed.clone()).unwrap();
        let mut target = cmd.command_id;

        for step in 0..2_u64 {
            let offset = 3 + step * 10;
            let time = instant(offset);
            let request = UUID4::new();
            let revised = prepare(request, 10, 99 - i64::try_from(step).unwrap(), time);
            let reduction = (list && step == 0).then_some((list_id, native.init_id()));
            let proof = |prior, units| {
                DerivativeAdmission::for_replacement(
                    &risk,
                    &revised,
                    funding(units),
                    time,
                    prior,
                    &original,
                )
                .unwrap()
            };
            let before = std::fs::read(&path).unwrap();

            for wrong in [proof(UUID4::new(), 10), proof(target, 20)] {
                assert!(
                    journal
                        .admit_derivative_replace(target, revised.clone(), reduction, wrong)
                        .is_err()
                );
            }
            assert_eq!(std::fs::read(&path).unwrap(), before);
            journal
                .admit_derivative_replace(target, revised.clone(), reduction, proof(target, 10))
                .unwrap();
            drop(journal);
            journal = OrderJournal::reopen(&path, "account").unwrap();
            let submissions = journal.order_submissions().unwrap();
            assert_eq!(submissions.len(), 1);
            let row = &submissions[0];
            assert_eq!(row.submitted, Some(event));
            assert_eq!(row.initial_request_id, cmd.command_id);
            assert_eq!(row.request_id, target);
            assert_eq!(row.pending_replacement_id, Some(request));
            assert_eq!(row.order_list_id, list.then_some(list_id));
            assert!(event.causation_id.is_some());
            assert_eq!(row.release_id(), None);
            assert_eq!(journal.unconfirmed_replacement(), Some(request));
            assert_eq!(journal.replacement_target(request), Some(target));
            assert!(journal.requires_derivative_admission(request));
            assert_eq!(journal.submission_intent(request).unwrap(), &original);
            observed.status = BrokerOrderStatus::Cancelled;
            observed.observed_at = instant(offset + 1);
            journal.observe(observed.clone()).unwrap();
            observed.request_id = request;
            observed.venue_order_id = format!("venue-{step}");
            observed.lots_requested = 1;
            observed.status = BrokerOrderStatus::New;
            observed.order_date = Some(instant(offset + 2));
            observed.observed_at = instant(offset + 3);
            journal.observe(observed.clone()).unwrap();
            journal.confirm_replace(request).unwrap();
            target = request;
        }
        drop(journal);
        let mut owner = SandboxOrderClient::reopen_class(
            &path,
            "account",
            "fixture".into(),
            10,
            Arc::new(TermsBook::new(vec![terms.clone()]).unwrap()),
        )
        .unwrap();
        let revised = prepare(UUID4::new(), 10, 97, instant(30));
        let before = std::fs::read(&path).unwrap();
        assert!(
            owner
                .admit_replacement(target, revised.clone(), None, None, instant(31))
                .is_err()
        );
        owner.derivative_risk = Some(risk);
        let mut insufficient = funding(10);
        insufficient.remaining = Decimal::ZERO;

        for (proof, checked) in [
            (None, instant(31)),
            (Some(insufficient), instant(31)),
            (Some(funding(10)), instant(29)),
            (Some(funding(10)), instant(86_400_000_000_000)),
        ] {
            assert!(
                owner
                    .admit_replacement(target, revised.clone(), None, proof, checked)
                    .is_err()
            );
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
        owner
            .admit_replacement(target, revised, None, Some(funding(10)), instant(31))
            .unwrap();
        drop(owner);

        let rows: Vec<serde_json::Value> = serde_json::from_str(
            &OrderJournal::read_derivative_admissions_json(&path, "account", None).unwrap(),
        )
        .unwrap();
        assert_eq!(rows.len(), 4);
        for row in rows {
            assert_eq!(row["initial_request_id"], cmd.command_id.to_string());
            assert_eq!(row["source"], if list { "order_list" } else { "direct" });
            assert!(row["release_id"].is_null());
            let admission = &row["admission"];
            assert_eq!(admission["submission"], event.event_id.to_string());
            if admission["request"] == cmd.command_id.to_string() {
                assert!(admission.get("replacement_target").is_none());
            } else {
                assert!(admission["replacement_target"].is_string());
                assert_eq!(admission["units"], 10);
            }
        }
        let bytes = std::fs::read_to_string(&path).unwrap();
        for (field, invalid) in [
            ("replacement_target", serde_json::json!(UUID4::new())),
            ("submission", serde_json::json!(UUID4::new())),
            ("units", serde_json::json!(20)),
        ] {
            let mut rows = bytes.lines().map(str::to_owned).collect::<Vec<_>>();
            let row = rows
                .iter_mut()
                .rev()
                .find(|line| line.contains("DerivativeReplace"))
                .unwrap();
            let mut record: serde_json::Value = serde_json::from_str(row).unwrap();
            record["DerivativeReplace"]["admission"][field] = invalid;
            *row = serde_json::to_string(&record).unwrap();
            std::fs::write(&path, rows.join("\n") + "\n").unwrap();
            assert!(OrderJournal::reopen(&path, "account").is_err(), "{field}");
        }
    }

    #[tokio::test]
    async fn list_age_expiry_after_pacing_denies_before_durable_submission() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cash.journal");
        let mut owner = SandboxOrderClient::create(&path, "account", "fixture".into(), 10).unwrap();
        let (mut verified, terms) = crate::orders::tests::fixture();
        let at = now();
        verified.observed_at = at;
        let age = 30_000_000_000;
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("client"),
            &verified,
            &terms,
            OrderSide::Buy,
            crate::orders::OrderInstruction::LimitDay,
            20.into(),
            Some(100.into()),
            at,
            age,
        )
        .unwrap();
        let mut slot = owner
            .reserve_dispatch(&order, age, None, Some((at, age)))
            .await
            .unwrap();
        assert_eq!(slot.command, Some((at, age)));
        // Simulate an expired list while the preparation remains current.
        slot.command = Some((1.into(), 1));
        order.dispatch_time_left(now(), age, None).unwrap();
        let error = owner
            .submit_after_admission(order, age, Some(slot), None, || {
                panic!("expired commands cannot publish Submitted")
            })
            .await
            .unwrap_err();
        assert!(error.is::<crate::orders::CommandTimeError>());
        assert!(error.is::<crate::production_risk::AdmissionDenied>());
        assert!(owner.journal().requests().is_empty());
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn interrupted_cancel_pacing_leaves_no_intent_after_restart(
        #[values(false, true)] production: bool,
    ) {
        use nautilus_model::orders::Order;

        use crate::recovery::tests::{reopen_working, working_journal, working_pair};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("orders.journal");
        let mut journal = working_journal(&path, production);
        let pair = working_pair(&mut journal, true);
        let (target, order) = &pair.snapshots[0];
        let command = UUID4::new();
        drop(journal);
        let before = std::fs::read(&path).unwrap();
        let open = || reopen_working(&path, production, order.strategy_id(), 2);
        let mut owner = open();
        let gate = owner.client.reserve_order().await;
        tokio::select! {
            biased;
            _ = owner.cancel(command, *target) => panic!("cancel bypassed pacing"),
            () = tokio::task::yield_now() => {}
        }
        drop(gate);
        drop(owner);
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let mut owner = open();
        assert!(owner.journal.cancel_undispatched(
            order.client_order_id(),
            order.venue_order_id().unwrap(),
            command
        ));
        owner.journal.admit_cancel(command, *target, now()).unwrap();
        let retained = std::fs::read(&path).unwrap();
        let _gate = owner.client.reserve_order().await;
        tokio::select! {
            biased;
            result = owner.cancel(UUID4::new(), *target) => assert!(result.is_err()),
            () = tokio::task::yield_now() => panic!("retained cancel waited for another send")
        }
        assert_eq!(std::fs::read(&path).unwrap(), retained);
    }

    #[tokio::test]
    async fn pacing_timeout_never_emits_submission_or_leaves_an_unresolved_intent() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cash.journal");
        let mut owner = SandboxOrderClient::create(&path, "account", "fixture".into(), 10).unwrap();
        let first = owner.client.reserve_order().await;
        first.verify(&owner.client.clone()).unwrap();
        let foreign = TBankClient::new(Environment::Production, "fixture".into(), 10).unwrap();
        assert!(first.verify(&foreign).is_err());
        let (mut verified, terms) = crate::orders::tests::fixture();
        let at = now();
        verified.observed_at = at;
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("client"),
            &verified,
            &terms,
            OrderSide::Buy,
            crate::orders::OrderInstruction::LimitDay,
            20.into(),
            Some(100.into()),
            at,
            1_000_000_000,
        )
        .unwrap();
        let error = owner
            .submit_after_admission(order, 25_000_000, None, None, || {
                panic!("a pacing timeout cannot publish Submitted")
            })
            .await
            .unwrap_err();
        assert!(error.is::<crate::production_risk::AdmissionDenied>());
        assert!(owner.journal().requests().is_empty());
        drop(owner);
        let reopened = SandboxOrderClient::reopen(&path, "account", "fixture".into(), 10).unwrap();
        assert!(reopened.journal().requests().is_empty());
    }

    #[tokio::test]
    async fn stale_preparation_denies_before_any_durable_submission() {
        let order = crate::orders::tests::prepared();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cash.journal");
        let mut owner =
            SandboxOrderClient::create(&path, order.account(), "fixture".to_owned().into(), 10)
                .unwrap();
        let err = owner
            .submit_after_admission(order, 1, None, None, || panic!("unexpected admission"))
            .await
            .unwrap_err();
        assert!(matches!(
            err.downcast_ref::<crate::production_risk::AdmissionDenied>(),
            Some(crate::production_risk::AdmissionDenied::Stale)
        ));
        assert!(owner.journal().requests().is_empty());
    }

    #[rstest::rstest]
    fn production_order_query_uses_the_broker_date_or_an_archived_utc_day() {
        let day = 86_400_000_000_000_u64;
        let prepared = UnixNanos::from(day + 100);
        let broker = UnixNanos::from(day + 20);
        assert_eq!(
            production_order_query_date(None, prepared, (day + 200).into()),
            None
        );
        assert_eq!(
            production_order_query_date(Some(broker), prepared, (day + 200).into()),
            Some(broker)
        );
        assert_eq!(
            production_order_query_date(None, prepared, (2 * day).into()),
            Some(day.into())
        );
    }
}

//! Bounded broker operation collection and strict terminal fill matching.
//! Read-only RPCs; no retries of mutating calls and no inference of missing costs.

use std::{collections::HashSet, time::Duration};

use anyhow::Context;
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    financial::TermsBook,
    identifiers::{ClientId, ClientOrderId},
    reports::ExecutionFeeCorrectionDraft,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    order_journal::OrderJournal,
    orders::{BrokerFillStage, BrokerOrderObservation, PreparedOrder},
    provider::VerifiedInstrument,
    reports::{MatchedCosts, SandboxCommissionAudit},
    tbank::TBankClient,
};

const PAGE_SIZE: u32 = 100;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    has_next: bool,
    next_cursor: String,
    items: Vec<Value>,
}

impl Page {
    fn validate(&self, cursors: &mut HashSet<String>) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.items.len() <= PAGE_SIZE as usize,
            "oversized operation page"
        );

        if self.has_next {
            anyhow::ensure!(
                !self.next_cursor.is_empty()
                    && self.next_cursor.trim() == self.next_cursor
                    && cursors.insert(self.next_cursor.clone()),
                "missing or repeated operations cursor"
            );
        } else {
            anyhow::ensure!(
                self.next_cursor.is_empty(),
                "unexpected terminal operations cursor"
            );
        }
        Ok(())
    }
}

fn operation_start(order: &PreparedOrder) -> nautilus_core::UnixNanos {
    order
        .prepared_at()
        .as_u64()
        .saturating_sub(crate::orders::MAX_BROKER_CLOCK_LAG_NS)
        .into()
}

// Compare before projecting to money and fills. A replacement posting can
// preserve both the debit ID and amount while changing its timestamp.
fn stable_sandbox_posting(
    first: (Value, Option<Value>),
    second: &(Value, Option<Value>),
) -> anyhow::Result<(Value, Option<Value>)> {
    anyhow::ensure!(&first == second, "unstable sandbox commission audit");
    Ok(first)
}

impl OrderJournal {
    pub(crate) fn retain_disputed_sandbox_trades(
        &mut self,
        request: UUID4,
        verified: &VerifiedInstrument,
        first: (Value, Option<Value>),
        second: &(Value, Option<Value>),
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;
        anyhow::ensure!(
            self.production_instrument().is_none()
                && self.matched_costs(request).is_none()
                && self.unconfirmed_replacement().is_none(),
            "disputed trade requires stable unmatched sandbox evidence"
        );
        let mut obs = self
            .latest(request)
            .context("missing sandbox observation")?
            .clone();
        anyhow::ensure!(
            obs.status.is_terminal() && obs.lots_executed > 0,
            "expected terminal sandbox order with executions"
        );
        let (operation, debit) = stable_sandbox_posting(first, second)?;
        let debit = debit.context("missing disputed sandbox debit")?;
        let (audit, stages) =
            self.audit_sandbox_execution(request, verified, operation, Some(&debit))?;
        anyhow::ensure!(
            audit.order_fee_rub_nanos != audit.posted_fee_rub_nanos,
            "sandbox fee discrepancy no longer present"
        );

        if !self.has_complete_execution_prefix(request)? {
            obs.stages = stages;
            self.observe(obs)?;
        }
        Ok(())
    }

    // Diagnostic only. Sparse order states can be completed from a verified
    // operation even when the journal cannot authorize a settlement.
    pub(crate) fn audit_sandbox_execution(
        &self,
        request: UUID4,
        verified: &VerifiedInstrument,
        operation: Value,
        debit: Option<&Value>,
    ) -> anyhow::Result<(SandboxCommissionAudit, Vec<BrokerFillStage>)> {
        let order = self.order(request).context("missing sandbox order")?;
        let prior = self
            .latest(request)
            .context("missing sandbox observation")?;
        let matched = self.matched_costs(request);
        let (audit, stages) = crate::reports::audit_sandbox_commission(
            order,
            prior,
            verified,
            operation,
            debit,
            self.execution_conflict().is_some(),
            matched,
        )?;
        let retained = self.stages(request).context("missing sandbox stages")?;
        crate::reports::verify_execution_prefix_extension(&retained, &stages)?;
        self.verify_private_spot_stages(request, &stages, verified, matched)?;
        Ok((audit, stages))
    }
}

// A per-RPC timeout cannot bound two paginated reads. Check elapsed time
// again after polling because synchronous replay can overrun a Tokio timer.
pub(crate) async fn bounded_sandbox_audit<T>(
    max_age_ns: u64,
    audit: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    anyhow::ensure!(
        (1..=120_000_000_000).contains(&max_age_ns),
        "invalid sandbox audit age"
    );
    let budget = Duration::from_nanos(max_age_ns);
    let start = tokio::time::Instant::now();
    let result = tokio::time::timeout(budget, audit)
        .await
        .context("sandbox audit timed out")??;
    anyhow::ensure!(
        start.elapsed() <= budget,
        "sandbox audit exceeded age limit"
    );
    Ok(result)
}

impl crate::execution_client::TBankSandboxExecutionConfig {
    /// Recheck a sandbox fee discrepancy against two fresh broker observations.
    /// The first verified proof is appended to the stopped journal. This leaves
    /// the account quarantined and does not apply the proposed changes.
    ///
    /// # Errors
    /// Returns an error if the journal, listing or broker evidence is unavailable,
    /// ambiguous, stale or inconsistent with a fee-only correction.
    pub async fn refresh_fee_correction(
        &self,
        client_id: ClientId,
    ) -> anyhow::Result<ExecutionFeeCorrectionDraft> {
        bounded_sandbox_audit(
            self.max_age_ns,
            Box::pin(async {
                let config = &self.reconciliation;
                let mut owner = crate::execution::SandboxOrderClient::reopen(
                    &config.journal_path,
                    &config.broker_account,
                    config.token.clone(),
                    config.timeout_secs,
                )?;
                owner
                    .refresh_fee_correction_draft(
                        &config.instruments,
                        client_id,
                        config.max_operation_pages,
                    )
                    .await?
                    .context("no quarantined execution conflict")
            }),
        )
        .await
    }

    /// Compare a terminal share or fund order with its posted operation and fee debit.
    /// Without an order ID, inspect the quarantined request. Requires a stopped node.
    /// The audit holds a read-only journal lock and never promotes either fee to final.
    ///
    /// # Errors
    /// Returns an error if identity, quantity, trade economics or debit evidence is missing,
    /// inconsistent or changes between two independent broker reads.
    pub async fn audit_order_commission(
        &self,
        client_order_id: Option<ClientOrderId>,
    ) -> anyhow::Result<crate::reports::SandboxCommissionAudit> {
        bounded_sandbox_audit(
            self.max_age_ns,
            Box::pin(self.read_order_commission(client_order_id)),
        )
        .await
    }

    async fn read_order_commission(
        &self,
        client_order_id: Option<ClientOrderId>,
    ) -> anyhow::Result<SandboxCommissionAudit> {
        use crate::tbank::Environment;
        let config = &self.reconciliation;
        let journal =
            OrderJournal::read_scoped(&config.journal_path, &config.broker_account, None)?;
        let request = match client_order_id {
            Some(id) => journal
                .request_for_client(id)
                .context("unknown sandbox client order")?,
            None => {
                journal
                    .execution_conflict_review()?
                    .context("no quarantined execution")?
                    .request_id
            }
        };
        let order = journal.order(request).context("missing order")?;
        let prior = journal
            .latest(request)
            .context("missing retained order state")?;
        anyhow::ensure!(
            prior.status.is_terminal()
                && prior.lots_executed > 0
                && order.account() == config.broker_account,
            "audit requires a retained terminal execution"
        );
        let mut listings = config
            .instruments
            .iter()
            .filter(|v| order.matches_listing(v));
        let verified = listings
            .next()
            .context("missing verified sandbox listing")?;
        anyhow::ensure!(listings.next().is_none(), "ambiguous sandbox listing");
        let client = TBankClient::new(
            Environment::Sandbox,
            config.token.clone(),
            config.timeout_secs,
        )?;
        let checked = recheck_sandbox_execution(
            &client,
            &journal,
            order,
            prior,
            verified,
            config.max_operation_pages,
        )
        .await?;
        Ok(checked.audit)
    }
}

pub(crate) struct CheckedSandboxExecution {
    pub(crate) observations: [BrokerOrderObservation; 2],
    pub(crate) audit: SandboxCommissionAudit,
    pub(crate) stages: Vec<BrokerFillStage>,
    pub(crate) operation: Value,
}

pub(crate) async fn recheck_sandbox_execution(
    client: &TBankClient,
    journal: &OrderJournal,
    order: &PreparedOrder,
    prior: &BrokerOrderObservation,
    verified: &VerifiedInstrument,
    max_pages: usize,
) -> anyhow::Result<CheckedSandboxExecution> {
    use crate::tbank::Environment;
    anyhow::ensure!(
        client.environment() == Environment::Sandbox && journal.production_instrument().is_none(),
        "expected sandbox commission scope"
    );
    let request = order.request_id();
    let read = || async {
        let raw = client.order_state(order.query_body()).await?;
        if order.is_cash_immediate_limit() {
            order.verify_immediate_limit(&raw, Environment::Sandbox)?;
        }
        let at = get_atomic_clock_realtime().get_time_ns();
        let observation = BrokerOrderObservation::decode(order, raw, at)?;
        observation.follows(prior)?;
        anyhow::ensure!(
            observation.actual_commission == prior.actual_commission,
            "sandbox order commission changed since journal observation"
        );
        let posting = sandbox_operation_and_fee(client, order, &observation, max_pages).await?;
        Ok::<_, anyhow::Error>((observation, posting))
    };
    let (first, posting) = read().await?;
    let (second, repeated) = read().await?;
    second.follows(&first)?;
    anyhow::ensure!(
        first.order_date == second.order_date,
        "unstable sandbox commission audit"
    );
    let (operation, debit) = stable_sandbox_posting(posting, &repeated)?;
    let (audit, stages) =
        journal.audit_sandbox_execution(request, verified, operation.clone(), debit.as_ref())?;

    for observation in [&first, &second] {
        crate::reports::verify_execution_prefix(order, observation, &stages)?;
    }
    Ok(CheckedSandboxExecution {
        observations: [first, second],
        audit,
        stages,
        operation,
    })
}

// A zero reported on the order does not explain an absent Operations
// commission. A dated order read must confirm every fee and trade.
fn fund_waiver_query(
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    verified: &VerifiedInstrument,
    operation: &Value,
    debit: Option<&Value>,
) -> anyhow::Result<Option<Value>> {
    if verified.manifest.family != crate::provider::InstrumentFamily::Fund
        || !observation.status.is_terminal()
        || !observation
            .actual_commission
            .is_some_and(|fee| fee.amount_nanos == 0)
    {
        return Ok(None);
    }
    anyhow::ensure!(
        operation["id"] == observation.venue_order_id,
        "fund operation identity mismatch"
    );
    anyhow::ensure!(
        debit.is_none(),
        "zero fund commission conflicts with an executed debit"
    );

    if operation
        .get("commission")
        .is_some_and(|fee| !fee.is_null())
    {
        return Ok(None);
    }
    let date = observation
        .order_date
        .context("missing broker date for fund fee verification")?;
    let mut query = order.query_body();
    query["orderDate"] = json!(date.to_datetime_utc().to_string());
    Ok(Some(query))
}

async fn dated_fund_state(
    client: &TBankClient,
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    verified: &VerifiedInstrument,
    operation: &Value,
    debit: Option<&Value>,
) -> anyhow::Result<Option<Value>> {
    if client.environment() == crate::tbank::Environment::Production
        && let Some(query) = fund_waiver_query(order, observation, verified, operation, debit)?
    {
        return Ok(Some(client.order_state(query).await?));
    }
    Ok(None)
}

impl OrderJournal {
    pub(crate) async fn recover_production_spot_stages(
        &mut self,
        client: &TBankClient,
        id: UUID4,
        verified: &VerifiedInstrument,
        max_pages: usize,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            client.environment() == crate::tbank::Environment::Production
                && self.production_instrument().is_some()
                && !self.private_trades_for(id)?.is_empty(),
            "production recovery requires retained private trades"
        );
        let order = self.order(id).context("unknown production spot order")?;
        let obs = self
            .latest(id)
            .context("missing production spot observation")?;
        let rows = account_operations(
            client,
            order.account(),
            operation_start(order),
            obs.observed_at,
            max_pages,
        )
        .await?;
        let operation = rows
            .iter()
            .find(|row| row["id"] == obs.venue_order_id)
            .context("missing production spot operation")?;
        let debit = rows.iter().find(|row| {
            row["parentOperationId"] == operation["id"]
                && row["type"] == "OPERATION_TYPE_BROKER_FEE"
        });
        let dated = dated_fund_state(client, order, obs, verified, operation, debit).await?;
        self.retain_production_spot_stages(id, verified, rows, dated.as_ref())
    }

    fn retain_production_spot_stages(
        &mut self,
        id: UUID4,
        verified: &VerifiedInstrument,
        rows: Vec<Value>,
        dated: Option<&Value>,
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;
        anyhow::ensure!(
            self.production_instrument().is_some() && !self.has_complete_execution_prefix(id)?,
            "sparse production spot observation required"
        );
        let order = self.order(id).context("unknown production spot order")?;
        let mut obs = self
            .latest(id)
            .context("missing production spot observation")?
            .clone();
        let operation = rows
            .iter()
            .find(|row| row["id"] == obs.venue_order_id)
            .context("missing production spot operation")?;
        let stages = crate::reports::production_spot_stages(
            order,
            &obs,
            verified,
            &self.stages(id).context("missing retained stages")?,
            &self.private_trades_for(id)?,
            operation,
            dated,
        )?;
        let (operation, debit) = verified_spot_operation(order, &obs, &stages, rows)?;
        anyhow::ensure!(
            fund_waiver_query(order, &obs, verified, &operation, debit.as_ref())?.is_some()
                == dated.is_some(),
            "fund waiver evidence differs from operation"
        );
        crate::reports::check_listing_and_debit(verified, &operation, debit.as_ref())?;
        obs.stages = stages;
        crate::reports::execution_fill_facts(
            crate::tbank::Environment::Production.account_id(self.account())?,
            order,
            &obs,
            &obs.stages,
            verified,
            None,
        )?;
        self.observe(obs)
    }
}

pub(crate) async fn terminal_operation_stages(
    client: &TBankClient,
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    verified: &VerifiedInstrument,
    max_pages: usize,
) -> anyhow::Result<Vec<BrokerFillStage>> {
    let (operation, fee_debit) =
        sandbox_operation_and_fee(client, order, observation, max_pages).await?;

    if let Some(row) = &fee_debit {
        crate::accounts::ListingEvidence::deserialize(row)?.check(verified)?;
    }
    let expected_fee = observation
        .actual_commission
        .context("executed fee unavailable")?;

    crate::reports::verify_fee_debit_scope(
        order,
        &observation.venue_order_id,
        &verified.manifest.position_uid,
        expected_fee,
        fee_debit.as_ref(),
    )?;

    if let Some(raw) = dated_fund_state(
        client,
        order,
        observation,
        verified,
        &operation,
        fee_debit.as_ref(),
    )
    .await?
    {
        let stages = crate::reports::confirmed_fund_stages(order, observation, verified, &raw)?;
        crate::reports::match_terminal_costs_at_precision(
            order,
            observation,
            &stages,
            verified,
            operation,
            true,
            true,
        )?;
        return Ok(stages);
    }
    crate::reports::sandbox_operation_stages(order, observation, verified, operation)
}

pub(crate) async fn sandbox_operation_and_fee(
    client: &TBankClient,
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    max_pages: usize,
) -> anyhow::Result<(Value, Option<Value>)> {
    let rows = account_operations(
        client,
        order.account(),
        operation_start(order),
        observation.observed_at,
        max_pages,
    )
    .await?;
    select_operation_and_fee(order, observation, &[], rows)
}

// A fee may be posted after the last order observation. Bound all
// supplied timestamps by the actual operations query, not by the time
// the response happened to arrive.
pub(crate) fn verify_operation_window(
    prepared_at: UnixNanos,
    through: UnixNanos,
    operation: &Value,
    debit: Option<&Value>,
) -> anyhow::Result<()> {
    let trades = operation
        .pointer("/tradesInfo/trades")
        .and_then(Value::as_array)
        .into_iter()
        .flatten();

    for row in std::iter::once(operation).chain(debit).chain(trades) {
        // Older archives can omit posting dates. Trade dates are also
        // required by the typed execution decoder.
        if let Some(date) = row.get("date") {
            let at = crate::lifecycle::timestamp(date)?;
            anyhow::ensure!(
                crate::orders::broker_timestamp_in_window(at, prepared_at, through),
                "execution or commission outside broker operation window"
            );
        }
    }
    Ok(())
}

// A fee can precede its parent or appear on another page without an
// instrument UID. Join only after collecting the entire account interval.
// With no retained stages only the original venue identity is authoritative.
fn select_operation_and_fee(
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
    mut rows: Vec<Value>,
) -> anyhow::Result<(Value, Option<Value>)> {
    let mut ids = HashSet::new();
    let mut matching = None;

    for (index, row) in rows.iter().enumerate() {
        let id = row
            .get("id")
            .and_then(Value::as_str)
            .context("operation ID missing")?;
        anyhow::ensure!(
            !id.is_empty() && ids.insert(id),
            "invalid or duplicate operation ID"
        );
        anyhow::ensure!(
            row["brokerAccountId"] == order.account() && row["state"] == "OPERATION_STATE_EXECUTED",
            "operation account or state mismatch"
        );
        let overlaps = row["instrumentUid"] == order.uid()
            && row
                .pointer("/tradesInfo/trades")
                .and_then(Value::as_array)
                .is_some_and(|trades| {
                    trades
                        .iter()
                        .any(|trade| stages.iter().any(|stage| trade["num"] == stage.trade_id))
                });

        if id == observation.venue_order_id || overlaps {
            anyhow::ensure!(
                matching.replace(index).is_none(),
                "ambiguous operation authority"
            );
        }
    }
    let operation = rows.swap_remove(matching.context("executed order operation missing")?);
    let mut fees = rows.into_iter().filter(|row| {
        row["parentOperationId"] == operation["id"] && row["type"] == "OPERATION_TYPE_BROKER_FEE"
    });
    let debit = fees.next();
    anyhow::ensure!(fees.next().is_none(), "multiple fee debits for order");
    verify_operation_window(
        order.prepared_at(),
        observation.observed_at,
        &operation,
        debit.as_ref(),
    )?;
    Ok((operation, debit))
}

fn verified_spot_operation(
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
    rows: Vec<Value>,
) -> anyhow::Result<(Value, Option<Value>)> {
    let (operation, debit) = select_operation_and_fee(order, observation, stages, rows)?;
    let fee = observation
        .actual_commission
        .context("executed fee unavailable")?;
    let operation_id = operation["id"]
        .as_str()
        .context("missing executed operation ID")?;
    let position_uid = operation["positionUid"]
        .as_str()
        .context("missing executed operation position UID")?;
    crate::reports::verify_fee_debit_scope(order, operation_id, position_uid, fee, debit.as_ref())?;
    Ok((operation, debit))
}

/// Collect all pages within an explicit budget. Cursor repetition, duplicate
/// operation IDs, account or instrument mismatch are hard failures.
pub(crate) async fn terminal_costs(
    client: &TBankClient,
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
    verified: &VerifiedInstrument,
    max_pages: usize,
) -> anyhow::Result<MatchedCosts> {
    anyhow::ensure!(
        (1..=100).contains(&max_pages),
        "invalid operation page budget"
    );
    anyhow::ensure!(
        observation.status.is_terminal() && observation.lots_executed > 0,
        "terminal filled prefix required"
    );
    let production = client.environment() == crate::tbank::Environment::Production;
    let rows = account_operations(
        client,
        order.account(),
        operation_start(order),
        observation.observed_at,
        max_pages,
    )
    .await?;
    let (operation, debit) = verified_spot_operation(order, observation, stages, rows)?;
    if let Some(row) = &debit {
        crate::accounts::ListingEvidence::deserialize(row)?.check(verified)?;
    }

    let dated = dated_fund_state(
        client,
        order,
        observation,
        verified,
        &operation,
        debit.as_ref(),
    )
    .await?;

    if let Some(raw) = &dated {
        let confirmed = crate::reports::confirmed_fund_stages(order, observation, verified, raw)?;
        crate::reports::verify_execution_prefix_extension(stages, &confirmed)?;
    }
    crate::reports::match_terminal_costs_at_precision(
        order,
        observation,
        stages,
        verified,
        operation,
        production,
        dated.is_some(),
    )
}

/// Read every executed operation from account opening through the requested cut.
pub(crate) async fn account_operations(
    client: &TBankClient,
    account: &str,
    from: nautilus_core::UnixNanos,
    to: nautilus_core::UnixNanos,
    max_pages: usize,
) -> anyhow::Result<Vec<Value>> {
    operations_by_state(
        client,
        account,
        from,
        to,
        max_pages,
        "OPERATION_STATE_EXECUTED",
    )
    .await
}

/// Read only cancelled sandbox operations for the stopped-journal date comparison.
pub(crate) async fn sandbox_cancellations(
    client: &TBankClient,
    account: &str,
    from: UnixNanos,
    to: UnixNanos,
) -> anyhow::Result<Vec<Value>> {
    anyhow::ensure!(
        client.environment() == crate::tbank::Environment::Sandbox,
        "sandbox account required"
    );
    operations_by_state(client, account, from, to, 100, "OPERATION_STATE_CANCELED").await
}

async fn operations_by_state(
    client: &TBankClient,
    account: &str,
    from: UnixNanos,
    to: UnixNanos,
    max_pages: usize,
    state: &str,
) -> anyhow::Result<Vec<Value>> {
    anyhow::ensure!(
        (1..=100).contains(&max_pages),
        "invalid operation page budget"
    );
    anyhow::ensure!(from < to, "invalid operations interval");
    let (service, method) = operations_rpc(client.environment());
    let mut body = json!({
        "accountId": account,
        "from": from.to_datetime_utc().to_string(),
        "to": to.to_datetime_utc().to_string(),
        "limit": PAGE_SIZE,
        "state": state,
        "withoutCommissions": false,
        "withoutTrades": false,
    });

    if client.environment() == crate::tbank::Environment::Production {
        body["withoutOvernights"] = json!(false);
    }
    let mut cursors = HashSet::new();
    let mut operations = Vec::new();

    for _ in 0..max_pages {
        let page: Page = serde_json::from_value(client.post(service, method, body.clone()).await?)?;
        page.validate(&mut cursors)?;
        operations.extend(page.items);
        if !page.has_next {
            return Ok(operations);
        }
        body["cursor"] = json!(page.next_cursor);
    }
    anyhow::bail!("operation coverage exceeds explicit page budget")
}

fn operations_rpc(environment: crate::tbank::Environment) -> (&'static str, &'static str) {
    match environment {
        crate::tbank::Environment::Sandbox => ("SandboxService", "GetSandboxOperationsByCursor"),
        crate::tbank::Environment::Production => ("OperationsService", "GetOperationsByCursor"),
    }
}

/// Query active request identities, including orders awaiting acknowledgement.
pub(crate) async fn active_requests(
    client: &TBankClient,
    account: &str,
) -> anyhow::Result<HashSet<String>> {
    query_active_requests(client, account, None).await
}

/// During wallet recovery each working request has already been queried
/// individually. Check the broker list against those observations too.
pub(crate) async fn active_cash_requests(
    client: &TBankClient,
    journal: &OrderJournal,
) -> anyhow::Result<HashSet<String>> {
    query_active_requests(client, journal.account(), Some(journal)).await
}

async fn query_active_requests(
    client: &TBankClient,
    account: &str,
    journal: Option<&OrderJournal>,
) -> anyhow::Result<HashSet<String>> {
    let raw = read_active_orders(client, account).await?;
    decode_active_requests(&raw, journal, get_atomic_clock_realtime().get_time_ns())
}

pub(crate) async fn read_active_orders(
    client: &TBankClient,
    account: &str,
) -> anyhow::Result<Value> {
    let (service, method) = match client.environment() {
        crate::tbank::Environment::Sandbox => ("SandboxService", "GetSandboxOrders"),
        crate::tbank::Environment::Production => ("OrdersService", "GetOrders"),
    };
    client
        .post(service, method, json!({"accountId":account}))
        .await
}

// The first list can precede the first individual acknowledgement. Keep
// both observations until the order states and operation proofs are known.
pub(crate) async fn active_derivative_orders(
    client: &TBankClient,
    journal: &OrderJournal,
    book: &TermsBook,
) -> anyhow::Result<Vec<BrokerOrderObservation>> {
    let raw = read_active_orders(client, journal.account()).await?;
    decode_derivative_orders(
        &raw,
        journal,
        book,
        get_atomic_clock_realtime().get_time_ns(),
    )
}

pub(crate) fn decode_derivative_orders(
    raw: &Value,
    journal: &OrderJournal,
    book: &TermsBook,
    at: UnixNanos,
) -> anyhow::Result<Vec<BrokerOrderObservation>> {
    let mut requests = HashSet::new();
    let mut venues = HashSet::new();
    let mut result = Vec::new();

    for row in active_rows(raw)? {
        let request = row["orderRequestId"]
            .as_str()
            .context("missing derivative request")?
            .parse::<UUID4>()
            .map_err(|_| anyhow::anyhow!("invalid derivative request"))?;
        let order = journal
            .order(request)
            .context("unknown active derivative order")?;

        if journal.is_production_contract(request) {
            anyhow::ensure!(
                row.get("accountId")
                    .is_none_or(|value| value == order.account()),
                "listed production contract account mismatch"
            );
        }
        let prepared = order.prepared_at();
        let terms = book.resolve(order.instrument(), prepared, prepared)?;
        let listed =
            BrokerOrderObservation::decode_listed_derivative(order, row.clone(), terms, at)?;
        anyhow::ensure!(
            order.instruction() == crate::orders::OrderInstruction::LimitDay
                && !listed.status.is_terminal()
                && requests.insert(request)
                && venues.insert(listed.venue_order_id.clone()),
            "unexpected or duplicate active derivative order"
        );
        journal.validate_listed_order(&listed)?;
        result.push(listed);
    }
    Ok(result)
}

fn active_rows(raw: &Value) -> anyhow::Result<&[Value]> {
    anyhow::ensure!(raw.is_object(), "invalid active order inventory");
    match raw.get("orders") {
        None => Ok(&[]),
        Some(Value::Array(rows)) => Ok(rows),
        _ => anyhow::bail!("invalid active order inventory"),
    }
}

fn decode_active_requests(
    raw: &Value,
    journal: Option<&OrderJournal>,
    at: UnixNanos,
) -> anyhow::Result<HashSet<String>> {
    let mut ids = HashSet::new();
    let mut venues = HashSet::new();

    for row in active_rows(raw)? {
        let id = row
            .get("orderRequestId")
            .and_then(Value::as_str)
            .context("active order lacks request identity")?;
        anyhow::ensure!(
            !id.is_empty() && ids.insert(id.to_owned()),
            "duplicate active request"
        );

        if let Some(journal) = journal {
            let request = id
                .parse::<UUID4>()
                .map_err(|_| anyhow::anyhow!("invalid active cash request ID"))?;
            let order = journal
                .order(request)
                .context("unknown active cash order")?;
            let prior = journal
                .latest(request)
                .context("unconfirmed active cash order")?;

            if order.production_bond_nominal().is_some() {
                anyhow::ensure!(
                    row.get("initialSecurityPrice").is_some(),
                    "active bond listing lacks a limit"
                );
            }
            let listed = BrokerOrderObservation::decode(order, row.clone(), at)?;
            anyhow::ensure!(
                !listed.status.is_terminal()
                    && venues.insert(listed.venue_order_id.clone())
                    && crate::class_recovery::same_working_order(prior, &listed),
                "active cash list differs from individual broker state"
            );
            listed.follows(prior)?;
            if listed.lots_executed > 0 {
                // GetOrderState may no longer include earlier trades. Check
                // the list against the durable prefix, never merge it.
                let stages = journal.complete_execution_prefix(request)?;
                crate::reports::verify_execution_prefix(order, &listed, &stages)?;
            }
        }
    }
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check_late_spot_stream(
        order: &PreparedOrder,
        verified: &VerifiedInstrument,
        observation: &BrokerOrderObservation,
        costs: &crate::reports::MatchedCosts,
    ) {
        use nautilus_model::reports::FillCommission;

        use crate::{
            private_stream::{PrivateTrade, PrivateTradeBatch},
            recovery::tests::{working_account, working_journal},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("late.journal");
        let mut journal = working_journal(&path, true);
        let id = order.request_id();
        journal.admit_submit(order.clone()).unwrap();
        journal.observe(observation.clone()).unwrap();
        let stages = journal.complete_execution_prefix(id).unwrap();
        assert_eq!(stages.len(), 2);
        let last = &stages[1];
        journal
            .observe_private(PrivateTradeBatch {
                session: UUID4::new(),
                ordinal: 1,
                stream_id: "late".into(),
                account: order.account().into(),
                venue_order_id: observation.venue_order_id.clone(),
                instrument_uid: order.uid().into(),
                side: order.side(),
                created_at: 1_500_000.into(),
                received_at: 1_600_000.into(),
                trades: vec![PrivateTrade {
                    trade_id: last.trade_id.clone(),
                    quantity: order.native_units(last.lots).unwrap(),
                    quote_nanos: 100_000_000_000,
                    execution_at: last.execution_at,
                }],
            })
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(journal.verify_private_inventory().is_err());
        assert!(
            journal
                .verify_private_spot_stages(id, &stages, verified, None)
                .is_err()
        );
        let mut changed = costs.clone();
        changed.costs[0].stage.price.amount_nanos += 1;
        assert!(
            journal
                .verify_private_spot_stages(id, &stages, verified, Some(&changed))
                .is_err()
        );
        assert!(
            journal
                .verify_private_spot_stages(id, &stages[1..], verified, Some(costs))
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        journal
            .verify_private_spot_stages(id, &stages, verified, Some(costs))
            .unwrap();
        journal.retain_costs(id, costs.clone()).unwrap();
        drop(journal);

        let journal =
            OrderJournal::reopen_scoped(&path, "account", Some(order.instrument())).unwrap();
        journal.verify_private_inventory().unwrap();
        journal.verify_private_recovery_inventory().unwrap();
        assert_eq!(journal.private_trades_for(id).unwrap().len(), 1);
        let facts = journal
            .spot_execution_facts(working_account(true), id, verified)
            .unwrap();
        assert_eq!(facts.len(), 2);
        assert!(
            facts
                .iter()
                .all(|fact| fact.commission == FillCommission::Final("0.50 RUB".parse().unwrap()))
        );
    }

    #[rstest::rstest]
    #[case("EXECUTION_REPORT_STATUS_PARTIALLYFILL", false, false, false)]
    #[case("EXECUTION_REPORT_STATUS_PARTIALLYFILL", true, false, false)]
    #[case("EXECUTION_REPORT_STATUS_CANCELLED", true, true, false)]
    #[case("EXECUTION_REPORT_STATUS_FILL", true, false, false)]
    #[case("EXECUTION_REPORT_STATUS_FILL", false, false, false)]
    #[case("EXECUTION_REPORT_STATUS_CANCELLED", false, true, false)]
    #[case("EXECUTION_REPORT_STATUS_FILL", false, true, true)]
    #[case("EXECUTION_REPORT_STATUS_CANCELLED", false, false, true)]
    fn sparse_production_spot_requires_complete_private_and_operation_evidence_across_restart(
        #[case] status: &str,
        #[case] bond: bool,
        #[case] sell: bool,
        #[case] fund: bool,
    ) {
        use nautilus_model::{enums::OrderSide, reports::FillCommission};

        use crate::{
            orders::{
                OrderInstruction,
                tests::{bond_fixture, fixture},
            },
            private_stream::{PrivateTrade, PrivateTradeBatch},
            recovery::tests::{working_account, working_journal},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("production.journal");
        let (mut verified, terms) = if bond { bond_fixture() } else { fixture() };

        if fund {
            verified.manifest.family = crate::provider::InstrumentFamily::Fund;
        }
        let side = if sell {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        };
        let lot = i64::from(verified.manifest.mapping.lot_size);
        let requested = if status == "EXECUTION_REPORT_STATUS_FILL" {
            2
        } else {
            3
        };
        let id = UUID4::new();
        let mut order = PreparedOrder::prepare(
            "account",
            id,
            ClientOrderId::from("SPARSE"),
            &verified,
            &terms,
            side,
            OrderInstruction::LimitDay,
            (lot * requested).into(),
            Some(100.into()),
            11.into(),
            5,
        )
        .unwrap();

        if bond {
            order = order
                .with_production_bond_nominal(verified.production_bond_nominal().unwrap())
                .unwrap();
        }
        let mut journal = working_journal(&path, true);
        journal.admit_submit(order.clone()).unwrap();
        let money = |units: i64| json!({"currency":"rub","units":units.to_string()});
        let price = if bond { 1000 } else { 100 };
        let dirty = if bond { 2004 } else { 2000 };
        let date = "1970-01-01T00:00:00.001Z";
        let state = json!({
            "orderId":"venue","orderRequestId":id.to_string(),"instrumentUid":"uid",
            "orderDate":"1970-01-01T00:00:00.000000011Z",
            "direction":if sell {"ORDER_DIRECTION_SELL"} else {"ORDER_DIRECTION_BUY"},
            "orderType":"ORDER_TYPE_LIMIT","executionReportStatus":status,
            "lotsRequested":requested,"lotsExecuted":"2","executedCommission":money(1),
            "stages":[{"tradeId":"one","executionTime":"1970-01-01T00:00:00.001000001Z",
                "quantity":"1","price":money(price)}]
        });
        let observation = BrokerOrderObservation::decode(&order, state, 2_000_000.into()).unwrap();
        journal.observe(observation).unwrap();
        let mut operation = json!({
            "id":"venue","brokerAccountId":"account","instrumentUid":"uid","positionUid":"pos",
            "state":"OPERATION_STATE_EXECUTED","date":date,
            "type":if sell {"OPERATION_TYPE_SELL"} else {"OPERATION_TYPE_BUY"},
            "quantity":requested * lot,"quantityDone":2 * lot,"quantityRest":(requested - 2) * lot,
            "commission":money(-1),"payment":money(if sell {dirty} else {-dirty}),
            "tradesInfo":{"trades":[
                {"num":"two","date":date,"quantity":lot,"price":money(price)},
                {"num":"one","date":date,"quantity":lot,"price":money(price)}
            ]}
        });

        if bond {
            operation["accruedInt"] = money(4);
        }
        let debit = json!({"id":"fee","brokerAccountId":"account","date":date,
            "parentOperationId":"venue","type":"OPERATION_TYPE_BROKER_FEE",
            "state":"OPERATION_STATE_EXECUTED","payment":money(-1)});
        let rows = vec![debit, operation];
        assert!(
            journal
                .retain_production_spot_stages(id, &verified, rows.clone(), None)
                .is_err()
        );
        let session = UUID4::new();

        for (ordinal, trade) in [(1, "one"), (2, "two")] {
            journal
                .observe_private(PrivateTradeBatch {
                    session,
                    ordinal,
                    stream_id: "stream".into(),
                    account: "account".into(),
                    venue_order_id: "venue".into(),
                    instrument_uid: "uid".into(),
                    side,
                    created_at: 1_500_000.into(),
                    received_at: 1_600_000.into(),
                    trades: vec![PrivateTrade {
                        trade_id: trade.into(),
                        quantity: lot,
                        quote_nanos: 100_000_000_000,
                        execution_at: (1_000_000 + ordinal).into(),
                    }],
                })
                .unwrap();

            if ordinal == 1 {
                assert!(
                    journal
                        .retain_production_spot_stages(id, &verified, rows.clone(), None)
                        .is_err()
                );
            }
        }
        let before = std::fs::read(&path).unwrap();

        for (pointer, value) in [
            ("/0/payment", money(-2)),
            ("/1/payment", money(-2001)),
            ("/1/quantity", json!(5 * lot)),
            ("/1/tradesInfo/trades/0/price", money(price - 1)),
            (
                "/1/tradesInfo/trades/0/date",
                json!("1970-01-01T00:00:00.001000003Z"),
            ),
            ("/1/tradesInfo/trades/0/num", json!("unrelated")),
        ] {
            let mut changed = Value::Array(rows.clone());
            *changed.pointer_mut(pointer).unwrap() = value;
            assert!(
                journal
                    .retain_production_spot_stages(
                        id,
                        &verified,
                        changed.as_array().unwrap().clone(),
                        None
                    )
                    .is_err(),
                "{pointer}"
            );
        }

        if bond {
            let mut changed = rows.clone();
            changed[1]["accruedInt"] = money(2);
            assert!(
                journal
                    .retain_production_spot_stages(id, &verified, changed, None)
                    .is_err()
            );
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
        journal
            .retain_production_spot_stages(id, &verified, rows.clone(), None)
            .unwrap();
        drop(journal);
        let mut journal =
            OrderJournal::reopen_scoped(&path, "account", Some(order.instrument())).unwrap();
        let account = working_account(true);
        let facts = journal
            .spot_execution_facts(account, id, &verified)
            .unwrap();
        assert_eq!(facts.len(), 2);
        assert_eq!(facts[1].ts_event.as_u64(), 1_000_002);
        assert!(
            facts
                .iter()
                .all(|fact| fact.commission == FillCommission::Unknown
                    && fact.last_px.as_decimal() == 100.into())
        );
        assert!(
            journal
                .retain_production_spot_stages(id, &verified, rows.clone(), None)
                .is_err()
        );
        let observation = journal.latest(id).unwrap();

        if observation.status.is_terminal() {
            let costs = crate::reports::match_terminal_costs_at_precision(
                &order,
                observation,
                &journal.complete_execution_prefix(id).unwrap(),
                &verified,
                rows[1].clone(),
                true,
                false,
            )
            .unwrap();
            if bond {
                assert_eq!(costs.bond_cash.unwrap().dirty().unwrap(), 2_004_000_000_000);
            } else {
                assert!(costs.bond_cash.is_none());
            }
            check_late_spot_stream(&order, &verified, observation, &costs);
            journal.retain_costs(id, costs).unwrap();
            drop(journal);
            let restored =
                OrderJournal::reopen_scoped(&path, "account", Some(order.instrument())).unwrap();
            let final_facts = restored
                .spot_execution_facts(account, id, &verified)
                .unwrap();
            assert!(
                final_facts
                    .iter()
                    .all(|fact| fact.commission
                        == FillCommission::Final("0.50 RUB".parse().unwrap()))
            );
        }
    }

    #[rstest::rstest]
    fn sparse_fund_waiver_requires_dated_complete_order_before_restart(
        #[values(false, true)] cancelled: bool,
    ) {
        use nautilus_model::{enums::OrderSide, reports::FillCommission};

        use crate::{
            orders::tests::{fixture, prepared_for},
            private_stream::{PrivateTrade, PrivateTradeBatch},
            provider::InstrumentFamily,
            recovery::tests::{working_account, working_journal},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fund.journal");
        let (mut verified, _) = fixture();
        verified.manifest.family = InstrumentFamily::Fund;
        let order = prepared_for(InstrumentFamily::Fund);
        let id = order.request_id();
        let lots = if cancelled { 1 } else { 2 };
        let money = |units: i64| json!({"currency":"rub","units":units.to_string()});
        let dated = json!({
            "orderId":"venue","orderRequestId":id.to_string(),"accountId":"account",
            "instrumentUid":"uid","positionUid":"pos","orderDate":"1970-01-01T00:00:00.000000011Z",
            "direction":"ORDER_DIRECTION_BUY","orderType":"ORDER_TYPE_LIMIT",
            "executionReportStatus":if cancelled {"EXECUTION_REPORT_STATUS_CANCELLED"} else {"EXECUTION_REPORT_STATUS_FILL"},
            "lotsRequested":"2","lotsExecuted":lots,"initialCommission":money(0),
            "executedCommission":money(0),"serviceCommission":money(0),
            "stages":[{"tradeId":"one","executionTime":"1970-01-01T00:00:00.001000001Z",
                "quantity":lots,"price":money(100)}]
        });
        let mut sparse = dated.clone();
        sparse.as_object_mut().unwrap().remove("stages");
        let obs = BrokerOrderObservation::decode(&order, sparse, 2_000_000.into()).unwrap();
        let operation = json!({
            "id":"venue","brokerAccountId":"account","instrumentUid":"uid","positionUid":"pos",
            "state":"OPERATION_STATE_EXECUTED","date":"1970-01-01T00:00:00.001Z",
            "type":"OPERATION_TYPE_BUY","quantity":20,"quantityDone":lots * 10,
            "quantityRest":20 - lots * 10,"payment":money(-1000 * lots),
            "tradesInfo":{"trades":[{"num":"one","date":"1970-01-01T00:00:00.001Z",
                "quantity":lots * 10,"price":money(100)}]}
        });
        let query = fund_waiver_query(&order, &obs, &verified, &operation, None)
            .unwrap()
            .unwrap();
        assert_eq!(query["orderDate"], dated["orderDate"]);
        assert_eq!(query["orderId"], id.to_string());
        let mut journal = working_journal(&path, true);
        journal.admit_submit(order.clone()).unwrap();
        journal.observe(obs).unwrap();
        journal
            .observe_private(PrivateTradeBatch {
                session: UUID4::new(),
                ordinal: 1,
                stream_id: "stream".into(),
                account: "account".into(),
                venue_order_id: "venue".into(),
                instrument_uid: "uid".into(),
                side: OrderSide::Buy,
                created_at: 1_500_000.into(),
                received_at: 1_600_000.into(),
                trades: vec![PrivateTrade {
                    trade_id: "one".into(),
                    quantity: lots * 10,
                    quote_nanos: 100_000_000_000,
                    execution_at: 1_000_001.into(),
                }],
            })
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        let rows = vec![operation.clone()];
        assert!(
            journal
                .retain_production_spot_stages(id, &verified, rows.clone(), None)
                .is_err()
        );

        for (field, value) in [
            ("accountId", json!("foreign")),
            ("positionUid", json!("foreign")),
            ("orderId", json!("another")),
            ("orderDate", json!("1970-01-01T00:00:00.000000012Z")),
            ("stages", json!([])),
            (
                "initialCommission",
                json!({"currency":"rub","units":"0","nano":1}),
            ),
            ("serviceCommission", json!({"currency":"usd","units":"0"})),
            ("executedCommission", Value::Null),
        ] {
            let mut changed = dated.clone();
            changed[field] = value;
            assert!(
                journal
                    .retain_production_spot_stages(id, &verified, rows.clone(), Some(&changed))
                    .is_err(),
                "{field}"
            );
        }
        let mut changed = dated.clone();
        changed["stages"][0]["executionTime"] = json!("1970-01-01T00:00:00.001000002Z");
        assert!(
            journal
                .retain_production_spot_stages(id, &verified, rows.clone(), Some(&changed))
                .is_err()
        );
        let debit = json!({"id":"fee","brokerAccountId":"account","parentOperationId":"venue",
            "type":"OPERATION_TYPE_BROKER_FEE","state":"OPERATION_STATE_EXECUTED","payment":money(0)});
        assert!(
            journal
                .retain_production_spot_stages(
                    id,
                    &verified,
                    vec![debit, operation.clone()],
                    Some(&dated)
                )
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        journal
            .retain_production_spot_stages(id, &verified, rows, Some(&dated))
            .unwrap();
        drop(journal);
        let reopen =
            || OrderJournal::reopen_scoped(&path, "account", Some(order.instrument())).unwrap();
        let mut journal = reopen();
        let account = working_account(true);
        let facts = journal
            .spot_execution_facts(account, id, &verified)
            .unwrap();
        assert_eq!(facts[0].commission, FillCommission::Unknown);
        let costs = crate::reports::match_terminal_costs_at_precision(
            &order,
            journal.latest(id).unwrap(),
            &journal.complete_execution_prefix(id).unwrap(),
            &verified,
            operation,
            true,
            true,
        )
        .unwrap();
        journal.retain_costs(id, costs).unwrap();
        drop(journal);
        let facts = reopen()
            .spot_execution_facts(account, id, &verified)
            .unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(
            facts[0].commission,
            FillCommission::Final("0.00 RUB".parse().unwrap())
        );
    }

    #[rstest::rstest]
    fn sandbox_posting_rejects_retimed_trade_or_debit_with_unchanged_totals() {
        let trade = json!({"id":"trade", "date":"2026-01-01T10:00:00Z"});
        let debit = json!({"id":"fee", "date":"2026-01-01T10:00:00Z", "payment":{"nano":-500}});
        let original = (trade.clone(), Some(debit.clone()));
        assert_eq!(
            stable_sandbox_posting(original.clone(), &original).unwrap(),
            original
        );

        for mut changed in [trade, debit] {
            changed["date"] = json!("2026-01-01T10:00:01Z");
            let repeated = if changed["id"] == "trade" {
                (changed, original.1.clone())
            } else {
                (original.0.clone(), Some(changed))
            };
            assert!(stable_sandbox_posting(original.clone(), &repeated).is_err());
        }
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn sandbox_audit_bounds_the_entire_read() {
        for age in [0, 120_000_000_001] {
            assert!(
                bounded_sandbox_audit::<()>(age, async {
                    panic!("invalid age must fail before reading")
                })
                .await
                .is_err()
            );
        }
        assert!(
            bounded_sandbox_audit(1_000_000, std::future::pending::<anyhow::Result<()>>())
                .await
                .is_err()
        );
        assert_eq!(
            bounded_sandbox_audit(120_000_000_000, async { Ok(42) })
                .await
                .unwrap(),
            42
        );
    }

    #[rstest::rstest]
    fn operation_cursor_requires_a_consistent_end_and_unique_progress() {
        let mut cursors = HashSet::new();
        let mut page = Page {
            has_next: true,
            next_cursor: "first".into(),
            items: vec![],
        };
        page.validate(&mut cursors).unwrap();
        page.next_cursor = "second".into();
        page.validate(&mut cursors).unwrap();
        for cursor in ["first", "", " ", " padded"] {
            page.next_cursor = cursor.into();
            assert!(page.validate(&mut cursors).is_err());
        }
        page.has_next = false;
        assert!(page.validate(&mut cursors).is_err());
        page.next_cursor.clear();
        page.validate(&mut cursors).unwrap();
        page.items = vec![Value::Null; PAGE_SIZE as usize + 1];
        assert!(page.validate(&mut cursors).is_err());
    }

    #[rstest::rstest]
    fn derivative_inventory_checks_limit_units_and_both_order_identities() {
        use nautilus_model::{enums::OrderSide, financial::QuoteConvention};
        use rust_decimal::Decimal;

        use crate::{orders::OrderInstruction, provider::InstrumentFamily};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("contracts.journal");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let mut terms = Vec::new();
        let mut rows = Vec::new();

        for (symbol, family, currency) in [
            ("FUT", InstrumentFamily::Future, "pt."),
            ("OPT", InstrumentFamily::Option, "rub"),
        ] {
            let (mut item, mut dated) = crate::orders::tests::fixture();
            item.manifest.family = family;
            item.manifest.mapping.instrument = format!("{symbol}.MOEX").parse().unwrap();
            item.manifest.mapping.uid = symbol.into();
            item.manifest.position_uid = format!("pos-{symbol}");
            item.terms_id = format!("terms-{symbol}");
            dated.id = item.terms_id.clone();
            dated.instrument = item.manifest.mapping.instrument;
            if family == InstrumentFamily::Future {
                dated.money.quotation = QuoteConvention::Points {
                    tick_value: Decimal::new(25, 2),
                };
            }
            let request = UUID4::new();
            let order = PreparedOrder::prepare(
                "account",
                request,
                ClientOrderId::from(symbol),
                &item,
                &dated,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::from(20),
                Some(Decimal::new(125, 2)),
                11.into(),
                5,
            )
            .unwrap();
            journal.admit_submit(order).unwrap();
            rows.push(json!({
                "orderId":format!("venue-{symbol}"),"orderRequestId":request.to_string(),"instrumentUid":symbol,
                "executionReportStatus":"EXECUTION_REPORT_STATUS_NEW","lotsRequested":"2","lotsExecuted":"0",
                "direction":"ORDER_DIRECTION_BUY","orderType":"ORDER_TYPE_LIMIT",
                "initialSecurityPrice":{"currency":currency,"units":"1","nano":250_000_000}
            }));
            terms.push(dated);
        }
        let book = TermsBook::new(terms).unwrap();
        let check = |raw: &Value| decode_derivative_orders(raw, &journal, &book, 14.into());
        let before = std::fs::read(&path).unwrap();
        let raw = json!({"orders":[rows[1],rows[0]]});
        assert_eq!(check(&raw).unwrap().len(), 2);
        // The native increment is 0.01 points worth 0.25 RUB, so
        // the price for one contract at 1.25 points is 31.25 RUB.
        let mut monetary = raw.clone();
        let future = &mut monetary["orders"][1];
        future["initialSecurityPrice"] = json!({"currency":"rub","units":"31","nano":250_000_000});
        future["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
        future["lotsExecuted"] = json!("1");
        future["stages"] = json!([{"tradeId":"one","quantity":"1","executionTime":"1970-01-01T00:00:00.000000012Z",
            "price":{"currency":"rub","units":"31"}}]);
        let listed = check(&monetary).unwrap();
        assert_eq!(listed[1].stages[0].price.amount_nanos, 31_000_000_000);
        let order = journal.order(listed[1].request_id).unwrap();
        assert!(
            BrokerOrderObservation::decode(order, monetary["orders"][1].clone(), 14.into())
                .is_err()
        );
        assert_eq!(
            order.native_stage_quote(listed[1].stages[0].price).unwrap(),
            Decimal::new(124, 2)
        );

        for key in ["initialSecurityPrice", "stages"] {
            let mut off_grid = monetary.clone();
            let price = if key == "stages" {
                &mut off_grid["orders"][1]["stages"][0]["price"]
            } else {
                &mut off_grid["orders"][1][key]
            };
            price["nano"] = json!(1);
            assert!(check(&off_grid).is_err());
        }

        assert!(check(&json!({})).unwrap().is_empty());
        for malformed in [
            json!({"orders":null}),
            json!(false),
            json!({"orders":[rows[0],rows[0]]}),
        ] {
            assert!(check(&malformed).is_err());
        }

        for (field, change) in [
            ("orderId", rows[1]["orderId"].clone()),
            ("orderRequestId", json!(UUID4::new().to_string())),
            ("instrumentUid", json!("OPT")),
            ("timeInForce", json!("TIME_IN_FORCE_FILL_AND_KILL")),
            ("lotsRequested", json!("1")),
            (
                "executionReportStatus",
                json!("EXECUTION_REPORT_STATUS_CANCELLED"),
            ),
            (
                "initialSecurityPrice",
                rows[1]["initialSecurityPrice"].clone(),
            ),
            (
                "initialSecurityPrice",
                json!({"currency":"pt.","units":"1","nano":250_000_001}),
            ),
        ] {
            let mut changed = raw.clone();
            changed["orders"][1][field] = change;
            assert!(check(&changed).is_err(), "{field}");
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);

        // Once the individual state is durable, the next list must preserve
        // both the venue identity and all previously established executions.
        journal.observe(listed[1].clone()).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        let before = std::fs::read(&path).unwrap();
        let check = |raw: &Value| decode_derivative_orders(raw, &journal, &book, 15.into());
        assert_eq!(check(&monetary).unwrap().len(), 2);
        assert!(check(&raw).is_err());
        let mut sparse = monetary.clone();
        sparse["orders"][1]
            .as_object_mut()
            .unwrap()
            .remove("stages");
        assert_eq!(check(&sparse).unwrap().len(), 2);

        for (field, value) in [
            ("/orders/1/orderId", json!("other")),
            ("/orders/1/stages/0/tradeId", json!("other")),
            ("/orders/1/stages/0/price/units", json!("30")),
        ] {
            let mut changed = monetary.clone();
            *changed.pointer_mut(field).unwrap() = value;
            assert!(check(&changed).is_err(), "{field}");
        }
        let mut alias = json!({"orders":[monetary["orders"][0]]});
        alias["orders"][0]["orderId"] = json!("venue-FUT");
        assert!(check(&alias).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[rstest::rstest]
    fn active_cash_list_checks_production_bond_limits_in_points_and_clean_rubles(
        #[values(false, true)] partial: bool,
        #[values(false, true)] floating: bool,
    ) {
        use nautilus_model::enums::OrderSide;

        use crate::{
            orders::{OrderInstruction, tests::bond_fixture},
            recovery::tests::working_journal,
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bond.journal");
        let (verified, terms) = if floating {
            crate::orders::tests::floating_bond_fixture()
        } else {
            bond_fixture()
        };
        let id = UUID4::new();
        let order = PreparedOrder::prepare(
            "account",
            id,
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
        let mut journal = working_journal(&path, true);
        journal.admit_submit(order.clone()).unwrap();
        let mut row = json!({
            "orderId":"venue","orderRequestId":id.to_string(),"accountId":"account",
            "instrumentUid":"uid","positionUid":"pos","direction":"ORDER_DIRECTION_BUY",
            "orderType":"ORDER_TYPE_LIMIT","executionReportStatus":"EXECUTION_REPORT_STATUS_NEW",
            "orderDate":"1970-01-01T00:00:00.000000012Z",
            "lotsRequested":"2","lotsExecuted":"0","priceType":"PRICE_TYPE_CURRENCY",
            "initialSecurityPrice":{"currency":"rub","units":"990"}
        });

        if partial {
            row["lotsExecuted"] = json!("1");
            row["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
            row["stages"] = json!([{"tradeId":"one","executionTime":"1970-01-01T00:00:00.000000013Z",
                "quantity":"1","price":{"currency":"rub","units":"980"}}]);
        }
        let observation = BrokerOrderObservation::decode(&order, row.clone(), 14.into()).unwrap();
        journal.observe(observation).unwrap();
        drop(journal);
        let journal =
            OrderJournal::reopen_scoped(&path, "account", Some(order.instrument())).unwrap();
        let retained = journal.order(id).unwrap();
        assert_eq!(retained, &order);
        let mut changed = verified.clone();
        changed.source["instrument"]["aciValue"]["units"] = json!("0");
        assert!(retained.matches_listing(&changed));
        changed.source["instrument"]["floatingCouponFlag"] = json!(!floating);
        assert!(!retained.matches_listing(&changed));

        if floating {
            for (field, value) in [
                ("couponQuantityPerYear", json!(4)),
                ("indexedNominalFlag", json!(true)),
                ("maturityDate", json!("1971-01-01T00:00:00Z")),
                ("rateSpreadPct", json!({"units":"1"})),
            ] {
                let mut revised = verified.clone();
                revised.source["instrument"][field] = value;
                assert!(!retained.matches_listing(&revised), "{field}");
            }
        }
        let before = std::fs::read(&path).unwrap();
        let check = |value: &Value| {
            decode_active_requests(&json!({"orders":[value]}), Some(&journal), 15.into())
        };
        assert_eq!(check(&row).unwrap().len(), 1);
        row["initialSecurityPrice"] = json!({"currency":"pt.","units":"99"});
        row["priceType"] = json!("PRICE_TYPE_POINT");
        assert_eq!(check(&row).unwrap().len(), 1);

        let mut unpriced = row.clone();
        unpriced
            .as_object_mut()
            .unwrap()
            .remove("initialSecurityPrice");
        assert!(check(&unpriced).is_err());

        for (field, value) in [
            ("orderId", json!("different")),
            ("positionUid", json!("foreign")),
            ("accountId", json!("other")),
            ("instrumentUid", json!("other")),
            ("direction", json!("ORDER_DIRECTION_SELL")),
            ("lotsRequested", json!("3")),
            (
                "initialSecurityPrice",
                json!({"currency":"pt.","units":"99","nano":1}),
            ),
            (
                "initialSecurityPrice",
                json!({"currency":"usd","units":"99"}),
            ),
            ("initialSecurityPrice", Value::Null),
            ("priceType", json!("PRICE_TYPE_CURRENCY")),
            ("timeInForce", json!("TIME_IN_FORCE_FILL_OR_KILL")),
        ] {
            let mut changed = row.clone();
            changed[field] = value;
            assert!(check(&changed).is_err(), "{field}");
        }

        if partial {
            row["stages"][0]["price"] = json!({"currency":"pt.","units":"98"});
            assert_eq!(check(&row).unwrap().len(), 1);
            row["stages"][0]["tradeId"] = json!("foreign");
            assert!(check(&row).is_err());
            row["stages"] = json!([]);
            assert_eq!(check(&row).unwrap().len(), 1);
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[rstest::rstest]
    fn active_cash_list_checks_both_working_orders(
        #[values(false, true)] production: bool,
        #[values(false, true)] fund: bool,
    ) {
        use crate::{
            provider::InstrumentFamily,
            recovery::tests::{working_journal, working_pair_for},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        let mut journal = working_journal(&path, production);
        let family = if fund {
            InstrumentFamily::Fund
        } else {
            InstrumentFamily::Share
        };
        let pair = working_pair_for(&mut journal, true, false, family);
        let rows: Vec<_> = pair.snapshots.iter().map(|(id, _)| {
            let order = journal.order(*id).unwrap();
            let obs = journal.latest(*id).unwrap();
            json!({
                "orderId":obs.venue_order_id, "orderRequestId":id.to_string(),
                "instrumentUid":order.uid(), "executionReportStatus":"EXECUTION_REPORT_STATUS_NEW",
                "lotsRequested":"2","lotsExecuted":"0","direction":"ORDER_DIRECTION_BUY",
                "orderType":"ORDER_TYPE_LIMIT", "orderDate":"1970-01-01T00:00:00.000000012Z",
                "initialSecurityPrice":{"currency":"rub","units":"100","nano":250_000_000}
            })
        }).collect();
        let raw = json!({"orders":[rows[1],rows[0]]});
        let check = |value: &Value| decode_active_requests(value, Some(&journal), 14.into());
        assert_eq!(check(&raw).unwrap().len(), 2);
        let before = std::fs::read(&path).unwrap();

        for (field, value) in [
            ("orderId", rows[1]["orderId"].clone()),
            ("orderRequestId", rows[1]["orderRequestId"].clone()),
            ("instrumentUid", rows[1]["instrumentUid"].clone()),
            ("lotsRequested", json!("1")),
            ("direction", json!("ORDER_DIRECTION_SELL")),
            ("timeInForce", json!("TIME_IN_FORCE_FILL_OR_KILL")),
            (
                "executionReportStatus",
                json!("EXECUTION_REPORT_STATUS_CANCELLED"),
            ),
            (
                "initialSecurityPrice",
                json!({"currency":"rub","units":"100","nano":250_000_001}),
            ),
        ] {
            let mut changed = raw.clone();
            changed["orders"][1][field] = value;
            assert!(check(&changed).is_err(), "{field}");
        }
        let mut partial = raw;
        partial["orders"][1]["executionReportStatus"] =
            json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
        partial["orders"][1]["lotsExecuted"] = json!("1");
        assert!(check(&partial).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[rstest::rstest]
    fn concurrent_partial_cash_orders_retain_each_trade_after_restart(
        #[values(false, true)] production: bool,
        #[values(false, true)] fund: bool,
    ) {
        use nautilus_model::reports::FillCommission;

        use crate::{
            provider::InstrumentFamily,
            recovery::tests::{working_account, working_journal, working_pair_for},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("partial.jsonl");
        let mut journal = working_journal(&path, production);
        let scope = journal.production_instrument();
        let family = if fund {
            InstrumentFamily::Fund
        } else {
            InstrumentFamily::Share
        };
        let pair = working_pair_for(&mut journal, true, false, family);
        let mut rows = Vec::new();

        for (index, (id, _)) in pair.snapshots.iter().enumerate() {
            let order = journal.order(*id).unwrap();
            let row = json!({
                "orderId":journal.latest(*id).unwrap().venue_order_id,
                "orderRequestId":id.to_string(), "instrumentUid":order.uid(),
                "executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
                "lotsRequested":"2","lotsExecuted":"1","direction":"ORDER_DIRECTION_BUY",
                "orderType":"ORDER_TYPE_LIMIT", "orderDate":"1970-01-01T00:00:00.000000012Z",
                "stages":[{"tradeId":format!("trade-{index}"),"quantity":"1",
                    "price":{"currency":"rub","units":"100"},
                    "executionTime":"1970-01-01T00:00:00.000000014Z"}]
            });
            let partial = BrokerOrderObservation::decode(order, row.clone(), 15.into()).unwrap();
            let mut sparse = partial.clone();
            sparse.stages.clear();
            sparse.observed_at = 16.into();
            journal.observe(partial).unwrap();
            journal.observe(sparse).unwrap();
            rows.push(row);
        }
        drop(journal);

        let journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        let before = std::fs::read(&path).unwrap();
        let check = |value: &Value| decode_active_requests(value, Some(&journal), 17.into());
        let raw = json!({"orders":[rows[1],rows[0]]});
        assert_eq!(check(&raw).unwrap().len(), 2);
        let mut sparse = raw.clone();
        sparse["orders"][0]["stages"] = json!([]);
        assert_eq!(check(&sparse).unwrap().len(), 2);

        for (field, value) in [
            ("tradeId", json!("trade-1")),
            ("tradeId", json!("foreign")),
            ("price", json!({"currency":"rub","units":"99"})),
            ("executionTime", json!("1970-01-01T00:00:00.000000015Z")),
        ] {
            let mut changed = raw.clone();
            changed["orders"][1]["stages"][0][field] = value;
            assert!(check(&changed).is_err(), "{field}");
        }

        for (index, (id, _)) in pair.snapshots.iter().enumerate() {
            let order = journal.order(*id).unwrap();
            let latest = journal.latest(*id).unwrap();
            let instrument = &pair.instruments[index];
            assert_eq!(
                order
                    .remaining_spot_buy_notional(latest, instrument)
                    .unwrap(),
                1_002_500_000_000
            );
            let facts = journal
                .spot_execution_facts(working_account(production), *id, instrument)
                .unwrap();
            assert_eq!(facts.len(), 1);
            assert_eq!(facts[0].trade_id.as_str(), format!("trade-{index}"));
            assert_eq!(facts[0].commission, FillCommission::Unknown);
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[rstest::rstest]
    #[case("1970-01-01T00:00:00.000000001Z", false)]
    #[case("1970-01-01T00:00:00.000000002Z", true)]
    #[case("1970-01-01T00:00:11Z", true)]
    #[case("1970-01-01T00:00:11.000000001Z", false)]
    fn execution_window_includes_clock_lag_and_query_end(
        #[case] date: &str,
        #[case] accepted: bool,
        #[values("operation", "trade", "fee")] kind: &str,
    ) {
        let mut operation = json!({"tradesInfo":{"trades":[{}]}});
        let mut debit = json!({});
        let row = match kind {
            "operation" => &mut operation,
            "trade" => &mut operation["tradesInfo"]["trades"][0],
            "fee" => &mut debit,
            _ => unreachable!(),
        };
        row["date"] = json!(date);
        let prepared = UnixNanos::from(crate::orders::MAX_BROKER_CLOCK_LAG_NS + 2);
        let through = UnixNanos::from(11_000_000_000_u64);
        assert_eq!(
            verify_operation_window(prepared, through, &operation, Some(&debit)).is_ok(),
            accepted
        );
    }

    #[rstest::rstest]
    #[case("venue", false)]
    #[case("operation", true)]
    fn terminal_costs_join_independent_debit_by_operation(
        #[case] id: &str,
        #[case] fee_first: bool,
    ) {
        let order = crate::orders::tests::prepared();
        let (verified, _) = crate::orders::tests::fixture();
        let observation = BrokerOrderObservation::decode(
            &order,
            json!({
                "orderId":"venue","orderRequestId":order.request_id().to_string(),
                "instrumentUid":"uid","executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
                "lotsRequested":"2","lotsExecuted":"2","direction":"ORDER_DIRECTION_BUY",
                "orderType":"ORDER_TYPE_LIMIT","stages":[],
                "executedCommission":{"currency":"rub","units":"1"}
            }),
            20.into(),
        )
        .unwrap();
        let op = json!({
            "id":"venue","brokerAccountId":"account","instrumentUid":"uid",
            "positionUid":"pos","state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BUY",
            "quantity":"20","quantityDone":"20","commission":{"currency":"rub","units":"-1"},
            "payment":{"currency":"rub","units":"-2000"},
            "tradesInfo":{"trades":[{
                "num":"trade","date":"1970-01-01T00:00:00.000000012Z",
                "quantity":"20","price":{"currency":"rub","units":"100"}
            }]}
        });
        let stages =
            crate::reports::sandbox_operation_stages(&order, &observation, &verified, op.clone())
                .unwrap();
        let mut operation = op;
        operation["id"] = json!(id);
        let debit = json!({
            "id":"fee","brokerAccountId":"account","parentOperationId":id,
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BROKER_FEE",
            "payment":{"currency":"rub","units":"-1"}
        });
        let check = |rows| -> anyhow::Result<MatchedCosts> {
            let (selected, _) = verified_spot_operation(&order, &observation, &stages, rows)?;
            crate::reports::match_terminal_costs(&order, &observation, &stages, &verified, selected)
        };
        let mut other = operation.clone();
        other["id"] = json!("another");
        assert!(check(vec![operation.clone(), other.clone(), debit.clone()]).is_err());
        other["instrumentUid"] = json!("different");
        let mut rows = vec![operation.clone(), other, debit.clone()];
        if fee_first {
            rows.reverse();
        }
        let matched = check(rows).unwrap();
        assert_eq!(matched.operation_id, id);
        assert_eq!(matched.costs[0].commission.amount_nanos, 1_000_000_000);

        for index in 0..2 {
            let mut dated = vec![operation.clone(), debit.clone()];
            dated[index]["date"] = json!("1970-01-01T00:00:00.000000020Z");
            assert!(check(dated.clone()).is_ok());

            for invalid in [
                json!("1970-01-01T00:00:00.000000021Z"),
                json!("1970-01-01T00:00:00Z"),
                json!("malformed"),
                Value::Null,
            ] {
                dated[index]["date"] = invalid;
                assert!(check(dated.clone()).is_err());
            }
        }

        assert!(check(vec![operation.clone()]).is_err());
        assert!(check(vec![operation.clone(), debit.clone(), debit.clone()]).is_err());
        let mut second = debit.clone();
        second["id"] = json!("second");
        assert!(check(vec![operation.clone(), debit.clone(), second]).is_err());

        for (field, invalid) in [
            ("brokerAccountId", json!("foreign")),
            ("instrumentUid", json!("different")),
            ("positionUid", json!("different")),
            ("positionUid", json!(1)),
            ("state", json!("OPERATION_STATE_PROGRESS")),
            ("type", json!("OPERATION_TYPE_BUY")),
            ("parentOperationId", json!("foreign")),
            ("payment", json!({"currency":"rub","units":"1"})),
            ("payment", json!({"currency":"rub","units":"-2"})),
            ("payment", json!({"currency":"usd","units":"-1"})),
        ] {
            let mut bad = debit.clone();
            bad[field] = invalid;
            assert!(check(vec![operation.clone(), bad]).is_err(), "{field}");
        }
    }
}

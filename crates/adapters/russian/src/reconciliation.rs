//! Bounded broker operation collection and strict terminal fill matching.
//! Read-only RPCs; no retries of mutating calls and no inference of missing costs.

use std::collections::HashSet;

use anyhow::Context;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    orders::{BrokerFillStage, BrokerOrderObservation, PreparedOrder},
    provider::VerifiedInstrument,
    reports::MatchedCosts,
    tbank::TBankClient,
};

const PAGE_SIZE: u32 = 100;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    #[serde(default)]
    has_next: bool,
    #[serde(default)]
    next_cursor: String,
    #[serde(default)]
    items: Vec<Value>,
}

fn operation_start(order: &PreparedOrder) -> nautilus_core::UnixNanos {
    order
        .prepared_at()
        .as_u64()
        .saturating_sub(crate::orders::MAX_BROKER_CLOCK_LAG_NS)
        .into()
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
    let expected_fee = observation
        .actual_commission
        .context("executed fee unavailable")?;

    if let Some(debit) = fee_debit.as_ref() {
        crate::reports::verify_sandbox_fee_debit(debit, expected_fee)?;
    } else {
        anyhow::ensure!(
            expected_fee.amount_nanos == 0,
            "sandbox fee debit not found"
        );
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
    let mut matching = None;
    let mut fee_debit = None;
    let mut ids = HashSet::new();

    for row in rows {
        let id = row
            .get("id")
            .and_then(Value::as_str)
            .context("operation ID missing")?;
        anyhow::ensure!(
            !id.is_empty() && ids.insert(id.to_owned()),
            "invalid or duplicate operation ID"
        );
        anyhow::ensure!(
            row.get("brokerAccountId").and_then(Value::as_str) == Some(order.account()),
            "operation account mismatch"
        );

        if id == observation.venue_order_id {
            matching = Some(row);
        } else if row.get("parentOperationId").and_then(Value::as_str)
            == Some(observation.venue_order_id.as_str())
            && row.get("type").and_then(Value::as_str) == Some("OPERATION_TYPE_BROKER_FEE")
        {
            anyhow::ensure!(
                fee_debit.replace(row).is_none(),
                "multiple sandbox fee debits for order"
            );
        }
    }
    Ok((
        matching.context("executed sandbox order operation missing")?,
        fee_debit,
    ))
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
    if production && order.production_bond_nominal().is_some() {
        let (operation, debit) =
            sandbox_operation_and_fee(client, order, observation, max_pages).await?;
        let fee = observation
            .actual_commission
            .context("bond commission unavailable")?;

        if let Some(debit) = &debit {
            crate::reports::verify_sandbox_fee_debit(debit, fee)?;
        } else {
            anyhow::ensure!(fee.amount_nanos == 0, "bond fee debit has not posted");
        }
        return crate::reports::match_terminal_costs_at_precision(
            order,
            observation,
            stages,
            verified,
            operation,
            true,
            false,
        );
    }

    if production
        && verified.manifest.family == crate::provider::InstrumentFamily::Fund
        && observation
            .actual_commission
            .is_some_and(|fee| fee.amount_nanos == 0)
    {
        let (operation, debit) =
            sandbox_operation_and_fee(client, order, observation, max_pages).await?;
        anyhow::ensure!(
            debit.is_none(),
            "zero fund commission conflicts with an executed debit"
        );
        let missing = operation.get("commission").is_none_or(Value::is_null);
        if missing {
            let date = observation
                .order_date
                .context("missing broker date for fund fee verification")?;
            let mut query = order.query_body();
            query["orderDate"] = json!(date.to_datetime_utc().to_string());
            let raw = client.order_state(query).await?;
            let confirmed = BrokerOrderObservation::decode(
                order,
                raw.clone(),
                nautilus_core::time::get_atomic_clock_realtime().get_time_ns(),
            )?;
            confirmed.follows(observation)?;
            anyhow::ensure!(
                confirmed.order_date == observation.order_date
                    && confirmed.actual_commission == observation.actual_commission
                    && confirmed.stages.len() == stages.len()
                    && confirmed.stages.iter().all(|stage| stages.contains(stage)),
                "fund execution changed during commission verification"
            );
            crate::reports::verify_production_fund_commission_waiver(&raw)?;
        }
        return crate::reports::match_terminal_costs_at_precision(
            order,
            observation,
            stages,
            verified,
            operation,
            production,
            missing,
        );
    }
    let mut cursor = String::new();
    let mut cursors = HashSet::new();
    let mut operation_ids = HashSet::new();
    let mut matching = None;
    let (service, method) = operations_rpc(client.environment());

    for _ in 0..max_pages {
        let mut body = json!({"accountId":order.account(),"instrumentId":order.uid(),
            "from":operation_start(order).to_datetime_utc().to_string(),
            "to":observation.observed_at.to_datetime_utc().to_string(),
            "limit":PAGE_SIZE,"state":"OPERATION_STATE_EXECUTED",
            "withoutCommissions":false,"withoutTrades":false});

        if !cursor.is_empty() {
            body["cursor"] = json!(cursor);
        }
        let page: Page = serde_json::from_value(client.post(service, method, body).await?)?;
        anyhow::ensure!(
            page.items.len() <= PAGE_SIZE as usize,
            "oversized operation page"
        );

        for item in page.items {
            let id = item
                .get("id")
                .and_then(Value::as_str)
                .context("operation ID missing")?;
            anyhow::ensure!(
                !id.is_empty() && operation_ids.insert(id.to_owned()),
                "duplicate operation ID"
            );
            anyhow::ensure!(
                item.get("brokerAccountId").and_then(Value::as_str) == Some(order.account()),
                "operation account mismatch"
            );
            // Other operations are retained as out of scope. Any overlapping
            // trade ID must match the entire execution, never a partial join.
            let trades = item.pointer("/tradesInfo/trades").and_then(Value::as_array);
            let overlaps = trades.is_some_and(|rows| {
                rows.iter().any(|row| {
                    row.get("num")
                        .and_then(Value::as_str)
                        .is_some_and(|id| stages.iter().any(|s| s.trade_id == id))
                })
            });

            if overlaps {
                anyhow::ensure!(matching.is_none(), "ambiguous operation authority");
                matching = Some(crate::reports::match_terminal_costs_at_precision(
                    order,
                    observation,
                    stages,
                    verified,
                    item,
                    production,
                    false,
                )?);
            }
        }

        if !page.has_next {
            return matching.context("no complete matching executed operation");
        }
        anyhow::ensure!(
            !page.next_cursor.is_empty() && cursors.insert(page.next_cursor.clone()),
            "missing or repeated operations cursor"
        );
        cursor = page.next_cursor;
    }
    anyhow::bail!("operation coverage exceeds explicit page budget")
}

/// Read every executed operation from account opening through the requested cut.
pub(crate) async fn account_operations(
    client: &TBankClient,
    account: &str,
    from: nautilus_core::UnixNanos,
    to: nautilus_core::UnixNanos,
    max_pages: usize,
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
        "state": "OPERATION_STATE_EXECUTED",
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
        anyhow::ensure!(
            page.items.len() <= PAGE_SIZE as usize,
            "oversized operation page"
        );
        operations.extend(page.items);
        if !page.has_next {
            return Ok(operations);
        }
        anyhow::ensure!(
            !page.next_cursor.is_empty() && cursors.insert(page.next_cursor.clone()),
            "missing or repeated operations cursor"
        );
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

/// Query active orders and verify the broker's complete active inventory
/// against retained original request IDs, before a bulk report is returned.
pub(crate) async fn active_requests(
    client: &TBankClient,
    account: &str,
) -> anyhow::Result<HashSet<String>> {
    let (service, method) = match client.environment() {
        crate::tbank::Environment::Sandbox => ("SandboxService", "GetSandboxOrders"),
        crate::tbank::Environment::Production => ("OrdersService", "GetOrders"),
    };
    let raw = client
        .post(service, method, json!({"accountId":account}))
        .await?;
    let rows = raw.get("orders").and_then(Value::as_array);
    // Protobuf JSON omits empty repeated fields. A non-object is not a valid empty response.
    anyhow::ensure!(
        raw.is_object() && (rows.is_some() || raw.get("orders").is_none()),
        "invalid active order inventory"
    );
    let mut ids = HashSet::new();

    if let Some(rows) = rows {
        for row in rows {
            let id = row
                .get("orderRequestId")
                .and_then(Value::as_str)
                .context("active order lacks request identity")?;
            anyhow::ensure!(
                !id.is_empty() && ids.insert(id.to_owned()),
                "duplicate active request"
            );
        }
    }
    Ok(ids)
}

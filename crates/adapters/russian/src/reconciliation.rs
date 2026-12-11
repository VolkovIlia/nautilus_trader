//! Bounded broker operation collection and strict terminal fill matching.
//! Read-only RPCs; no retries of mutating calls and no inference of missing costs.

use std::collections::HashSet;
use anyhow::{Context, ensure};
use serde::Deserialize;
use serde_json::{Value,json};
use crate::{orders::{PreparedOrder,BrokerOrderObservation,BrokerFillStage},
    provider::VerifiedInstrument, reports::{MatchedCosts,match_terminal_costs},tbank::TBankClient};

const PAGE_SIZE:u32=100;

#[derive(Deserialize)]
#[serde(rename_all="camelCase")]
struct Page {
    #[serde(default)] has_next:bool,
    #[serde(default)] next_cursor:String,
    #[serde(default)] items:Vec<Value>,
}

/// Collect all pages within an explicit budget. Cursor repetition, duplicate
/// operation IDs, account or instrument mismatch are hard failures.
pub(crate) async fn terminal_costs(client:&TBankClient,order:&PreparedOrder,
    observation:&BrokerOrderObservation,stages:&[BrokerFillStage],
    verified:&VerifiedInstrument,max_pages:usize)->anyhow::Result<MatchedCosts>{
    ensure!((1..=100).contains(&max_pages),"invalid operation page budget");
    ensure!(observation.status.is_terminal() && observation.lots_executed>0,
        "terminal filled prefix required");
    let mut cursor=String::new();
    let mut cursors=HashSet::new();
    let mut operation_ids=HashSet::new();
    let mut matching=None;
    for _ in 0..max_pages {
        let mut body=json!({"accountId":order.account(),"instrumentId":order.uid(),
            "from":order.prepared_at().to_datetime_utc().to_string(),
            "to":observation.observed_at.to_datetime_utc().to_string(),
            "limit":PAGE_SIZE,"state":"OPERATION_STATE_EXECUTED",
            "withoutCommissions":false,"withoutTrades":false});
        if !cursor.is_empty(){body["cursor"]=json!(cursor);}
        let page:Page=serde_json::from_value(client.post("SandboxService","GetSandboxOperationsByCursor",body).await?)?;
        ensure!(page.items.len()<=PAGE_SIZE as usize,"oversized operation page");
        for item in page.items {
            let id=item.get("id").and_then(Value::as_str).context("operation ID missing")?;
            ensure!(!id.is_empty() && operation_ids.insert(id.to_owned()),"duplicate operation ID");
            ensure!(item.get("brokerAccountId").and_then(Value::as_str)==Some(order.account()),
                "operation account mismatch");
            // Other operations are retained as out of scope. Any overlapping
            // trade ID must match the entire execution, never a partial join.
            let trades=item.pointer("/tradesInfo/trades").and_then(Value::as_array);
            let overlaps=trades.is_some_and(|rows| rows.iter().any(|row|
                row.get("num").and_then(Value::as_str).is_some_and(|id|stages.iter().any(|s|s.trade_id==id))));
            if overlaps {
                ensure!(matching.is_none(),"ambiguous operation authority");
                matching=Some(match_terminal_costs(order,observation,stages,verified,item)?);
            }
        }
        if !page.has_next {
            return matching.context("no complete matching executed operation");
        }
        ensure!(!page.next_cursor.is_empty() && cursors.insert(page.next_cursor.clone()),
            "missing or repeated operations cursor");
        cursor=page.next_cursor;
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
    ensure!((1..=100).contains(&max_pages), "invalid operation page budget");
    ensure!(from < to, "invalid operations interval");
    let mut body = json!({
        "accountId": account,
        "from": from.to_datetime_utc().to_string(),
        "to": to.to_datetime_utc().to_string(),
        "limit": PAGE_SIZE,
        "state": "OPERATION_STATE_EXECUTED",
        "withoutCommissions": false,
        "withoutTrades": false,
    });
    let mut cursors = HashSet::new();
    let mut operations = Vec::new();
    for _ in 0..max_pages {
        let page: Page = serde_json::from_value(
            client.post("SandboxService", "GetSandboxOperationsByCursor", body.clone()).await?,
        )?;
        ensure!(page.items.len() <= PAGE_SIZE as usize, "oversized operation page");
        operations.extend(page.items);
        if !page.has_next {
            return Ok(operations);
        }
        ensure!(
            !page.next_cursor.is_empty() && cursors.insert(page.next_cursor.clone()),
            "missing or repeated operations cursor"
        );
        body["cursor"] = json!(page.next_cursor);
    }
    anyhow::bail!("operation coverage exceeds explicit page budget")
}

/// Query active orders and verify the broker's complete active inventory
/// against retained original request IDs, before a bulk report is returned.
pub(crate) async fn active_requests(client:&TBankClient,account:&str)
    ->anyhow::Result<HashSet<String>>{
    let raw=client.post("SandboxService","GetSandboxOrders",json!({"accountId":account})).await?;
    let rows=raw.get("orders").and_then(Value::as_array);
    // Protobuf JSON omits empty repeated fields. A non-object is not a valid empty response.
    ensure!(raw.is_object() && (rows.is_some() || raw.get("orders").is_none()),"invalid active order inventory");
    let mut ids=HashSet::new();
    if let Some(rows)=rows {
        for row in rows {
            let id=row.get("orderRequestId").and_then(Value::as_str).context("active order lacks request identity")?;
            ensure!(!id.is_empty() && ids.insert(id.to_owned()),"duplicate active request");
        }
    }
    Ok(ids)
}

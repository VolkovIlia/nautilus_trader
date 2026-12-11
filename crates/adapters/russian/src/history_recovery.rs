//! Reconstruct sandbox spot inventory from broker executions and cash movements.

use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::{Context, ensure};
use jiff::Timestamp;
use nautilus_common::cache::external_netting_position_id;
use nautilus_core::{UUID4, UnixNanos, datetime::try_datetime_to_unix_nanos};
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderType},
    events::OrderFilled,
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, StrategyId, TradeId, TraderId, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    position::Position,
    types::{Money as NativeMoney, Price, Quantity},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    accounts::AccountObservation,
    provider::{InstrumentFamily, VerifiedInstrument},
    tbank::{Quotation, integer},
};

/// A broker-reported spot execution. Costs are retained at operation scope.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalSpotTrade {
    pub id: TradeId,
    pub at: UnixNanos,
    pub units: i64,
    pub price_nanos: i128,
}

/// An executed operation and its actual aggregate commission in RUB nanounits.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalSpotExecution {
    pub operation_id: String,
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub commission_nanos: i128,
    pub trades: Vec<HistoricalSpotTrade>,
}

/// Independently queried broker order identity and order terms.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalSpotOrder {
    pub venue_order_id: VenueOrderId,
    pub request_id: String,
    pub order_type: OrderType,
    pub placed_at: UnixNanos,
}

/// Reconstructed and independently reconciled inventory at a broker observation cut.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconciledSpotHistory {
    pub account: String,
    pub opened_at: UnixNanos,
    pub as_of: UnixNanos,
    pub cash_nanos: i128,
    #[serde(serialize_with = "serialize_sorted_map")]
    pub positions: HashMap<InstrumentId, Decimal>,
    pub executions: Vec<HistoricalSpotExecution>,
    #[serde(serialize_with = "serialize_sorted_map")]
    pub orders: HashMap<String, HistoricalSpotOrder>,
}

fn serialize_sorted_map<K: Ord + Serialize, V: Serialize, S: serde::Serializer>(
    map: &HashMap<K, V>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    map.iter().collect::<BTreeMap<_, _>>().serialize(serializer)
}

impl ReconciledSpotHistory {
    pub(crate) fn verify_replay(&self, next: &Self) -> anyhow::Result<()> {
        ensure!(
            self.account == next.account
                && self.opened_at == next.opened_at
                && self.as_of <= next.as_of
                && self.cash_nanos == next.cash_nanos
                && self.positions == next.positions
                && self.executions == next.executions,
            "sandbox execution history changed between reconciliation cuts"
        );
        Ok(())
    }

    pub(crate) fn verify_retained_extension(
        &self,
        next: &Self,
        facts: &[nautilus_model::reports::ExecutionFillFact],
    ) -> anyhow::Result<()> {
        use nautilus_model::reports::FillCommission;

        ensure!(
            self.account == next.account && self.opened_at == next.opened_at && self.as_of <= next.as_of,
            "sandbox opening history scope changed"
        );
        let mut baseline: HashMap<_, _> = self.executions.iter()
            .map(|execution| (execution.operation_id.as_str(), execution))
            .collect();
        let mut retained: HashMap<_, _> = facts.iter().map(|fact| (fact.trade_id, fact)).collect();
        ensure!(retained.len() == facts.len(), "duplicate retained trade identity");
        let mut cash = self.cash_nanos;
        for execution in &next.executions {
            if let Some(prior) = baseline.remove(execution.operation_id.as_str()) {
                ensure!(
                    execution == prior && self.orders.get(&execution.operation_id) == next.orders.get(&execution.operation_id),
                    "confirmed opening execution changed"
                );
                continue;
            }

            let order = next.orders.get(&execution.operation_id).context("missing retained historical order")?;
            let mut fees = Decimal::ZERO;
            for trade in &execution.trades {
                let fact = retained.remove(&trade.id).context("new broker execution is not in the native journal")?;
                let notional = trade.price_nanos.checked_mul(i128::from(trade.units))
                    .context("retained trade notional overflow")?;
                cash = match execution.side {
                    OrderSide::Buy => cash.checked_sub(notional),
                    OrderSide::Sell => cash.checked_add(notional),
                }.context("retained cash overflow")?;
                let price = Decimal::try_from_i128_with_scale(trade.price_nanos, 9)?;
                ensure!(
                    trade.at >= self.as_of
                        && fact.account_id.as_str().strip_prefix("TBANK_SANDBOX-") == Some(self.account.as_str())
                        && fact.instrument_id == execution.instrument_id
                        && fact.venue_order_id == order.venue_order_id
                        && fact.order_side == execution.side
                        && fact.last_qty.as_decimal() == Decimal::from(trade.units)
                        && fact.last_px.as_decimal() == price
                        && fact.ts_event == trade.at,
                    "retained execution disagrees with broker history"
                );
                let FillCommission::Final(fee) = fact.commission else {
                    anyhow::bail!("retained execution has no confirmed final fee");
                };
                ensure!(fee.currency.code.as_str() == "RUB", "retained fee currency mismatch");
                fees = fees.checked_add(fee.as_decimal()).context("retained fee total overflow")?;
            }
            ensure!(
                fees == Decimal::try_from_i128_with_scale(execution.commission_nanos, 9)?,
                "retained fees disagree with broker operation"
            );
            cash = cash.checked_sub(execution.commission_nanos)
                .context("retained cash after commission overflow")?;
        }
        ensure!(cash == next.cash_nanos, "cash changed outside confirmed retained trades");
        ensure!(baseline.is_empty() && retained.is_empty(), "broker history omitted confirmed trades");
        Ok(())
    }

    /// Materialize account-scoped Nautilus positions using confirmed fills.
    ///
    /// Position objects include the original broker trade IDs, event times,
    /// order identity and actual commission. They are staged in memory.
    ///
    /// # Errors
    /// Requires complete order evidence, native RUB instrument definitions,
    /// and exact representations of all prices, quantities and commissions.
    pub fn native_positions(
        &self,
        trader_id: TraderId,
        instruments: &HashMap<InstrumentId, InstrumentAny>,
    ) -> anyhow::Result<Vec<Position>> {
        ensure!(
            self.orders.len() == self.executions.len(),
            "historical order evidence incomplete"
        );
        let account_id = AccountId::new_checked(format!("TBANK_SANDBOX-{}", self.account))?;
        let strategy_id = StrategyId::from("EXTERNAL");
        let mut ordered = Vec::new();
        for execution in &self.executions {
            let order = self
                .orders
                .get(&execution.operation_id)
                .context("missing historical order")?;
            let [trade] = execution.trades.as_slice() else {
                anyhow::bail!("explicit allocation required for multi-stage historical fee");
            };
            ordered.push((trade, execution, order));
        }
        ordered.sort_unstable_by_key(|(trade, execution, _)| {
            (trade.at, execution.instrument_id, trade.id)
        });
        let mut positions = HashMap::<InstrumentId, Position>::new();
        for (trade, execution, order) in ordered {
            let id = execution.instrument_id;
            let instrument = instruments
                .get(&id)
                .context("native historical instrument missing")?;
            let currency = instrument.quote_currency();
            ensure!(
                instrument.id() == id
                    && matches!(instrument, InstrumentAny::Equity(_))
                    && currency.code.as_str() == "RUB",
                "invalid native historical equity definition"
            );
            let units = Decimal::from(trade.units);
            let qty = Quantity::from_decimal_dp(units, instrument.size_precision())?;
            let exact = Decimal::try_from_i128_with_scale(trade.price_nanos, 9)?;
            let price = Price::from_decimal_dp(exact, instrument.price_precision())?;
            ensure!(
                qty.as_decimal() == units && price.as_decimal() == exact,
                "inexact historical fill"
            );
            let fee = NativeMoney::from_decimal_exact(
                Decimal::try_from_i128_with_scale(execution.commission_nanos, 9)?,
                currency,
            )?;
            let mut digest = Sha256::new();
            for component in [
                account_id.as_str(),
                order.venue_order_id.as_str(),
                trade.id.as_str(),
            ] {
                digest.update(u64::try_from(component.len())?.to_be_bytes());
                digest.update(component.as_bytes());
            }
            let event_id = UUID4::from_bytes(digest.finalize()[..16].try_into()?);
            let fill = OrderFilled::new(
                trader_id,
                strategy_id,
                id,
                ClientOrderId::new_checked(&order.request_id)?,
                order.venue_order_id,
                account_id,
                trade.id,
                execution.side,
                order.order_type,
                qty,
                price,
                currency,
                LiquiditySide::NoLiquiditySide,
                event_id,
                trade.at,
                trade.at,
                true,
                Some(external_netting_position_id(id, account_id)),
                Some(fee),
                None,
            );
            if let Some(position) = positions.get_mut(&id) {
                ensure!(
                    execution.side == OrderSide::Buy || position.signed_qty >= units,
                    "historical position would become short"
                );
                position.try_apply(&fill)?;
            } else {
                ensure!(
                    execution.side == OrderSide::Buy,
                    "historical sell has no opening position"
                );
                positions.insert(id, Position::new_checked(instrument, fill)?);
            }
        }
        let retained: HashMap<_, _> = positions
            .values()
            .filter(|position| !position.signed_qty.is_zero())
            .map(|position| (position.instrument_id, position.signed_qty))
            .collect();
        ensure!(
            retained == self.positions,
            "native position replay disagrees with broker history"
        );
        let mut result: Vec<_> = positions.into_values().collect();
        result.sort_unstable_by_key(|position| position.instrument_id);
        Ok(result)
    }
}

#[derive(Deserialize)]
struct Money {
    currency: String,
    #[serde(flatten)]
    value: Quotation,
}

impl Money {
    fn rub_nanos(&self, allow_unspecified_zero: bool) -> anyhow::Result<i128> {
        let amount = self.value.decimal()?.mantissa();
        ensure!(
            self.currency.eq_ignore_ascii_case("rub")
                || (allow_unspecified_zero && self.currency.is_empty() && amount == 0),
            "unsupported history currency"
        );
        Ok(amount)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Operation {
    id: String,
    broker_account_id: String,
    date: Timestamp,
    #[serde(rename = "type")]
    kind: String,
    state: String,
    payment: Money,
    commission: Option<Money>,
    instrument_uid: Option<String>,
    position_uid: Option<String>,
    parent_operation_id: Option<String>,
    quantity: Option<Value>,
    quantity_done: Option<Value>,
    quantity_rest: Option<Value>,
    trades_info: Option<Trades>,
}

#[derive(Deserialize)]
struct Trades {
    trades: Vec<Trade>,
}

#[derive(Deserialize)]
struct Trade {
    num: String,
    date: Timestamp,
    quantity: Value,
    price: Money,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderState {
    order_id: String,
    order_request_id: String,
    order_type: String,
    order_date: Timestamp,
    instrument_uid: String,
    direction: String,
    execution_report_status: String,
    lots_executed: Value,
    lots_requested: Value,
    executed_order_price: Money,
    executed_commission: Money,
}

pub(crate) fn verify_order(
    execution: &HistoricalSpotExecution,
    verified: &VerifiedInstrument,
    raw: Value,
) -> anyhow::Result<HistoricalSpotOrder> {
    let order: OrderState = serde_json::from_value(raw)?;
    let direction = match execution.side {
        OrderSide::Buy => "ORDER_DIRECTION_BUY",
        OrderSide::Sell => "ORDER_DIRECTION_SELL",
    };
    ensure!(
        order.order_id == execution.operation_id
            && !order.order_request_id.is_empty()
            && order.instrument_uid == verified.manifest.mapping.uid
            && order.direction == direction
            && matches!(
                order.execution_report_status.as_str(),
                "EXECUTION_REPORT_STATUS_FILL" | "EXECUTION_REPORT_STATUS_CANCELLED"
            ),
        "historical order identity or terminal state mismatch"
    );
    let placed_at = try_datetime_to_unix_nanos(order.order_date)?;
    let mut executed_units = 0_i64;
    let mut notional = 0_i128;
    for trade in &execution.trades {
        ensure!(trade.at >= placed_at, "historical trade precedes order");
        executed_units = executed_units
            .checked_add(trade.units)
            .context("order unit overflow")?;
        let amount = i128::from(trade.units)
            .checked_mul(trade.price_nanos)
            .context("order notional overflow")?;
        notional = notional
            .checked_add(amount)
            .context("order notional overflow")?;
    }
    let lots = integer(&order.lots_executed)?;
    let requested = integer(&order.lots_requested)?;
    ensure!(
        lots > 0
            && requested >= lots
            && (order.execution_report_status != "EXECUTION_REPORT_STATUS_FILL"
                || lots == requested)
            && lots.checked_mul(i64::from(verified.manifest.mapping.lot_size))
                == Some(executed_units)
            && order.executed_order_price.rub_nanos(false)? == notional
            && order.executed_commission.rub_nanos(true)? == execution.commission_nanos,
        "historical operation disagrees with broker order totals"
    );
    let order_type = match order.order_type.as_str() {
        "ORDER_TYPE_MARKET" => OrderType::Market,
        "ORDER_TYPE_LIMIT" => OrderType::Limit,
        _ => anyhow::bail!("unsupported historical order type"),
    };
    Ok(HistoricalSpotOrder {
        venue_order_id: VenueOrderId::new_checked(order.order_id)?,
        request_id: order.order_request_id,
        order_type,
        placed_at,
    })
}

pub(crate) fn replay(
    account: &str,
    opened_at: UnixNanos,
    as_of: UnixNanos,
    operations: Vec<Value>,
    inventory: &AccountObservation,
    instruments: &[VerifiedInstrument],
) -> anyhow::Result<ReconciledSpotHistory> {
    ensure!(
        inventory.account == account,
        "history inventory account mismatch"
    );
    let mut operation_ids = HashSet::new();
    let mut trade_ids = HashSet::new();
    let mut fees = HashMap::new();
    let instrument_count = instruments.len();
    let instruments: HashMap<_, _> = instruments
        .iter()
        .map(|v| (v.manifest.mapping.uid.as_str(), v))
        .collect();
    ensure!(
        instruments.len() == instrument_count,
        "duplicate history instrument UID"
    );
    let mut executions = Vec::new();
    let mut cash_nanos = 0_i128;
    let mut positions = HashMap::<_, Decimal>::new();
    for raw in operations {
        let operation: Operation = serde_json::from_value(raw)?;
        let at = try_datetime_to_unix_nanos(operation.date)?;
        ensure!(
            !operation.id.is_empty()
                && operation_ids.insert(operation.id.clone())
                && operation.broker_account_id == account
                && operation.state == "OPERATION_STATE_EXECUTED"
                && (opened_at..=as_of).contains(&at),
            "invalid sandbox history operation identity or time"
        );
        let payment = operation.payment.rub_nanos(false)?;
        cash_nanos = cash_nanos
            .checked_add(payment)
            .context("history cash overflow")?;
        let side = match operation.kind.as_str() {
            "OPERATION_TYPE_INPUT" => {
                ensure!(payment > 0, "invalid sandbox deposit");
                continue;
            }
            "OPERATION_TYPE_BROKER_FEE" => {
                let parent = operation
                    .parent_operation_id
                    .filter(|id| !id.is_empty())
                    .context("fee parent missing")?;
                ensure!(
                    payment < 0 && fees.insert(parent, payment).is_none(),
                    "invalid or duplicate history fee"
                );
                continue;
            }
            "OPERATION_TYPE_BUY" => OrderSide::Buy,
            "OPERATION_TYPE_SELL" => OrderSide::Sell,
            _ => anyhow::bail!("unsupported sandbox history operation type"),
        };
        let verified = instruments
            .get(operation.instrument_uid.as_deref().unwrap_or_default())
            .context("unverified historical trade instrument")?;
        ensure!(
            matches!(
                verified.manifest.family,
                InstrumentFamily::Share | InstrumentFamily::Fund
            ) && operation.position_uid.as_deref() == Some(verified.manifest.position_uid.as_str()),
            "historical spot identity mismatch"
        );
        let mut trades = Vec::new();
        let mut units = 0_i64;
        let mut gross = 0_i128;
        for row in operation
            .trades_info
            .context("operation trades missing")?
            .trades
        {
            let id = TradeId::new_checked(row.num)?;
            let at = try_datetime_to_unix_nanos(row.date)?;
            let qty = integer(&row.quantity)?;
            let price = row.price.rub_nanos(false)?;
            ensure!(
                trade_ids.insert(id) && qty > 0 && price > 0 && (opened_at..=as_of).contains(&at),
                "invalid or duplicate historical trade"
            );
            units = units
                .checked_add(qty)
                .context("historical quantity overflow")?;
            gross = gross
                .checked_add(
                    i128::from(qty)
                        .checked_mul(price)
                        .context("historical notional overflow")?,
                )
                .context("historical notional overflow")?;
            trades.push(HistoricalSpotTrade {
                id,
                at,
                units: qty,
                price_nanos: price,
            });
        }
        let done = integer(
            operation
                .quantity_done
                .as_ref()
                .context("filled quantity missing")?,
        )?;
        let requested = integer(
            operation
                .quantity
                .as_ref()
                .context("operation quantity missing")?,
        )?;
        let rest = operation
            .quantity_rest
            .as_ref()
            .map(integer)
            .transpose()?
            .unwrap_or_default();
        let sell = side == OrderSide::Sell;
        ensure!(
            units > 0
                && units == done
                && rest >= 0
                && units.checked_add(rest) == Some(requested)
                && payment == if sell { gross } else { -gross },
            "historical trade totals disagree with broker operation"
        );
        let aggregate_fee = operation
            .commission
            .context("operation commission missing")?
            .rub_nanos(true)?;
        ensure!(aggregate_fee <= 0, "invalid historical commission sign");
        let instrument_id = verified.manifest.mapping.instrument;
        let position = positions.entry(instrument_id).or_default();
        *position = position
            .checked_add(Decimal::from(if sell { -units } else { units }))
            .context("historical position overflow")?;
        trades.sort_unstable_by_key(|trade| (trade.at, trade.id));
        executions.push(HistoricalSpotExecution {
            operation_id: operation.id,
            instrument_id,
            side,
            commission_nanos: -aggregate_fee,
            trades,
        });
    }
    for execution in &executions {
        let payment = fees.remove(&execution.operation_id).unwrap_or_default();
        ensure!(
            payment == -execution.commission_nanos,
            "history fee disagrees with broker debit"
        );
    }
    ensure!(fees.is_empty(), "historical fee has no matching execution");
    positions.retain(|_, units| !units.is_zero());
    inventory.verify_positions(&positions)?;
    inventory.recovery_cash_balance(cash_nanos)?;
    executions.sort_unstable_by(|a, b| a.operation_id.cmp(&b.operation_id));
    Ok(ReconciledSpotHistory {
        account: account.to_owned(),
        opened_at,
        as_of,
        cash_nanos,
        positions,
        executions,
        orders: HashMap::new(),
    })
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        financial::ExactMoney, identifiers::Symbol, instruments::Equity, types::Currency,
    };
    use serde_json::json;

    use super::*;
    use crate::{
        accounts::{Holding, ObservationWindow},
        provider::InstrumentManifest,
    };

    #[rstest::rstest]
    fn replay_checks_exact_trade_payment_and_fee_debit() {
        let start = try_datetime_to_unix_nanos("2026-01-01T00:00:00Z".parse().unwrap()).unwrap();
        let end = try_datetime_to_unix_nanos("2026-01-03T00:00:00Z".parse().unwrap()).unwrap();
        let window = ObservationWindow {
            started_at: end,
            received_at: end,
        };
        let instrument = InstrumentId::from("SBER.MOEX");
        let verified = VerifiedInstrument {
            manifest: serde_json::from_value::<InstrumentManifest>(json!({
                "mapping": {
                    "instrument": "SBER.MOEX", "uid": "share",
                    "lot_size": 10, "price_precision": 2, "size_precision": 0
                },
                "family": "share", "position_uid": "position", "ticker": "SBER",
                "class_code": "TQBR", "exchange": "MOEX"
            }))
            .unwrap(),
            terms_id: "terms".into(),
            min_price_increment: Decimal::new(1, 2),
            observed_at: end,
            api_trade_available: true,
            buy_available: true,
            sell_available: true,
            source: Value::Null,
        };
        let inventory = AccountObservation {
            account: "account".into(),
            positions_window: window,
            portfolio_window: window,
            holdings: vec![Holding {
                instrument,
                uid: "share".into(),
                position_uid: "position".into(),
                terms_id: "terms".into(),
                unblocked: 10,
                blocked: 0,
                quantity: 10,
            }],
            money: vec![ExactMoney {
                currency: "RUB".parse::<Currency>().unwrap(),
                amount_nanos: 897_000_000_000,
            }],
            blocked_money: vec![],
            currency_rows: vec![],
            reported_portfolio_value: None,
            futures_margin: None,
        };
        let mut operations = vec![
            json!({
                "id": "deposit", "brokerAccountId": "account", "date": "2026-01-02T00:00:00Z",
                "type": "OPERATION_TYPE_INPUT", "state": "OPERATION_STATE_EXECUTED",
                "payment": {"currency": "rub", "units": "1000"}
            }),
            json!({
                "id": "buy", "brokerAccountId": "account", "date": "2026-01-02T10:00:00Z",
                "type": "OPERATION_TYPE_BUY", "state": "OPERATION_STATE_EXECUTED",
                "instrumentUid": "share", "positionUid": "position",
                "quantity": "10", "quantityDone": "10",
                "payment": {"currency": "rub", "units": "-100"},
                "commission": {"currency": "rub", "units": "-3"},
                "tradesInfo": {"trades": [{
                    "num": "trade", "date": "2026-01-02T10:00:00Z", "quantity": "10",
                    "price": {"currency": "rub", "units": "10"}
                }]}
            }),
            json!({
                "id": "fee", "brokerAccountId": "account", "date": "2026-01-02T10:00:01Z",
                "type": "OPERATION_TYPE_BROKER_FEE", "state": "OPERATION_STATE_EXECUTED",
                "parentOperationId": "buy", "payment": {"currency": "rub", "units": "-3"}
            }),
        ];
        let instruments = [verified];
        let mut result = replay(
            "account",
            start,
            end,
            operations.clone(),
            &inventory,
            &instruments,
        )
        .unwrap();
        assert_eq!(result.positions[&instrument], Decimal::from(10));
        assert_eq!(result.cash_nanos, 897_000_000_000);
        assert_eq!(result.executions[0].commission_nanos, 3_000_000_000);
        let mut next = replay(
            "account",
            start,
            end,
            operations.iter().rev().cloned().collect(),
            &inventory,
            &instruments,
        )
        .unwrap();
        assert!(result.verify_replay(&next).is_ok());
        // Equal cash and holdings cannot establish that the same trades occurred
        next.executions[0].trades[0].id = TradeId::from("different-trade");
        assert!(result.verify_replay(&next).is_err());
        let order = json!({
            "orderId": "buy", "orderRequestId": "request", "orderType": "ORDER_TYPE_MARKET",
            "instrumentUid": "share", "direction": "ORDER_DIRECTION_BUY",
            "executionReportStatus": "EXECUTION_REPORT_STATUS_FILL", "lotsExecuted": "1",
            "lotsRequested": "1", "orderDate": "2026-01-02T10:00:00Z",
            "executedOrderPrice": {"currency": "rub", "units": "100"},
            "executedCommission": {"currency": "rub", "units": "3"}
        });
        let confirmed =
            verify_order(&result.executions[0], &instruments[0], order.clone()).unwrap();
        result.orders.insert("buy".into(), confirmed);
        assert!(result.verify_retained_extension(&result, &[]).is_ok());
        let mut changed_history = result.clone();
        changed_history.executions[0].trades[0].id = TradeId::from("changed-trade");
        assert!(result.verify_retained_extension(&changed_history, &[]).is_err());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = crate::order_journal::OrderJournal::create(&path, "account").unwrap();
        journal.retain_rest_spot_baseline(result.clone()).unwrap();
        drop(journal);
        let len = path.metadata().unwrap().len();
        let mut journal = crate::order_journal::OrderJournal::reopen(&path, "account").unwrap();
        journal.retain_rest_spot_baseline(result.clone()).unwrap();
        assert_eq!(path.metadata().unwrap().len(), len);
        let mut conflict = result.clone();
        conflict.executions[0].trades[0].id = TradeId::from("different-trade");
        assert!(journal.retain_rest_spot_baseline(conflict).is_err());
        let equity = Equity::builder()
            .instrument_id(instrument)
            .raw_symbol(Symbol::from("SBER"))
            .currency(Currency::from("RUB"))
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .ts_event(end)
            .ts_init(end)
            .build()
            .unwrap();
        let native_instruments = HashMap::from([(instrument, InstrumentAny::Equity(equity))]);
        let trader = TraderId::from("TEST-001");
        let positions = result
            .native_positions(trader, &native_instruments)
            .unwrap();
        assert_eq!(positions[0].signed_qty, Decimal::from(10));
        assert_eq!(positions[0].commissions()[0].as_decimal(), Decimal::from(3));
        assert_eq!(
            positions[0],
            result
                .native_positions(trader, &native_instruments)
                .unwrap()[0]
        );

        let mut wrong_order = order;
        wrong_order["executedCommission"]["units"] = json!("2");
        assert!(verify_order(&result.executions[0], &instruments[0], wrong_order).is_err());
        operations[2]["parentOperationId"] = json!("foreign-buy");
        assert!(replay("account", start, end, operations, &inventory, &instruments).is_err());
    }
}

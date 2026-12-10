//! Source-matched order and fill reports for the native execution engine.
//! The adapter does not publish these reports automatically. A fill report is
//! only constructed after complete, matched terminal spot cost authority.

use std::collections::{HashMap, HashSet};
use anyhow::{Context, ensure};
use jiff::Timestamp;
use nautilus_core::datetime::try_datetime_to_unix_nanos;
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderStatus, OrderType, TimeInForce},
    financial::ExactMoney,
    identifiers::{AccountId, TradeId, VenueOrderId},
    reports::{FillReport, OrderStatusReport},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde::{Deserialize,Serialize};
use serde_json::Value;
use crate::{orders::{BrokerFillStage, BrokerOrderObservation, BrokerOrderStatus, OrderInstruction, PreparedOrder},
    tbank::{Quotation, integer}, provider::{InstrumentFamily, VerifiedInstrument}};

fn quantity(order: &PreparedOrder, lots: i64) -> anyhow::Result<Quantity> {
    let value = Decimal::from(order.native_units(lots)?);
    let qty = Quantity::from_decimal_dp(value, order.size_precision())?;
    ensure!(qty.as_decimal() == value, "inexact native quantity");
    Ok(qty)
}

fn price(value: Decimal, precision: u8) -> anyhow::Result<Price> {
    let p = Price::from_decimal_dp(value, precision)?;
    ensure!(p.as_decimal() == value, "inexact native price");
    Ok(p)
}

/// Construct a native order report from the immutable request and a broker observation.
/// The broker order date is required. Last time is the observation receipt, not an
/// invented execution time. A report alone must never generate inferred fills.
pub fn order_report(account: AccountId, order: &PreparedOrder, obs: &BrokerOrderObservation)
    -> anyhow::Result<OrderStatusReport> {
    obs.validate_retained(order)?;
    let accepted = obs.order_date.context("broker order date unavailable; query state")?;
    let (kind,tif) = match order.instruction() {
        OrderInstruction::Market => (OrderType::Market,TimeInForce::Day),
        OrderInstruction::LimitDay => (OrderType::Limit,TimeInForce::Day),
        OrderInstruction::LimitIoc => (OrderType::Limit,TimeInForce::Ioc),
        OrderInstruction::LimitFok => (OrderType::Limit,TimeInForce::Fok),
    };
    let status = match obs.status {
        BrokerOrderStatus::New => OrderStatus::Accepted,
        BrokerOrderStatus::Partial => OrderStatus::PartiallyFilled,
        BrokerOrderStatus::Filled => OrderStatus::Filled,
        BrokerOrderStatus::Cancelled => OrderStatus::Canceled,
        BrokerOrderStatus::Rejected => OrderStatus::Rejected,
    };
    let mut report = OrderStatusReport::new(account,order.instrument(),Some(order.client_order_id()),
        VenueOrderId::new_checked(&obs.venue_order_id)?,Some(order.side()),kind,tif,status,
        quantity(order,obs.lots_requested)?,quantity(order,obs.lots_executed)?,
        accepted,obs.observed_at,obs.observed_at,None);
    report.price = order.native_price().map(|p| price(p,order.price_precision())).transpose()?;
    Ok(report)
}

#[derive(Deserialize)]
struct WireMoney {
    currency: String,
    #[serde(flatten)] value: Quotation,
}
impl WireMoney {
    fn exact(self) -> anyhow::Result<ExactMoney> {
        let d = self.value.decimal()?;
        ensure!(d.scale() == 9,"invalid wire precision");
        Ok(ExactMoney { currency:self.currency.to_ascii_uppercase().parse::<Currency>()?,
            amount_nanos:d.mantissa() })
    }
}
#[derive(Deserialize)]
struct Trade {
    num: String,
    date: Timestamp,
    quantity: Value,
    price: WireMoney,
}
#[derive(Deserialize)]
struct Trades {
    #[serde(default)] trades: Vec<Trade>,
}
#[derive(Deserialize)]
#[serde(rename_all="camelCase")]
struct Operation {
    id: String,
    broker_account_id: String,
    instrument_uid: String,
    position_uid: String,
    #[serde(rename="type")] operation_type: String,
    state: String,
    quantity: Value,
    quantity_done: Value,
    quantity_rest: Option<Value>,
    commission: WireMoney,
    trades_info: Trades,
}

/// Matched actual terminal cost authority; separate from the native report,
/// since an aggregate allocated fee is not an individually broker-reported fee.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AllocatedTradeCost {
    pub stage: BrokerFillStage,
    pub commission: ExactMoney,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchedCosts {
    pub operation_id: String,
    pub costs: Vec<AllocatedTradeCost>,
}

fn allocate(total: i128, stages: &[BrokerFillStage]) -> anyhow::Result<Vec<i128>> {
    ensure!(!stages.is_empty(),"no actual execution stages");
    let weight = stages.iter().try_fold(0_u128, |a,s|
        a.checked_add(u128::try_from(s.lots)?).context("lot total overflow"))?;
    ensure!(weight>0,"zero allocation weight");
    let magnitude=total.unsigned_abs();
    let mut result=Vec::with_capacity(stages.len());
    let mut ranking=Vec::with_capacity(stages.len());
    let mut allocated=0_u128;
    for (i,s) in stages.iter().enumerate() {
        let numerator=magnitude.checked_mul(u128::try_from(s.lots)?).context("allocation overflow")?;
        let floor=numerator/weight;
        allocated=allocated.checked_add(floor).context("allocation overflow")?;
        result.push(floor);
        ranking.push((i,numerator%weight));
    }
    ranking.sort_unstable_by(|(a,ar),(b,br)| br.cmp(ar).then_with(||stages[*a].trade_id.cmp(&stages[*b].trade_id)));
    let residual=usize::try_from(magnitude.checked_sub(allocated).context("allocation exceeds total")?)?;
    ensure!(residual<=ranking.len(),"invalid allocation remainder");
    for (i,_) in ranking.into_iter().take(residual) { result[i]+=1; }
    result.into_iter().map(|n| {
        let n=i128::try_from(n)?;
        Ok(if total<0 {-n}else{n})
    }).collect()
}

/// Match one complete executed spot operation to retained broker stages. Quantity
/// in an operation is native units, while OrderState stages are documented lots.
/// Any sandbox dialect mismatch is refused, never guessed. Aggregate costs must
/// agree exactly with actual executed_commission from order state.
pub fn match_terminal_costs(order: &PreparedOrder, obs: &BrokerOrderObservation,
    stages: &[BrokerFillStage], verified: &VerifiedInstrument, operation: Value)
    -> anyhow::Result<MatchedCosts> {
    obs.validate_retained(order)?;
    ensure!(obs.status.is_terminal() && obs.lots_executed>0,"terminal filled prefix required");
    ensure!(matches!(verified.manifest.family,InstrumentFamily::Share|InstrumentFamily::Fund)
        && verified.manifest.mapping.instrument==order.instrument()
        && verified.manifest.mapping.uid==order.uid(),"spot instrument authority required");
    let op:Operation=serde_json::from_value(operation)?;
    ensure!(!op.id.is_empty() && op.broker_account_id==order.account() && op.instrument_uid==order.uid()
        && op.position_uid==verified.manifest.position_uid
        && op.state=="OPERATION_STATE_EXECUTED"
        && op.operation_type==match order.side() {OrderSide::Buy=>"OPERATION_TYPE_BUY",OrderSide::Sell=>"OPERATION_TYPE_SELL"},
        "operation identity or state mismatch");
    let done=integer(&op.quantity_done)?;
    let rest=op.quantity_rest.as_ref().map(integer).transpose()?.unwrap_or(0);
    ensure!(rest>=0 && done==order.native_units(obs.lots_executed)?
        && done.checked_add(rest)==Some(integer(&op.quantity)?),"operation cumulative quantity mismatch");
    let mut indexed=HashMap::new();
    let mut total_lots=0_i64;
    for stage in stages {
        ensure!(stage.lots>0 && stage.execution_at>=order.prepared_at()
            && stage.execution_at<=obs.observed_at && indexed.insert(stage.trade_id.as_str(),stage).is_none(),
            "invalid retained stage");
        total_lots=total_lots.checked_add(stage.lots).context("lot overflow")?;
    }
    ensure!(total_lots==obs.lots_executed,"retained stage coverage incomplete");
    let mut matched=HashSet::new();
    for row in op.trades_info.trades {
        let stage=indexed.get(row.num.as_str()).context("operation trade not retained")?;
        ensure!(matched.insert(row.num.clone()) && integer(&row.quantity)?==order.native_units(stage.lots)?
            && row.price.exact()?==stage.price && try_datetime_to_unix_nanos(row.date)?==stage.execution_at,
            "operation trade identity, quantity, price or timestamp mismatch");
    }
    ensure!(matched.len()==indexed.len(),"operation trades incomplete");
    let actual=op.commission.exact()?;
    ensure!(obs.actual_commission==Some(actual),"actual aggregate commission mismatch or unavailable");
    let allocations=allocate(actual.amount_nanos,stages)?;
    Ok(MatchedCosts { operation_id:op.id, costs:stages.iter().cloned().zip(allocations)
        .map(|(stage,amount_nanos)|AllocatedTradeCost{stage,commission:ExactMoney{currency:actual.currency,amount_nanos}}).collect() })
}

/// Verify a cumulative execution prefix independently of fee finality.
/// Partial orders can expose genuine trade facts before their aggregate
/// commission becomes final. This does not authorize a native FillReport.
///
/// # Errors
/// Rejects invalid identity, duplicate trades, future stages and incomplete
/// cumulative quantities.
pub fn verify_execution_prefix(order: &PreparedOrder, obs: &BrokerOrderObservation,
    stages: &[BrokerFillStage]) -> anyhow::Result<()> {
    obs.validate_retained(order)?;
    let mut ids = HashSet::new();
    let mut lots = 0_i64;
    for stage in stages {
        ensure!(!stage.trade_id.is_empty() && ids.insert(stage.trade_id.as_str())
            && stage.lots > 0 && stage.execution_at >= order.prepared_at()
            && stage.execution_at <= obs.observed_at && stage.price.amount_nanos > 0,
            "invalid cumulative execution stage");
        lots = lots.checked_add(stage.lots).context("execution prefix quantity overflow")?;
    }
    ensure!(lots == obs.lots_executed, "cumulative execution prefix incomplete");
    Ok(())
}

/// Compare successive cumulative execution prefixes without assuming that
/// provider stage ordering is stable. Previously observed trade facts must
/// never disappear or change. Aggregate fee changes are deliberately not
/// interpreted as per-trade commission corrections.
///
/// # Errors
/// Rejects duplicate IDs, regressing quantities and altered execution facts.
pub fn verify_execution_prefix_extension(previous: &[BrokerFillStage],
    current: &[BrokerFillStage]) -> anyhow::Result<()> {
    let mut indexed = HashMap::new();
    for stage in current {
        ensure!(stage.lots > 0 && indexed.insert(stage.trade_id.as_str(), stage).is_none(),
            "invalid or duplicate current trade");
    }
    let mut seen = HashSet::new();
    for stage in previous {
        ensure!(seen.insert(stage.trade_id.as_str())
            && indexed.get(stage.trade_id.as_str()).is_some_and(|actual| *actual == stage),
            "previously retained trade disappeared or changed");
    }
    Ok(())
}

/// Cross-check retained private facts against actual unary stages for spot
/// orders. Private quantities are security units, not lots. This never
/// interprets a bond percentage or a derivative point quotation as money.
///
/// # Errors
/// Rejects missing or extra trades, inconsistent quantity, quote or timestamp.
pub fn verify_private_spot(order:&PreparedOrder, stages:&[BrokerFillStage],
    private:&[crate::private_stream::PrivateTrade], verified:&VerifiedInstrument)
    ->anyhow::Result<()>{
    ensure!(matches!(verified.manifest.family,InstrumentFamily::Share|InstrumentFamily::Fund)
        &&verified.manifest.mapping.instrument==order.instrument()
        &&verified.manifest.mapping.uid==order.uid(),"private spot comparison requires verified spot identity");
    ensure!(private.len()==stages.len()&&!private.is_empty(),"private execution coverage incomplete");
    let mut by_id=HashMap::new();
    for stage in stages{
        ensure!(by_id.insert(stage.trade_id.as_str(),stage).is_none(),"duplicate unary trade");
    }
    for trade in private{
        let stage=by_id.remove(trade.trade_id.as_str()).context("private trade missing from unary stages")?;
        ensure!(trade.quantity==order.native_units(stage.lots)?
            &&trade.quote_nanos==stage.price.amount_nanos
            &&trade.execution_at==stage.execution_at,"private and unary execution facts disagree");
    }
    ensure!(by_id.is_empty(),"unary execution missing from private facts");
    Ok(())
}

/// Construct commission-aware native facts from a complete retained spot prefix.
/// Unmatched aggregate fees are not per-trade authority. Until terminal costs
/// are matched, each individual commission is explicitly Unknown.
///
/// # Errors
/// Rejects unverified instrument identity, incomplete stages or fee conflicts.
pub fn execution_fill_facts(account: AccountId, order: &PreparedOrder,
    obs: &BrokerOrderObservation, stages: &[BrokerFillStage],
    verified: &VerifiedInstrument, matched: Option<&MatchedCosts>)
    -> anyhow::Result<Vec<nautilus_model::reports::ExecutionFillFact>> {
    use nautilus_model::reports::{ExecutionFillFact, FillCommission};
    verify_execution_prefix(order, obs, stages)?;
    ensure!(matches!(verified.manifest.family, InstrumentFamily::Share | InstrumentFamily::Fund)
        && verified.manifest.mapping.instrument == order.instrument()
        && verified.manifest.mapping.uid == order.uid(), "spot execution identity mismatch");
    let mut final_fees = HashMap::new();
    if let Some(costs) = matched {
        let indexed: HashMap<_, _> = stages.iter().map(|stage| (stage.trade_id.as_str(), stage)).collect();
        ensure!(costs.costs.len() == indexed.len() && costs.costs.iter().all(|cost|
            indexed.get(cost.stage.trade_id.as_str()).is_some_and(|stage| *stage == &cost.stage)),
            "matched costs do not cover retained execution facts");
        for report in fill_reports(account, order, obs, costs)? {
            ensure!(final_fees.insert(report.trade_id, report.commission).is_none(),
                "duplicate final commission");
        }
    }
    let mut facts = Vec::with_capacity(stages.len());
    for stage in stages {
        let trade_id = TradeId::new_checked(&stage.trade_id)?;
        let px = Decimal::try_from_i128_with_scale(stage.price.amount_nanos, 9)?;
        let commission = final_fees.get(&trade_id).copied()
            .map_or(FillCommission::Unknown, FillCommission::Final);
        let fact = ExecutionFillFact {
            account_id: account, instrument_id: order.instrument(),
            venue_order_id: VenueOrderId::new_checked(&obs.venue_order_id)?,
            trade_id, order_side: order.side(), last_qty: quantity(order, stage.lots)?,
            last_px: price(px, order.price_precision())?, commission,
            liquidity_side: LiquiditySide::NoLiquiditySide,
            client_order_id: Some(order.client_order_id()), venue_position_id: None,
            ts_event: stage.execution_at, ts_init: obs.observed_at,
        };
        fact.validate()?;
        facts.push(fact);
    }
    facts.sort_unstable_by(|a,b| (a.ts_event, a.trade_id.as_str()).cmp(&(b.ts_event,b.trade_id.as_str())));
    Ok(facts)
}

/// Convert matched spot trade facts into native FillReports without silently
/// rounding the allocated fees or assigning a guessed maker/taker side.
pub fn fill_reports(account: AccountId, order:&PreparedOrder, obs:&BrokerOrderObservation,
    matched:&MatchedCosts) -> anyhow::Result<Vec<FillReport>> {
    obs.validate_retained(order)?;
    ensure!(obs.status.is_terminal() && !matched.operation_id.is_empty(),"terminal cost proof required");
    let actual=obs.actual_commission.context("actual fee unavailable")?;
    let mut seen=HashSet::new();
    let mut lots=0_i64;
    let mut fee=0_i128;
    let mut reports=Vec::new();
    for cost in &matched.costs {
        let stage=&cost.stage;
        ensure!(stage.lots>0 && seen.insert(stage.trade_id.as_str()) &&
            stage.execution_at>=order.prepared_at() && stage.execution_at<=obs.observed_at
            && cost.commission.currency==actual.currency,"invalid matched cost");
        lots=lots.checked_add(stage.lots).context("lot overflow")?;
        fee=fee.checked_add(cost.commission.amount_nanos).context("fee overflow")?;
        let px=Decimal::try_from_i128_with_scale(stage.price.amount_nanos,9)?;
        let fee_decimal=Decimal::try_from_i128_with_scale(cost.commission.amount_nanos,9)?;
        reports.push(FillReport::new(account,order.instrument(),VenueOrderId::new_checked(&obs.venue_order_id)?,
            TradeId::new_checked(&stage.trade_id)?,order.side(),quantity(order,stage.lots)?,
            price(px,order.price_precision())?,Money::from_decimal_exact(fee_decimal,actual.currency)?,
            LiquiditySide::NoLiquiditySide,Some(order.client_order_id()),None,stage.execution_at,obs.observed_at,None));
    }
    ensure!(lots==obs.lots_executed && fee==actual.amount_nanos,"matched totals disagree");
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cumulative_partial_prefix_is_monotonic_and_order_independent() {
        let money = ExactMoney { currency: "RUB".parse().unwrap(), amount_nanos: 100_000_000_000 };
        let a = BrokerFillStage { trade_id: "a".into(), lots: 1, price: money, execution_at: 11_u64.into() };
        let b = BrokerFillStage { trade_id: "b".into(), lots: 2, price: money, execution_at: 12_u64.into() };
        assert!(verify_execution_prefix_extension(std::slice::from_ref(&a), &[b.clone(), a.clone()]).is_ok());
        assert!(verify_execution_prefix_extension(std::slice::from_ref(&a), std::slice::from_ref(&b)).is_err());
        let mut changed = a.clone();
        changed.lots = 2;
        assert!(verify_execution_prefix_extension(std::slice::from_ref(&a), &[changed, b]).is_err());
        assert!(verify_execution_prefix_extension(&[], &[a.clone(), a]).is_err());
    }

    #[test]
    fn largest_remainder_conserves_signed_actual_fees() {
        let money=ExactMoney{currency:"RUB".parse().unwrap(),amount_nanos:100_000_000_000};
        let stages=vec![
            BrokerFillStage{trade_id:"b".into(),lots:1,price:money,execution_at:11_u64.into()},
            BrokerFillStage{trade_id:"a".into(),lots:1,price:money,execution_at:11_u64.into()},
            BrokerFillStage{trade_id:"c".into(),lots:1,price:money,execution_at:11_u64.into()},
        ];
        assert_eq!(allocate(5,&stages).unwrap(),vec![2,2,1]);
        assert_eq!(allocate(-5,&stages).unwrap(),vec![-2,-2,-1]);
    }
}

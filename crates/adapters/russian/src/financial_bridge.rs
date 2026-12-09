//! Explicit bridge from a retained, actual-cost spot order to the native
//! financial projection. This is an offline replay boundary, not a live engine
//! acknowledgement or authority to mutate a brokerage account.

use anyhow::{Context,ensure};
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::OrderSide,
    financial::{FinancialAction,FinancialEvent,FinancialProjection,FinancialReceipt,FinancialScope,
        PositionTreatment,TermsBook,QuoteConvention},
};
use rust_decimal::Decimal;

use crate::{orders::PreparedOrder,reports::MatchedCosts};

/// Explicit financial position ownership and source identity for an entire
/// terminal spot order. All fills must fit one position cycle.
#[derive(Clone,Debug)]
pub struct SpotReplayContext {
    pub scope:FinancialScope,
    pub position_id:String,
    pub source_sha256:String,
    pub available_at:UnixNanos,
    pub first_sequence:u64,
    pub expected_revision:u64,
}

/// Replay genuine, matched executions in exchange-time order. The caller
/// supplies the original sequence/revision on retry; identity is deterministic.
/// No opening position, short permission, source authentication or FX is inferred.
///
/// # Errors
/// Rejects scope, source, coverage, price/quantity and terms conflicts, or any
/// invalid member of the atomic financial batch.
pub fn replay_spot_order(projection:&mut FinancialProjection,book:&TermsBook,
    order:&PreparedOrder,costs:&MatchedCosts,context:&SpotReplayContext)
    ->anyhow::Result<Vec<FinancialReceipt>>{
    ensure!(context.scope.environment=="research"&&context.scope.account==order.account(),
        "research replay account mismatch");
    ensure!(!costs.costs.is_empty()&&costs.costs.len()<=4096,"invalid retained execution batch");
    let mut rows:Vec<_>=costs.costs.iter().collect();
    rows.sort_unstable_by(|a,b|(a.stage.execution_at,&a.stage.trade_id)
        .cmp(&(b.stage.execution_at,&b.stage.trade_id)));
    let mut events=Vec::with_capacity(rows.len());
    for (index,cost) in rows.into_iter().enumerate(){
        let stage=&cost.stage;
        let terms=book.resolve(order.instrument(),stage.execution_at,context.available_at)?;
        ensure!(matches!(terms.money.quotation,QuoteConvention::CurrencyPerUnit)
            &&stage.price.currency==terms.money.currency&&cost.commission.currency==terms.money.currency,
            "spot execution currency or quotation mismatch");
        ensure!(terms.money.lot_size==Decimal::from(order.native_units(1)?),
            "execution lot size conflicts with dated terms");
        ensure!(stage.lots>0&&stage.execution_at>=order.prepared_at(),
            "invalid retained execution time or size");
        let quantity=Decimal::from(order.native_units(stage.lots)?);
        let delta=if order.side()==OrderSide::Buy{quantity}else{-quantity};
        let price=Decimal::try_from_i128_with_scale(stage.price.amount_nanos,9)?;
        let offset=u64::try_from(index)?;
        events.push(FinancialEvent{
            scope:context.scope.clone(),
            event_id:format!("broker-fill:{}:{}",order.request_id(),stage.trade_id),
            source_sha256:context.source_sha256.clone(),effective_at:stage.execution_at,
            available_at:context.available_at,
            sequence:context.first_sequence.checked_add(offset).context("sequence overflow")?,
            expected_revision:context.expected_revision.checked_add(offset).context("revision overflow")?,
            action:FinancialAction::Fill{position_id:context.position_id.clone(),instrument:order.instrument(),
                terms_id:terms.id.clone(),treatment:PositionTreatment::Spot,trade_id:stage.trade_id.clone(),
                delta,price,accrued_per_bond:None,commission:cost.commission},
        });
    }
    projection.apply_batch(book,events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orders::tests::{fixture,prepared};
    use crate::{orders::BrokerFillStage,reports::AllocatedTradeCost};
    use nautilus_model::financial::{CashAuthority,ExactMoney};
    #[test]
    fn retained_costs_replay_exactly_once(){
        let order=prepared();
        let (_,terms)=fixture();
        let currency=terms.money.currency;
        let book=TermsBook::new(vec![terms]).unwrap();
        let scope=FinancialScope{dataset:"fixture".into(),environment:"research".into(),account:order.account().into()};
        let mut p=FinancialProjection::new(scope.clone(),CashAuthority::Calculated,
            vec![ExactMoney{currency,amount_nanos:10_000_000_000_000}]).unwrap();
        let costs=MatchedCosts{operation_id:"operation".into(),costs:vec![AllocatedTradeCost{
            stage:BrokerFillStage{trade_id:"actual".into(),lots:2,
                price:ExactMoney{currency,amount_nanos:100_250_000_000},execution_at:12_u64.into()},
            commission:ExactMoney{currency,amount_nanos:7}}]};
        let context=SpotReplayContext{scope,position_id:"p".into(),source_sha256:"a".repeat(64),
            available_at:13_u64.into(),first_sequence:1,expected_revision:0};
        let receipts=replay_spot_order(&mut p,&book,&order,&costs,&context).unwrap();
        assert_eq!(p.balance(currency),Some(7_994_999_999_993));
        assert_eq!(p.position("p").unwrap().quantity(),Decimal::from(20));
        assert_eq!(replay_spot_order(&mut p,&book,&order,&costs,&context).unwrap(),receipts);
    }
}

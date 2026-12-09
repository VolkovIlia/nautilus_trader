//! Materialized private account inventory for the narrow unencumbered RUB
//! cash policy. Incremental position messages update only explicit rows;
//! missing rows do not erase previous observations. Portfolio is independent.
use std::collections::{HashMap,HashSet};
use anyhow::{Context,ensure};
use nautilus_model::{financial::ExactMoney,types::Currency};
use rust_decimal::Decimal;
use crate::{accounts::AccountObservation,financial_stream::{FinancialPayload,HoldingKind,StreamHolding,StreamWallet}};

#[derive(Clone,Debug)]
pub(crate) struct PositionInventory{
    money:HashMap<Currency,ExactMoney>,
    blocked:HashMap<Currency,ExactMoney>,
    holdings:HashMap<String,StreamHolding>,
}
impl PositionInventory{
    pub(crate) fn initial(payload:&FinancialPayload)->anyhow::Result<Self>{
        let FinancialPayload::Initial{money,blocked,holdings,loading}=payload else{
            anyhow::bail!("initial private positions required");
        };
        ensure!(!loading,"private position limits still loading");
        let result=Self{money:money.iter().map(|m|(m.currency,*m)).collect(),
            blocked:blocked.iter().map(|m|(m.currency,*m)).collect(),
            holdings:holdings.iter().map(|h|(h.instrument.clone(),h.clone())).collect()};
        ensure!(result.money.len()==money.len()&&result.blocked.len()==blocked.len()
            &&result.holdings.len()==holdings.len(),"duplicate initial inventory identity");
        result.validate_identity()?;
        Ok(result)
    }
    fn validate_identity(&self)->anyhow::Result<()>{
        let mut positions=HashSet::new();
        ensure!(self.holdings.values().all(|row|positions.insert(&row.position)),
            "duplicate private position identity");
        Ok(())
    }
    pub(crate) fn updated(&self,wallets:&[StreamWallet],holdings:&[StreamHolding])->anyhow::Result<Self>{
        let mut result=self.clone();
        for w in wallets{
            ensure!(w.available.currency==w.blocked.currency,"wallet currency mismatch");
            result.money.insert(w.available.currency,w.available);
            result.blocked.insert(w.blocked.currency,w.blocked);
        }
        for h in holdings{
            if let Some(old)=result.holdings.get(&h.instrument){
                ensure!(old.position==h.position&&old.kind==h.kind&&old.instrument_type==h.instrument_type,
                    "private holding identity changed");
            }
            result.holdings.insert(h.instrument.clone(),h.clone());
        }
        result.validate_identity()?;
        Ok(result)
    }
    pub(crate) fn verify(&self,rest:&AccountObservation,portfolio:&FinancialPayload)->anyhow::Result<()>{
        let rest_money:HashMap<_,_>=rest.money.iter().map(|m|(m.currency,*m)).collect();
        ensure!(rest_money.len()==1&&self.money==rest_money,
            "private and REST cash inventories disagree");
        ensure!(self.blocked.values().all(|m|m.amount_nanos==0&&rest_money.contains_key(&m.currency)),
            "private monetary encumbrance or unknown wallet");
        let rest_rows:HashMap<_,_>=rest.holdings.iter().map(|h|(h.uid.as_str(),h)).collect();
        for h in self.holdings.values(){
            ensure!(h.kind==HoldingKind::Security&&matches!(h.instrument_type.as_str(),"share"|"etf")
                &&!h.exchange_blocked&&h.blocked==0&&h.balance>=0,"unsupported private holding");
            if let Some(row)=rest_rows.get(h.instrument.as_str()){
                ensure!(row.position_uid==h.position&&row.unblocked==h.balance&&row.blocked==h.blocked
                    &&row.quantity==h.balance,"private and REST holding differ");
            }else{
                ensure!(h.balance==0,"nonzero private holding absent from REST");
            }
        }
        for row in &rest.holdings{
            ensure!(row.quantity==0||self.holdings.contains_key(&row.uid),
                "nonzero REST holding absent from private inventory");
        }
        let FinancialPayload::Portfolio{rows,virtual_count,..}=portfolio else{
            anyhow::bail!("private portfolio observation required");
        };
        ensure!(*virtual_count==0,"virtual portfolio positions unsupported");
        let currencies:HashMap<_,_>=rest.currency_rows.iter().map(|r|(r.uid.as_str(),r)).collect();
        let mut seen=HashSet::new();
        for row in rows{
            ensure!(!row.blocked&&row.blocked_lots_nanos.is_none_or(|n|n==0)
                &&row.quantity_nanos>=0&&seen.insert(row.instrument.as_str()),"blocked or invalid private portfolio row");
            if row.instrument_type=="currency"{
                let expected=currencies.get(row.instrument.as_str()).context("unknown private portfolio currency")?;
                ensure!(expected.position_uid==row.position&&expected.quantity==
                    Decimal::try_from_i128_with_scale(row.quantity_nanos,9)?,"private currency quantity differs");
            }else{
                ensure!(matches!(row.instrument_type.as_str(),"share"|"etf"),"unsupported private portfolio family");
                if let Some(expected)=rest_rows.get(row.instrument.as_str()){
                    ensure!(expected.position_uid==row.position&&i128::from(expected.quantity)*1_000_000_000==row.quantity_nanos,
                        "private portfolio and REST quantity differ");
                    if let Some(holding)=self.holdings.get(&row.instrument){
                        ensure!(holding.instrument_type==row.instrument_type,"private portfolio holding family differs");
                    }
                }else{
                    ensure!(row.quantity_nanos==0,"unknown nonzero private portfolio holding");
                }
            }
        }
        ensure!(rest.holdings.iter().all(|h|h.quantity==0||seen.contains(h.uid.as_str()))
            &&rest.currency_rows.iter().all(|r|seen.contains(r.uid.as_str())),
            "private portfolio coverage incomplete");
        Ok(())
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    use crate::accounts::{Holding,ObservationWindow};
    use crate::financial_stream::StreamPortfolioRow;
    use nautilus_core::UnixNanos;
    #[test]
    fn updates_preserve_omitted_rows_and_detect_cash_and_quantity_drift(){
        let rub:Currency="RUB".parse().unwrap();
        let cash=ExactMoney{currency:rub,amount_nanos:100_000_000_000};
        let zero=ExactMoney{currency:rub,amount_nanos:0};
        let holding=StreamHolding{kind:HoldingKind::Security,instrument:"uid".into(),position:"pos".into(),
            instrument_type:"share".into(),balance:10,blocked:0,exchange_blocked:false};
        let initial=FinancialPayload::Initial{money:vec![cash],blocked:vec![],holdings:vec![holding.clone()],loading:false};
        let inventory=PositionInventory::initial(&initial).unwrap();
        let window=ObservationWindow{started_at:UnixNanos::from(1),received_at:UnixNanos::from(2)};
        let rest=AccountObservation{account:"a".into(),positions_window:window,portfolio_window:window,
            holdings:vec![Holding{instrument:"TEST.MOEX".parse().unwrap(),uid:"uid".into(),position_uid:"pos".into(),
                terms_id:"t".into(),unblocked:10,blocked:0,quantity:10}],money:vec![cash],
            blocked_money:vec![],currency_rows:vec![],reported_portfolio_value:None};
        let portfolio=FinancialPayload::Portfolio{rows:vec![StreamPortfolioRow{instrument:"uid".into(),
            position:"pos".into(),instrument_type:"share".into(),quantity_nanos:10_000_000_000,
            blocked:false,blocked_lots_nanos:None}],total:None,virtual_count:0};
        assert!(inventory.verify(&rest,&portfolio).is_ok());
        let updated=inventory.updated(&[StreamWallet{available:cash,blocked:zero}],&[]).unwrap();
        assert!(updated.verify(&rest,&portfolio).is_ok());
        let wrong=updated.updated(&[],&[StreamHolding{balance:11,..holding}]).unwrap();
        assert!(wrong.verify(&rest,&portfolio).is_err());
        let wrong=updated.updated(&[StreamWallet{available:zero,blocked:zero}],&[]).unwrap();
        assert!(wrong.verify(&rest,&portfolio).is_err());
    }
}

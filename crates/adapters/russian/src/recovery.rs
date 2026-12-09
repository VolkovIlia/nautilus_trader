//! Verify that every retained terminal order is represented by actual native
//! order events. Enqueueing a report is not evidence of application.
//! A missing or divergent cache is an explicit recovery blocker.

use std::collections::{HashMap,HashSet};
use anyhow::{Context,ensure};
use nautilus_core::{UUID4,UnixNanos};
use nautilus_model::{
    accounts::{Account,AccountAny},
    enums::AccountType,
    events::{AccountState,OrderEventAny,OrderFilled},
    identifiers::{AccountId,TradeId,TraderId},
    orders::{Order,OrderAny},
    reports::FillReport,
    types::AccountBalance,
};
use crate::{order_journal::OrderJournal,reports::{order_report,fill_reports}};

// Do not apply an absolute broker cash observation to a locally calculated
// account: that would mix authorities and could double-count cash deltas.
pub(crate) fn verify_reported_cash_account(account:&AccountAny)->anyhow::Result<()>{
    ensure!(matches!(account,AccountAny::Cash(_))&&!Account::calculated_account_state(account),
        "broker refresh requires a reported-only native cash account");
    let balances=account.balances();
    ensure!(balances.len()==1&&balances.values().all(|b|
        b.currency.code.as_str()=="RUB"&&b.locked.as_decimal().is_zero()&&b.total==b.free),
        "native cash account is not an unencumbered RUB wallet");
    Ok(())
}
pub(crate) fn cash_refresh_event(account:&AccountAny,balance:AccountBalance,at:UnixNanos)
    ->anyhow::Result<Option<AccountState>>{
    verify_reported_cash_account(account)?;
    let prior=account.last_event().context("native account has no state event")?;
    ensure!(at>=prior.ts_event&&at>=prior.ts_init,"broker cash observation predates native account state");
    ensure!(account.base_currency()==Some(balance.currency)&&balance.currency.code.as_str()=="RUB"
        &&balance.locked.as_decimal().is_zero()&&balance.total==balance.free,
        "cash refresh changes account currency or encumbrance policy");
    if account.balance(Some(balance.currency))==Some(&balance){return Ok(None);}
    let currency=balance.currency;
    Ok(Some(AccountState::new(Account::id(account),AccountType::Cash,vec![balance],vec![],
        true,UUID4::new(),at,at,Some(currency))))
}

fn match_fill(actual:&OrderFilled,expected:&FillReport)->anyhow::Result<()>{
    ensure!(actual.account_id==expected.account_id
        &&actual.instrument_id==expected.instrument_id
        &&Some(actual.client_order_id)==expected.client_order_id
        &&actual.venue_order_id==expected.venue_order_id
        &&actual.trade_id==expected.trade_id
        &&actual.order_side==expected.order_side
        &&actual.last_qty==expected.last_qty
        &&actual.last_px==expected.last_px
        &&actual.commission==Some(expected.commission)
        &&actual.ts_event==expected.ts_event,
        "native execution differs from retained actual trade or commission");
    Ok(())
}

// The snapshots are copied on the core thread, before entering an async
// worker. The journal is checked again under exclusive ownership before RPC.
pub(crate) fn verify_applied(journal:&OrderJournal,account:AccountId,trader:TraderId,
    snapshots:&[(UUID4,OrderAny)])->anyhow::Result<()>{
    let requests=journal.requests();
    ensure!(requests.len()==snapshots.len(),"retained order inventory changed");
    let mut seen=HashSet::new();
    journal.verify_private_inventory()?;
    for (id,order) in snapshots{
        ensure!(seen.insert(*id),"duplicate native order snapshot");
        let intent=journal.order(*id).context("native snapshot lacks retained intent")?;
        let obs=journal.latest(*id).context("unknown submission outcome")?;
        ensure!(obs.status.is_terminal(),"active retained order prevents new admission");
        let report=order_report(account,intent,obs)?;
        ensure!(order.account_id()==Some(account)&&order.trader_id()==trader
            &&Some(order.client_order_id())==report.client_order_id
            &&order.instrument_id()==report.instrument_id
            &&order.venue_order_id()==Some(report.venue_order_id)
            &&Some(order.order_side())==report.order_side
            &&order.order_type()==report.order_type
            &&order.time_in_force()==report.time_in_force
            &&order.quantity()==report.quantity
            &&order.price()==report.price
            &&order.status()==report.order_status
            &&order.filled_qty()==report.filled_qty,
            "native order is missing or differs from terminal broker state");
        let expected=if obs.lots_executed==0{Vec::new()}else{
            let matched=journal.matched_costs(*id).context("actual costs not retained")?;
            fill_reports(account,intent,obs,matched)?
        };
        let mut by_id:HashMap<TradeId,&FillReport>=expected.iter().map(|f|(f.trade_id,f)).collect();
        ensure!(by_id.len()==expected.len(),"duplicate expected trade");
        // Inspect original events, not quantity_fills(), which deduplicates.
        // Corrections are not yet supported by this bounded recovery policy.
        for event in order.events(){
            match event{
                OrderEventAny::Filled(actual)=>{
                    let expected=by_id.remove(&actual.trade_id).context("unexpected or duplicate native trade")?;
                    match_fill(actual,expected)?;
                }
                OrderEventAny::FillVoided(_)=>anyhow::bail!("native fill correction requires explicit recovery"),
                _=>{}
            }
        }
        ensure!(by_id.is_empty(),"confirmed broker fill has not been applied to native order");
    }
    Ok(())
}

#[cfg(test)]
mod tests{
    use super::*;
    use nautilus_model::{enums::{LiquiditySide,OrderSide,OrderType},
        identifiers::{ClientOrderId,InstrumentId,StrategyId,VenueOrderId},
        types::{Currency,Money,Price,Quantity}};
    #[test]
    fn cash_refresh_never_mixes_authority_or_reapplies_unchanged_cash(){
        let rub:Currency="RUB".parse().unwrap();
        let make_balance=|amount:&str|{
            let money=Money::from_decimal_exact(amount.parse().unwrap(),rub).unwrap();
            AccountBalance::new_checked(money,Money::zero(rub),money).unwrap()
        };
        let initial=make_balance("100");
        let state=AccountState::new(AccountId::from("TBANK_SANDBOX-1"),AccountType::Cash,
            vec![initial.clone()],vec![],true,UUID4::new(),10_u64.into(),10_u64.into(),Some(rub));
        let mut account=AccountAny::from(state);
        assert!(cash_refresh_event(&account,initial,11_u64.into()).unwrap().is_none());
        assert!(cash_refresh_event(&account,make_balance("90"),9_u64.into()).is_err());
        let event=cash_refresh_event(&account,make_balance("90"),11_u64.into()).unwrap().unwrap();
        assert_eq!(event.balances,vec![make_balance("90")]);
        assert!(event.is_reported);
        account.set_calculate_account_state(true);
        assert!(cash_refresh_event(&account,make_balance("90"),11_u64.into()).is_err());
    }

    #[test]
    fn matching_fill_requires_exact_cost_and_source_clock(){
        let account=AccountId::from("TBANK_SANDBOX-1");
        let instrument=InstrumentId::from("TEST.MOEX");
        let venue=VenueOrderId::from("venue");
        let client=ClientOrderId::from("client");
        let trade=TradeId::from("trade");
        let currency:Currency="RUB".parse().unwrap();
        let qty=Quantity::from("10");
        let px=Price::from("100.25");
        let fee=Money::from_decimal_exact("0.12".parse().unwrap(),currency).unwrap();
        let report=FillReport::new(account,instrument,venue,trade,OrderSide::Buy,qty,px,fee,
            LiquiditySide::NoLiquiditySide,Some(client),None,12_u64.into(),13_u64.into(),None);
        let mut event=OrderFilled::new(TraderId::from("TRADER-001"),StrategyId::from("TEST-001"),
            instrument,client,venue,account,trade,OrderSide::Buy,OrderType::Limit,qty,px,currency,
            LiquiditySide::NoLiquiditySide,UUID4::new(),12_u64.into(),14_u64.into(),true,None,Some(fee),None);
        assert!(match_fill(&event,&report).is_ok());
        event.commission=None;
        assert!(match_fill(&event,&report).is_err());
        event.commission=Some(fee);
        event.ts_event=13_u64.into();
        assert!(match_fill(&event,&report).is_err());
    }
}

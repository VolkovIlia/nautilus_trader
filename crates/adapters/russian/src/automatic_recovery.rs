//! Bounded, core-clock-driven recovery of known sandbox orders and cash.
//! The callback reads CacheView only on the core thread. Owned workers receive
//! cloned snapshots and perform read-only broker queries, never resubmission.

use std::{cell::{Cell,RefCell},rc::Rc,
    sync::{Arc,Mutex as StdMutex,atomic::{AtomicBool,Ordering}},time::Duration};
use anyhow::{Context,ensure};
use nautilus_common::{cache::CacheView,clock::Clock,live::sender::EventSender,
    messages::{ExecutionEvent,execution::ExecutionReport},timer::{TimeEvent,TimeEventCallback}};
use nautilus_core::UUID4;
use nautilus_live::task::TaskSpawner;
use nautilus_model::{enums::OrderStatus,identifiers::{AccountId,TraderId},orders::Order,
    types::AccountBalance};
use tokio::sync::Mutex;
use crate::{execution::SandboxOrderClient,private_supervisor::PrivateHealth,
    provider::VerifiedInstrument,order_journal::FinancialSource,recovery};

const MAX_ORDERS:usize=128;
const INTERVAL:Duration=Duration::from_secs(15);

struct Busy(Arc<AtomicBool>);
impl Drop for Busy{
    fn drop(&mut self){self.0.store(false,Ordering::Release);}
}
fn acquire(busy:&Arc<AtomicBool>)->Option<Busy>{
    busy.compare_exchange(false,true,Ordering::AcqRel,Ordering::Acquire).ok()
        .map(|_|Busy(busy.clone()))
}
// Advance at selection time, not on successful RPC completion: a permanently
// unresolved order must not starve other retained orders or their final fees.
// The journal supplies deterministic request ordering and MAX_ORDERS bounds work.
fn next_recovery_target(len:usize,cursor:&Cell<usize>,mut needs_recovery:impl FnMut(usize)->bool)
    ->Option<usize>{
    if len==0{cursor.set(0);return None;}
    let start=cursor.get()%len;
    for offset in 0..len{
        let index=(start+offset)%len;
        if needs_recovery(index){
            cursor.set((index+1)%len);
            return Some(index);
        }
    }
    None
}

#[derive(Clone)]
struct CashCut{requests:Vec<UUID4>,balance:AccountBalance}

pub(crate) struct AutoRecovery{
    pub owner:Arc<Mutex<SandboxOrderClient>>,
    pub cache:CacheView,
    pub account:AccountId,
    pub client_id:nautilus_model::identifiers::ClientId,
    pub trader:TraderId,
    pub health:PrivateHealth,
    pub financial_source:FinancialSource,
    pub startup_verified:Arc<AtomicBool>,
    pub instruments:Vec<VerifiedInstrument>,
    pub max_age:u64,
    pub max_pages:usize,
    pub sender:EventSender<ExecutionEvent>,
    pub spawner:TaskSpawner,
}

impl AutoRecovery{
    pub(crate) fn install(self,clock:&Rc<RefCell<dyn Clock>>,name:&str)->anyhow::Result<()>{
        let busy=Arc::new(AtomicBool::new(false));
        let cash=Arc::new(StdMutex::new(None::<CashCut>));
        let cursor=Cell::new(0_usize);
        let cancel=self.spawner.cancellation_token();
        let callback:Rc<dyn Fn(TimeEvent)>=Rc::new(move |_|{
            if cancel.is_cancelled() || !self.startup_verified.load(Ordering::Acquire)
                || !self.health.is_healthy() { return; }
            let Some(lease)=acquire(&busy) else{return;};
            if let Err(error)=self.tick(lease,&cash,&cursor){
                log::debug!("T-Bank automatic recovery deferred: {error:#}");
            }
        });
        clock.try_borrow_mut()?.set_timer(name,INTERVAL,None,None,
            Some(TimeEventCallback::from(callback)),Some(false),Some(false))
    }

    fn tick(&self,lease:Busy,cash:&Arc<StdMutex<Option<CashCut>>>,cursor:&Cell<usize>)->anyhow::Result<()>{
        let owner=self.owner.try_lock().context("sandbox command lane busy")?;
        let requests=owner.journal().requests();
        if requests.is_empty(){return Ok(());}
        ensure!(requests.len()<=MAX_ORDERS,"automatic recovery order budget exceeded");
        let (native,positions,snapshots,evidence)={
            let cache=self.cache.try_borrow()?;
            let native=cache.account(&self.account).context("native cash account unavailable")?.cloned();
            recovery::reported_rub_balance(&native)?;
            let positions = recovery::sandbox_position_quantities(
                owner.journal(), &cache, self.account, self.trader,
            )?;
            let snapshots=recovery::capture_retained_orders(
                owner.journal(),&cache,self.account,self.trader,self.client_id,None)?;
            let evidence=recovery::RecoveryFeeEvidence::capture(&cache,self.account,&snapshots)?;
            (native,positions,snapshots,evidence)
        };
        if let Some(request) = owner.journal().unconfirmed_replacement() {
            let original = owner.journal().replacement_target(request).context("replacement target missing")?;
            let cached = snapshots.iter().find(|(id, _)| *id == original)
                .context("native replacement target missing")?.1.clone();
            let inner = Arc::clone(&self.owner);
            let sender = self.sender.clone();
            let health = self.health.clone();
            let cancel = self.spawner.cancellation_token();
            self.spawner.spawn_named("tbank-replacement-recovery", async move {
                let _lease = lease;
                let result = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    result = async {
                        let mut owner = inner.try_lock().context("sandbox command lane busy")?;
                        ensure!(health.is_healthy() && owner.journal().unconfirmed_replacement() == Some(request),
                            "replacement generation or intent changed");
                        ensure!(owner.reconcile_replacement().await? == Some(request),
                            "replacement outcome unresolved");
                        if let Some(update) = crate::execution_client::retained_replacement_update(&owner, request, &cached)? {
                            sender.send(ExecutionEvent::Order(update))
                                .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
                        }
                        Ok::<(), anyhow::Error>(())
                    } => result,
                };
                if let Err(error) = result { log::debug!("Sandbox replacement recovery deferred: {error:#}"); }
            })?;
            return Ok(());
        }
        for (request, cached) in &snapshots {
            if let Some(update) = crate::execution_client::retained_replacement_update(&owner, *request, cached)? {
                self.sender.send(ExecutionEvent::Order(update))
                    .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
                return Ok(());
            }
        }
        let target=next_recovery_target(snapshots.len(),cursor,|index|{
            let (id,order)=&snapshots[index];
            evidence.verify_order_applied(owner.journal(),self.account,self.trader,*id,order).is_err()
        });
        if target.is_none(){
            evidence.verify_applied(owner.journal(),self.account,self.trader,&snapshots)?;
            let synced=cash.lock().map_err(|_|anyhow::anyhow!("cash cut lock poisoned"))?;
            if synced.as_ref().is_some_and(|cut|cut.requests==requests
                &&native.balance(Some(cut.balance.currency))==Some(&cut.balance)){return Ok(());}
        }
        drop(owner);
        let inner=Arc::clone(&self.owner);
        let cash=Arc::clone(cash);
        let health=self.health.clone();
        let instruments=self.instruments.clone();
        let account=self.account;
        let client_id=self.client_id;
        let trader=self.trader;
        let financial_source=self.financial_source;
        let max_age=self.max_age;
        let pages=self.max_pages;
        let sender=self.sender.clone();
        let cancel=self.spawner.cancellation_token();
        self.spawner.spawn_named("tbank-auto-recovery",async move{
            let _lease=lease;
            let result=tokio::select!{
                biased;
                ()=cancel.cancelled()=>return,
                result=async{
                    let mut owner=inner.try_lock().context("sandbox command lane busy")?;
                    ensure!(health.is_healthy()&&owner.journal().requests()==requests,
                        "private generation or retained inventory changed");
                    if let Some(index)=target{
                        let (id,cached)=&snapshots[index];
                        let obs=owner.recover(*id).await?;
                        let order=owner.journal().order(*id).context("retained order missing")?;
                        let report=crate::reports::order_report(account,order,&obs)?;
                        let verified=instruments.iter().find(|v|v.manifest.mapping.instrument==order.instrument())
                            .context("missing verified execution instrument")?;
                        if !obs.status.is_terminal(){
                            let stages=owner.journal().complete_execution_prefix(*id)?;
                            let private=owner.journal().private_trades_for(*id)?;
                            if !private.is_empty(){
                                crate::reports::verify_private_spot(order,&stages,&private,verified)?;
                            }
                            let facts=owner.retained_execution_facts(*id,verified)?;
                            let complete=recovery::verify_active_fact_prefix(cached,trader,&report,&facts)?;
                            ensure!(health.is_healthy(),"private generation changed during partial recovery");
                            // A submitted native order needs actual venue acceptance
                            // before the execution engine can apply partial facts.
                            // The authoritative-fill fence prevents inferred fills.
                            if cached.status()==OrderStatus::Submitted{
                                sender.send(ExecutionEvent::Report(ExecutionReport::Order(Box::new(report))))
                                    .map_err(|_|anyhow::anyhow!("execution receiver closed"))?;
                            }else if !complete && !cached.is_pending_cancel()
                                && !cached.is_open(){
                                anyhow::bail!("active native order requires explicit lifecycle recovery");
                            }
                            crate::execution_client::publish_execution_facts(&owner,*id,verified,client_id,&sender)?;
                            return Ok::<(),anyhow::Error>(());
                        }
                        let fills=owner.fills_for_observation(account,*id,&obs,verified,pages).await?;
                        let (complete,fee_pending)=evidence.preflight_terminal_report(cached,trader,&report,&fills)?;
                        ensure!(health.is_healthy(),"private generation changed during order recovery");
                        // Preflight precedes any publication. A legitimate deferred
                        // fee can progress independently of a completed lifecycle.
                        if obs.lots_executed>0&&(!complete||fee_pending){
                            crate::execution_client::publish_execution_facts(&owner,*id,verified,client_id,&sender)?;
                        }
                        if !complete{
                            // A pending cancel is not evidence that the order was
                            // canceled. Do not regress it to a nonterminal status.
                            ensure!(!cached.is_pending_cancel()||report.order_status.is_closed(),
                                "cancellation outcome not yet terminal");
                            sender.send(ExecutionEvent::Report(ExecutionReport::OrderWithFills(Box::new(report),fills)))
                                .map_err(|_|anyhow::anyhow!("execution receiver closed"))?;
                        }
                    }else{
                        evidence.verify_applied(owner.journal(),account,trader,&snapshots)?;
                        let (balance,at)=owner.refresh_cash(&instruments,financial_source,&positions,max_age).await?;
                        ensure!(health.is_healthy(),"private generation changed during cash refresh");
                        if let Some(event)=recovery::cash_refresh_event(&native,balance.clone(),at)?{
                            sender.send(ExecutionEvent::Account(event))
                                .map_err(|_|anyhow::anyhow!("account state receiver closed"))?;
                        }
                        *cash.lock().map_err(|_|anyhow::anyhow!("cash cut lock poisoned"))?=
                            Some(CashCut{requests,balance});
                    }
                    Ok::<(),anyhow::Error>(())
                }=>result,
            };
            if let Err(error)=result{log::debug!("T-Bank automatic recovery withheld: {error:#}");}
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn recovery_rotation_does_not_starve_later_unsettled_orders(){
        let cursor=Cell::new(0);
        // Index 0 stays unresolved (including a failed RPC); index 1 is already
        // verified; index 2 must still be selected to reconcile its final fees.
        assert_eq!(next_recovery_target(3,&cursor,|i|i!=1),Some(0));
        assert_eq!(next_recovery_target(3,&cursor,|i|i!=1),Some(2));
        assert_eq!(next_recovery_target(3,&cursor,|i|i!=1),Some(0));
        assert_eq!(next_recovery_target(3,&cursor,|_|false),None);
        assert_eq!(next_recovery_target(3,&cursor,|i|i==2),Some(2));
        cursor.set(127);
        assert_eq!(next_recovery_target(2,&cursor,|_|true),Some(1));
        assert_eq!(next_recovery_target(0,&cursor,|_|true),None);
        assert_eq!(cursor.get(),0);
    }

    #[test]
    fn automatic_worker_lease_is_exclusive_and_released(){
        let busy=Arc::new(AtomicBool::new(false));
        let first=acquire(&busy).unwrap();
        assert!(acquire(&busy).is_none());
        drop(first);
        assert!(acquire(&busy).is_some());
    }
}

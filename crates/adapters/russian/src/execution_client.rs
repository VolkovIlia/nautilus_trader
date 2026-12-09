//! Native ExecutionClient reconciliation adapter for an existing sandbox journal.
//! Explicitly read-only until account/risk authority and durable fill application
//! are integrated. Incomplete venue coverage is an error, not a flat inventory.

use std::{any::Any,cell::RefCell,rc::Rc,path::PathBuf,collections::HashSet,sync::Arc,time::Duration};
use anyhow::{Context,ensure};
use async_trait::async_trait;
use nautilus_common::{
    cache::CacheView,clock::Clock,clients::ExecutionClient,
    factories::{ClientConfig,ExecutionClientFactory},
    live::runner::try_get_exec_event_sender,
    messages::{ExecutionEvent,execution::ExecutionReport},
    messages::execution::{SubmitOrder,SubmitOrderList,ModifyOrder,BatchModifyOrders,
        CancelOrder,CancelAllOrders,BatchCancelOrders,QueryOrder,QueryAccount,
        GenerateOrderStatusReport,GenerateOrderStatusReports,GenerateFillReports,GeneratePositionStatusReports},
};
use nautilus_core::{Params,UUID4,UnixNanos,string::secret::SecretString};
use nautilus_model::{
    accounts::AccountAny,enums::OmsType,
    identifiers::{AccountId,ClientId,InstrumentId,TraderId,Venue,ClientOrderId,VenueOrderId},
    reports::{OrderStatusReport,FillReport,PositionStatusReport,ExecutionMassStatus},
    types::{AccountBalance,MarginBalance},
};
use tokio::sync::Mutex;
use nautilus_live::task::TaskGroup;
use crate::{execution::SandboxOrderClient,provider::VerifiedInstrument};

/// Read-only sandbox reconciliation configuration; the journal must already exist.
#[derive(Clone,Debug)]
pub struct TBankReconciliationConfig {
    pub broker_account:String,
    pub token:SecretString,
    pub journal_path:PathBuf,
    pub timeout_secs:u64,
    pub max_operation_pages:usize,
    pub instruments:Vec<VerifiedInstrument>,
}
impl ClientConfig for TBankReconciliationConfig {
    fn as_any(&self)->&dyn Any{self}
}

/// An opt-in native ExecutionClient for querying retained broker orders.
/// It cannot place/cancel orders or claim complete financial recovery.
#[derive(Debug)]
pub struct TBankReconciliationClient {
    id:ClientId,
    account:AccountId,
    inner:Arc<Mutex<SandboxOrderClient>>,
    tasks:TaskGroup,
    instruments:Vec<VerifiedInstrument>,
    max_pages:usize,
    connected:bool,
}
impl TBankReconciliationClient {
    /// Construct without network calls, and exclusively lock the existing journal.
    pub fn new(id:ClientId,config:&TBankReconciliationConfig)->anyhow::Result<Self>{
        ensure!((1..=100).contains(&config.max_operation_pages),"invalid operation page budget");
        let mut ids=HashSet::new();
        let mut uids=HashSet::new();
        for v in &config.instruments {
            ensure!(ids.insert(v.manifest.mapping.instrument)&&uids.insert(&v.manifest.mapping.uid),
                "duplicate reconciliation instrument");
        }
        let account=AccountId::new_checked(format!("TBANK_SANDBOX-{}",config.broker_account))?;
        let inner=SandboxOrderClient::reopen(&config.journal_path,&config.broker_account,
            config.token.clone(),config.timeout_secs)?;
        Ok(Self{id,account,inner:Arc::new(Mutex::new(inner)),tasks:TaskGroup::new(),instruments:config.instruments.clone(),
            max_pages:config.max_operation_pages,connected:false})
    }
    fn ready(&self)->anyhow::Result<()>{
        ensure!(self.connected,"sandbox reconciliation client disconnected");
        Ok(())
    }
    fn find(&self,inner:&SandboxOrderClient,client:Option<ClientOrderId>,venue:Option<VenueOrderId>)
        ->anyhow::Result<UUID4>{
        ensure!(client.is_some()||venue.is_some(),"explicit order identity required");
        let j=inner.journal();
        let c=client.map(|id|j.request_for_client(id).context("client request not retained")).transpose()?;
        let v=venue.map(|id|j.request_for_venue(id.as_str()).context("venue alias not retained")).transpose()?;
        ensure!(c.is_none()||v.is_none()||c==v,"client and venue identity conflict");
        c.or(v).context("unknown original request")
    }
    // GetOrders covers active orders only. Query it both before and after
    // recovering retained orders; unknown or changing inventory is an error.
    async fn collect_orders(&self,inner:&mut SandboxOrderClient)->anyhow::Result<Vec<OrderStatusReport>>{
        let before=inner.active_requests().await?;
        let mut active=HashSet::new();
        let mut reports=Vec::new();
        for id in inner.journal().requests(){
            let report=inner.recover_report(self.account,id).await?;
            if report.order_status.is_open(){active.insert(id.to_string());}
            reports.push(report);
        }
        let after=inner.active_requests().await?;
        ensure!(before==after&&after==active,"active broker inventory incomplete or changed");
        Ok(reports)
    }
}

fn blocked()->anyhow::Result<()>{
    anyhow::bail!("read-only T-Bank reconciliation client; execution admission unavailable")
}
#[async_trait(?Send)]
impl ExecutionClient for TBankReconciliationClient{
    fn is_connected(&self)->bool{self.connected}
    fn client_id(&self)->ClientId{self.id}
    fn account_id(&self)->AccountId{self.account}
    fn venue(&self)->Venue{Venue::from("MOEX")}
    fn oms_type(&self)->OmsType{OmsType::Netting}
    fn get_account(&self)->Option<AccountAny>{None}
    fn retain_unresolved_submissions(&self)->bool{true}
    fn requires_authoritative_fills(&self)->bool{true}
    fn provides_bulk_position_coverage(&self,_:InstrumentId)->bool{false}
    fn generate_account_state(&self,_:Vec<AccountBalance>,_:Vec<MarginBalance>,_:bool,
        _:UnixNanos,_:Option<Params>)->anyhow::Result<()>{blocked()}
    fn start(&mut self)->anyhow::Result<()>{Ok(())}
    fn stop(&mut self)->anyhow::Result<()>{self.connected=false;self.tasks.abort();Ok(())}
    fn reset(&mut self)->anyhow::Result<()>{self.stop()}
    fn dispose(&mut self)->anyhow::Result<()>{self.stop()}
    async fn connect(&mut self)->anyhow::Result<()>{
        self.connected=false;
        if !self.tasks.is_open(){
            self.tasks.finish_shutdown(Duration::from_secs(1),Duration::from_secs(2)).await?;
            self.tasks.start_generation()?;
        }
        self.inner.lock().await.account_access().await?;
        self.connected=true;
        Ok(())
    }
    async fn disconnect(&mut self)->anyhow::Result<()>{
        self.connected=false;
        self.tasks.begin_shutdown();
        self.tasks.finish_shutdown(Duration::from_secs(1),Duration::from_secs(2)).await?;
        Ok(())
    }
    fn submit_order(&self,_:SubmitOrder)->anyhow::Result<()>{blocked()}
    fn submit_order_list(&self,_:SubmitOrderList)->anyhow::Result<()>{blocked()}
    fn modify_order(&self,_:ModifyOrder)->anyhow::Result<()>{blocked()}
    fn batch_modify_orders(&self,_:BatchModifyOrders)->anyhow::Result<()>{blocked()}
    fn cancel_order(&self,_:CancelOrder)->anyhow::Result<()>{blocked()}
    fn cancel_all_orders(&self,_:CancelAllOrders)->anyhow::Result<()>{blocked()}
    fn batch_cancel_orders(&self,_:BatchCancelOrders)->anyhow::Result<()>{blocked()}
    fn query_account(&self,_:QueryAccount)->anyhow::Result<()>{blocked()}
    fn query_order(&self,cmd:QueryOrder)->anyhow::Result<()>{
        self.ready()?;
        ensure!(cmd.params.is_none()&&cmd.client_id.is_none_or(|id|id==self.id),
            "unsupported query parameters or client identity");
        ensure!(self.tasks.len()<4,"execution query capacity exhausted");
        // Validate scope on the core thread before starting an owned worker.
        let inner=self.inner.try_lock().context("another reconciliation is in progress")?;
        let id=self.find(&inner,Some(cmd.client_order_id),cmd.venue_order_id)?;
        let order=inner.journal().order(id).context("missing original request")?;
        ensure!(order.instrument()==cmd.instrument_id,"query instrument mismatch");
        let verified=self.instruments.iter().find(|v|v.manifest.mapping.instrument==cmd.instrument_id)
            .context("missing verified instrument")?.clone();
        drop(inner);
        let sender=try_get_exec_event_sender().context("execution event sender unavailable")?;
        let inner=Arc::clone(&self.inner);
        let account=self.account;
        let pages=self.max_pages;
        let cancel=self.tasks.cancellation_token();
        self.tasks.spawn(async move {
            let result=tokio::select!{
                biased;
                ()=cancel.cancelled()=>return,
                result=async{
                    let mut owner=inner.lock().await;
                    let obs=owner.recover(id).await?;
                    let order=owner.journal().order(id).context("missing retained request")?;
                    let report=crate::reports::order_report(account,order,&obs)?;
                    // Incomplete partial fills are not fabricated from the
                    // cumulative quantity. Wait for actual terminal costs.
                    let fills=owner.fills_for_observation(account,id,&obs,&verified,pages).await?;
                    Ok::<_,anyhow::Error>((report,fills))
                }=>result,
            };
            match result{
                Ok((report,fills)) if !cancel.is_cancelled()=>{
                    let event=ExecutionEvent::Report(ExecutionReport::OrderWithFills(Box::new(report),fills));
                    if sender.send(event).is_err(){log::error!("execution report receiver closed");}
                }
                Err(error)=>log::warn!("T-Bank order reconciliation withheld: {error:#}"),
                _=>{}
            }
        })?;
        Ok(())
    }
    async fn generate_order_status_report(&self,cmd:&GenerateOrderStatusReport)
        ->anyhow::Result<Option<OrderStatusReport>>{
        self.ready()?;
        ensure!(cmd.params.is_none(),"unsupported query parameters");
        let mut inner=self.inner.lock().await;
        let id=self.find(&inner,cmd.client_order_id,cmd.venue_order_id)?;
        let order=inner.journal().order(id).context("missing original request")?;
        ensure!(cmd.instrument_id.is_none_or(|v|v==order.instrument()),"query instrument mismatch");
        Ok(Some(inner.recover_report(self.account,id).await?))
    }
    async fn generate_order_status_reports(&self,cmd:&GenerateOrderStatusReports)
        ->anyhow::Result<Vec<OrderStatusReport>>{
        self.ready()?;
        ensure!(cmd.params.is_none(),"unsupported query parameters");
        // A journal cannot prove complete historical coverage of external orders.
        ensure!(cmd.open_only&&cmd.start.is_none()&&cmd.end.is_none(),
            "complete historical order coverage unavailable");
        let mut inner=self.inner.lock().await;
        let reports=self.collect_orders(&mut inner).await?;
        Ok(reports.into_iter().filter(|r|r.order_status.is_open()&&
            cmd.instrument_id.is_none_or(|id|id==r.instrument_id)).collect())
    }
    async fn generate_fill_reports(&self,cmd:GenerateFillReports)->anyhow::Result<Vec<FillReport>>{
        self.ready()?;
        ensure!(cmd.params.is_none(),"unsupported query parameters");
        let venue=cmd.venue_order_id.context("explicit retained venue order required; bulk fill coverage unavailable")?;
        let mut inner=self.inner.lock().await;
        let id=self.find(&inner,None,Some(venue))?;
        let order=inner.journal().order(id).context("missing original request")?;
        let instrument=order.instrument();
        ensure!(cmd.instrument_id.is_none_or(|v|v==instrument),"fill instrument mismatch");
        let verified=self.instruments.iter().find(|v|v.manifest.mapping.instrument==instrument)
            .context("missing verified fill instrument")?;
        let rows=inner.recover_fills(self.account,id,verified,self.max_pages).await?;
        Ok(rows.into_iter().filter(|r|cmd.start.is_none_or(|t|r.ts_event>=t)&&
            cmd.end.is_none_or(|t|r.ts_event<=t)).collect())
    }
    async fn generate_position_status_reports(&self,_:&GeneratePositionStatusReports)
        ->anyhow::Result<Vec<PositionStatusReport>>{
        anyhow::bail!("position adoption unavailable; no synthetic reconciliation permitted")
    }
    async fn generate_mass_status(&self,_:Option<u64>)->anyhow::Result<Option<ExecutionMassStatus>>{
        anyhow::bail!("complete account and execution history authority unavailable")
    }
}

/// Opt-in registry entry. It must not be used as a trading client.
#[derive(Clone,Copy,Debug,Default)]
pub struct TBankReconciliationFactory;
impl ExecutionClientFactory for TBankReconciliationFactory{
    fn create(&self,_:TraderId,name:&str,config:&dyn ClientConfig,_:CacheView,
        _:Rc<RefCell<dyn Clock>>)->anyhow::Result<Box<dyn ExecutionClient>>{
        let config=config.as_any().downcast_ref::<TBankReconciliationConfig>()
            .context("expected TBankReconciliationConfig")?;
        Ok(Box::new(TBankReconciliationClient::new(ClientId::from(name),config)?))
    }
    fn name(&self)->&str{"TBANK_SANDBOX_RECONCILE"}
    fn config_type(&self)->&str{"TBankReconciliationConfig"}
    fn requires_order_retention_on_command_timeout(&self)->bool{true}
}

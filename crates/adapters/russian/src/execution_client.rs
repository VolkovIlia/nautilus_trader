//! Native ExecutionClient reconciliation adapter for an existing sandbox journal.
//! Explicitly read-only until account/risk authority and durable fill application
//! are integrated. Incomplete venue coverage is an error, not a flat inventory.

use std::{any::Any,cell::RefCell,rc::Rc,path::PathBuf,collections::{HashMap,HashSet},sync::Arc,time::Duration};
use anyhow::{Context,ensure};
use async_trait::async_trait;
use nautilus_common::{
    cache::CacheView,clock::Clock,clients::{ExecutionClient,RetainedExecutionRecovery},
    factories::{ClientConfig,ExecutionClientFactory},
    live::runner::try_get_exec_event_sender,
    messages::{ExecutionEvent,execution::ExecutionReport},
    messages::execution::{SubmitOrder,SubmitOrderList,ModifyOrder,BatchModifyOrders,
        CancelOrder,CancelAllOrders,BatchCancelOrders,QueryOrder,QueryAccount,
        GenerateOrderStatusReport,GenerateOrderStatusReports,GenerateFillReports,GeneratePositionStatusReports},
};
use nautilus_core::{Params,UUID4,UnixNanos,string::secret::SecretString,time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::AccountAny,enums::{AccountType,OmsType,OrderStatus},
    events::{AccountState,OrderDenied,OrderEventAny,OrderSubmitted},
    financial::{DatedTerms,TermsBook},orders::Order,
    identifiers::{AccountId,ClientId,InstrumentId,TraderId,Venue,ClientOrderId,VenueOrderId},
    reports::{OrderStatusReport,FillReport,PositionStatusReport,ExecutionMassStatus,ExecutionFillFact},
    types::{AccountBalance,MarginBalance},
};
use tokio::sync::Mutex;
use rust_decimal::Decimal;
use nautilus_live::task::TaskGroup;
use crate::{execution::SandboxOrderClient,provider::VerifiedInstrument};

/// Publish journal-backed execution facts independently of terminal fee
/// reconciliation. Unknown fees stay unknown on the observation channel.
pub(crate) fn publish_execution_facts(
    owner:&SandboxOrderClient,request_id:UUID4,verified:&VerifiedInstrument,client_id:ClientId,
    sender:&nautilus_common::live::sender::EventSender<ExecutionEvent>,
)->anyhow::Result<()>{
    let facts=owner.retained_execution_facts(request_id,verified)?;
    if facts.is_empty(){return Ok(());}
    let batch=nautilus_common::messages::execution::ExecutionFactBatch{client_id,facts};
    batch.validate()?;
    sender.send(ExecutionEvent::Report(ExecutionReport::Facts(Box::new(batch))))
        .map_err(|_|anyhow::anyhow!("execution fact receiver closed"))?;
    Ok(())
}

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
    private_tasks:TaskGroup,
    private_health:crate::private_supervisor::PrivateHealth,
    financial_sessions:Option<(UUID4,UUID4)>,
    instruments:Vec<VerifiedInstrument>,
    max_pages:usize,
    connected:bool,
    sandbox:Option<SandboxMode>,
    recovery_timer:Option<String>,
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
        Ok(Self{id,account,inner:Arc::new(Mutex::new(inner)),tasks:TaskGroup::new(),private_tasks:TaskGroup::new(),private_health:Default::default(),financial_sessions:None,instruments:config.instruments.clone(),
            max_pages:config.max_operation_pages,connected:false,sandbox:None,recovery_timer:None})
    }
    fn with_sandbox(mut self,config:&TBankSandboxExecutionConfig,trader:TraderId,cache:CacheView,clock:Rc<RefCell<dyn Clock>>)
        ->anyhow::Result<Self>{
        ensure!(config.max_age_ns>0&&config.max_age_ns<=120_000_000_000,
            "invalid sandbox freshness budget");
        ensure!(!config.reconciliation.instruments.is_empty(),"explicit instrument manifests required");
        self.sandbox=Some(SandboxMode{trader,cache,clock,book:Arc::new(TermsBook::new(config.terms.clone())?),
            max_age_ns:config.max_age_ns});
        Ok(self)
    }

    fn cancel_recovery_timer(&mut self){
        if let (Some(name),Some(mode))=(self.recovery_timer.take(),&self.sandbox){
            if let Ok(mut clock)=mode.clock.try_borrow_mut(){clock.cancel_timer(&name);}
        }
    }

    fn native_positions(&self, mode: &SandboxMode) -> anyhow::Result<HashMap<InstrumentId, Decimal>> {
        let cache = mode.cache.try_borrow()?;
        let mut positions = HashMap::new();
        for position in cache.positions(None, None, None, Some(&self.account), None) {
            ensure!(
                position.trader_id == mode.trader && position.account_id == self.account,
                "foreign native position in sandbox account"
            );
            if !position.signed_qty.is_zero() {
                ensure!(
                    positions.insert(position.instrument_id, position.signed_qty).is_none(),
                    "split native position ownership not admitted"
                );
            }
        }
        Ok(positions)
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
impl ExecutionClient for TBankReconciliationClient {
    fn is_connected(&self) -> bool {
        self.connected && (self.sandbox.is_none() || self.private_health.is_active())
    }
    fn client_id(&self)->ClientId{self.id}
    fn account_id(&self)->AccountId{self.account}
    fn venue(&self)->Venue{Venue::from("MOEX")}
    fn oms_type(&self)->OmsType{OmsType::Netting}
    fn get_account(&self)->Option<AccountAny>{
        let mode=self.sandbox.as_ref()?;
        let cache=mode.cache.try_borrow().ok()?;
        cache.account(&self.account).map(|account|account.cloned())
    }
    fn retain_unresolved_submissions(&self)->bool{true}
    fn requires_authoritative_fills(&self)->bool{true}
    fn requires_durable_execution_facts(&self)->bool{true}
    fn provides_bulk_position_coverage(&self,_:InstrumentId)->bool{false}
    fn generate_account_state(&self,_:Vec<AccountBalance>,_:Vec<MarginBalance>,_:bool,
        _:UnixNanos,_:Option<Params>)->anyhow::Result<()>{blocked()}
    fn start(&mut self)->anyhow::Result<()>{Ok(())}
    fn stop(&mut self)->anyhow::Result<()>{
        self.connected=false;
        self.cancel_recovery_timer();
        self.private_health.clear();
        self.financial_sessions=None;
        self.private_tasks.abort();
        self.tasks.abort();
        Ok(())
    }
    fn reset(&mut self)->anyhow::Result<()>{self.stop()}
    fn dispose(&mut self)->anyhow::Result<()>{self.stop()}
    async fn connect(&mut self) -> anyhow::Result<()> {
        ensure!(!self.connected,"disconnect before opening a new private generation");
        self.private_health.clear();
        if !self.tasks.is_open(){
            self.tasks.finish_shutdown(Duration::from_secs(1),Duration::from_secs(2)).await?;
            self.tasks.start_generation()?;
        }
        let access=self.inner.lock().await.account_access().await?;
        if let Some(mode)=&self.sandbox{
            ensure!(access.full_access,"sandbox account lacks full access");
            let local_positions = self.native_positions(mode)?;
            let broker = self.inner.lock().await.account_observation(&self.instruments).await
                .inspect_err(|_| log::warn!("T-Bank sandbox REST inventory could not be verified against instrument manifests"))?;
            broker.verify_positions(&local_positions)
                .inspect_err(|_| log::warn!("T-Bank sandbox startup requires recovery of existing broker positions into native state"))?;

            if !self.private_tasks.is_open(){
                self.private_tasks.finish_shutdown(Duration::from_secs(1),Duration::from_secs(2)).await?;
                self.private_tasks.start_generation()?;
            }
            ensure!(self.private_tasks.is_empty(),"previous private generation still active");
            let (mut trades, mut orders, mut positions, mut portfolio) = {
                let owner=self.inner.lock().await;
                tokio::try_join!(owner.private_stream(),owner.private_order_stream(),
                    owner.financial_stream(true),owner.financial_stream(false))?
            };
            orders.acknowledge().await.inspect_err(|_| {
                log::warn!("T-Bank sandbox OrderStateStream acknowledgement failed");
            })?;
            trades.acknowledge(&orders).await.inspect_err(|_| {
                log::warn!("T-Bank sandbox TradesStream handshake failed");
            })?;

            // Do not race startup reconciliation against the first financial
            // messages. Both sessions must supply broker evidence before a
            // generation can be installed or its account projected into cache.
            let (initial_positions, initial_portfolio) = tokio::try_join!(
                async {
                    positions.next_observation().await.inspect_err(|_| {
                        log::warn!("T-Bank sandbox initial positions unavailable");
                    })
                },
                async {
                    tokio::time::timeout(Duration::from_secs(15), portfolio.next_observation())
                        .await
                        .context("T-Bank sandbox initial portfolio snapshot timed out")?
                },
            )?;
            let financial_sessions = (positions.session(), portfolio.session());
            {
                let mut owner = self.inner.lock().await;
                owner.retain_financial(initial_positions)?;
                owner.retain_financial(initial_portfolio)?;
                let broker = owner.account_observation(&self.instruments).await?;
                broker.verify_positions(&self.native_positions(mode)?)?;
                owner.journal().verify_financial_recovery_inventory(
                    financial_sessions.0, financial_sessions.1, &broker,
                ).inspect_err(|_| log::warn!("T-Bank sandbox private and REST inventories disagree at startup"))?;
            }
            // Bootstrap only when no native account is present, never overwrite
            // a recovered account or invent existing acquisition history.
            let needs_bootstrap={
                let cache=mode.cache.try_borrow()?;
                ensure!(cache.account(&self.account).is_none()||
                    cache.account(&self.account).is_some_and(|a|matches!(&*a,AccountAny::Cash(_))),
                    "native sandbox account must be cash");
                if cache.account(&self.account).is_none(){
                    ensure!(cache.positions(None,None,None,Some(&self.account),None).is_empty(),
                        "existing native positions require explicit recovery");
                    true
                }else{false}
            };
            let bootstrap=if needs_bootstrap{
                let sender=try_get_exec_event_sender().context("execution event sender unavailable")?;
                let (balance,at)=self.inner.lock().await.bootstrap_cash(&self.instruments,mode.max_age_ns).await?;
                let currency=balance.currency;
                Some((sender,AccountState::new(self.account,AccountType::Cash,vec![balance],vec![],
                    true,UUID4::new(),at,at,Some(currency))))
            }else{None};
            // Do not reuse health across generations: a delayed old task drop
            // must never clear a new generation.
            self.private_health=Default::default();
            self.financial_sessions = Some(financial_sessions);
            self.private_tasks.spawn_named("tbank-private-supervisor",
                crate::private_supervisor::supervise(Arc::clone(&self.inner),trades,orders,positions,portfolio,
                    self.private_health.clone(),self.private_tasks.cancellation_token()))?;
            if let Some((sender,event))=bootstrap{
                if sender.send(ExecutionEvent::Account(event)).is_err(){
                    self.private_health.clear();
                    self.private_tasks.abort();
                    anyhow::bail!("account state receiver closed");
                }
            }
            let install=(||->anyhow::Result<String>{
                let name=format!("tbank-recovery-{}",self.id);
                crate::automatic_recovery::AutoRecovery{
                    owner:Arc::clone(&self.inner),cache:mode.cache.clone(),account:self.account,trader:mode.trader,
                    client_id:self.id,
                    health:self.private_health.clone(),sessions:self.financial_sessions.context("financial sessions absent")?,
                    instruments:self.instruments.clone(),max_age:mode.max_age_ns,max_pages:self.max_pages,
                    sender:try_get_exec_event_sender().context("execution event sender unavailable")?,
                    spawner:self.tasks.spawner()?,
                }.install(&mode.clock,&name)?;
                Ok(name)
            })();
            match install{
                Ok(name)=>self.recovery_timer=Some(name),
                Err(error)=>{
                    self.private_health.clear();
                    self.private_tasks.abort();
                    self.tasks.abort();
                    return Err(error);
                }
            }
        }
        self.connected=true;
        Ok(())
    }
    async fn disconnect(&mut self)->anyhow::Result<()>{
        self.connected=false;
        self.private_health.clear();
        self.financial_sessions=None;
        self.private_tasks.begin_shutdown();
        self.tasks.begin_shutdown();
        self.private_tasks.finish_shutdown(Duration::from_secs(1),Duration::from_secs(2)).await?;
        self.tasks.finish_shutdown(Duration::from_secs(1),Duration::from_secs(2)).await?;
        Ok(())
    }
    fn submit_order(&self,cmd:SubmitOrder)->anyhow::Result<()>{
        self.ready()?;
        let mode=self.sandbox.as_ref().context("read-only reconciliation mode")?;
        ensure!(cmd.trader_id==mode.trader&&cmd.client_id.is_none_or(|id|id==self.id),
            "sandbox command routing mismatch");
        ensure!(self.private_health.is_healthy(),"private stream generation unavailable");
        ensure!(self.tasks.len()==0,"sandbox command already in progress");
        let health=self.private_health.clone();
        let (positions_session,portfolio_session)=self.financial_sessions.context("financial sessions unavailable")?;
        let (local_positions,prior_orders,local_cash,fee_evidence)={
            let owner=self.inner.try_lock().context("another reconciliation in progress")?;
            let cache=mode.cache.try_borrow()?;
            let native=cache.account(&self.account).context("native account not initialized")?;
            crate::recovery::verify_reported_cash_account(&native)?;
            let balances=native.balances();
            ensure!(balances.len()==1,"one native RUB wallet required");
            let local_cash=balances.values().next().context("native balance absent")?.clone();
            let order=cache.try_order_owned(&cmd.client_order_id)?;
            ensure!(matches!(order.status(),OrderStatus::Initialized|OrderStatus::Released)
                &&cache.client_id(&cmd.client_order_id)==Some(&self.id)
                &&order.trader_id()==cmd.trader_id&&order.strategy_id()==cmd.strategy_id
                &&order.instrument_id()==cmd.instrument_id
                &&order.account_id().is_none_or(|id|id==self.account)
                &&order.order_type()==cmd.order_init.order_type&&order.order_side()==cmd.order_init.order_side
                &&order.quantity()==cmd.order_init.quantity&&order.price()==cmd.order_init.price
                &&order.time_in_force()==cmd.order_init.time_in_force
                &&!order.is_post_only()&&!order.is_reduce_only()&&!order.is_quote_quantity(),
                "native cached order differs from command");
            let positions = self.native_positions(mode)?;
            let prior_orders=crate::recovery::capture_retained_orders(
                owner.journal(),&cache,self.account,mode.trader,self.id,Some(cmd.client_order_id))?;
            owner.journal().verify_financial_membership(positions_session,portfolio_session)?;
            let fee_evidence=crate::recovery::RecoveryFeeEvidence::capture(&cache,self.account,&prior_orders)?;
            fee_evidence.verify_applied(owner.journal(),self.account,mode.trader,&prior_orders)?;
            (positions,prior_orders,local_cash,fee_evidence)
        };
        let trader=mode.trader;
        let manifest=self.instruments.iter().find(|v|v.manifest.mapping.instrument==cmd.instrument_id)
            .context("missing sandbox instrument manifest")?.manifest.clone();
        let instruments=self.instruments.clone();
        let book=Arc::clone(&mode.book);
        let max_age=mode.max_age_ns;
        let account=self.account;
        let source_client=self.id;
        let pages=self.max_pages;
        let inner=Arc::clone(&self.inner);
        let sender=try_get_exec_event_sender().context("execution event sender unavailable")?;
        let cancel=self.tasks.cancellation_token();
        self.tasks.spawn(async move{
            let result=tokio::select!{
                biased;
                ()=cancel.cancelled()=>return,
                result=async{
                    let mut owner=inner.lock().await;
                    // Never deny a retained submission based on a later local check.
                    ensure!(owner.journal().request_for_client(cmd.client_order_id).is_none(),
                        "retained order requires recovery");
                    let prepared=async{
                        ensure!(health.is_healthy(),"private stream generation unavailable");
                        owner.journal().verify_financial_membership(positions_session,portfolio_session)?;
                        fee_evidence.verify_applied(owner.journal(),account,trader,&prior_orders)?;
                        owner.verify_no_stops().await?;
                        let before=owner.account_observation(&instruments).await?;
                        let left=owner.withdrawal_observation().await?;
                        let order=owner.prepare_cash_command(&cmd,&manifest,&book,max_age).await?;
                        let after=owner.account_observation(&instruments).await?;
                        let right=owner.withdrawal_observation().await?;
                        ensure!(owner.active_requests().await?.is_empty(),"broker active inventory changed");
                        owner.verify_no_stops().await?;
                        let now=get_atomic_clock_realtime().get_time_ns();
                        let broker_cash=crate::accounts::unencumbered_cash_balance(
                            &before,&left,&after,&right,now,max_age)?;
                        ensure!(local_cash==broker_cash,"native and broker cash balances disagree");
                        owner.journal().verify_financial_inventory(positions_session,portfolio_session,&after)?;
                        after.verify_positions(&local_positions)?;
                        ensure!(health.is_healthy(),"private stream generation lost during admission");
                        Ok::<_,anyhow::Error>(order)
                    }.await;
                    let order=match prepared{
                        Ok(order)=>order,
                        Err(error)=>{
                            let at=get_atomic_clock_realtime().get_time_ns();
                            let event=OrderDenied::new(cmd.trader_id,cmd.strategy_id,cmd.instrument_id,
                                cmd.client_order_id,"VALIDATION_FAILED: sandbox admission refused".into(),
                                UUID4::new(),at,at);
                            sender.send(ExecutionEvent::Order(OrderEventAny::Denied(event)))
                                .map_err(|_|anyhow::anyhow!("execution receiver closed"))?;
                            return Err(error);
                        }
                    };
                    let id=order.request_id();
                    owner.submit_after_admission(order,max_age,|at|{
                        ensure!(health.is_healthy(),"private stream generation lost before RPC");
                        let event=OrderSubmitted::new(cmd.trader_id,cmd.strategy_id,cmd.instrument_id,
                            cmd.client_order_id,account,UUID4::new(),at,at);
                        sender.send(ExecutionEvent::Order(OrderEventAny::Submitted(event)))
                            .map_err(|_|anyhow::anyhow!("execution receiver closed"))
                    }).await?;
                    let obs=owner.recover(id).await?;
                    let retained=owner.journal().order(id).context("missing admitted order")?;
                    let report=crate::reports::order_report(account,retained,&obs)?;
                    let verified=instruments.iter().find(|v|v.manifest.mapping.instrument==cmd.instrument_id)
                        .context("missing verified execution instrument")?;
                    if obs.lots_executed>0 && !obs.status.is_terminal(){
                        // The actual order report admits venue acceptance before
                        // the authoritative execution facts reach the engine.
                        // Validate the full retained prefix before either dispatch.
                        let facts=owner.retained_execution_facts(id,verified)?;
                        let batch=nautilus_common::messages::execution::ExecutionFactBatch{
                            client_id:source_client,facts};
                        batch.validate()?;
                        sender.send(ExecutionEvent::Report(ExecutionReport::Order(Box::new(report))))
                            .map_err(|_|anyhow::anyhow!("execution receiver closed"))?;
                        sender.send(ExecutionEvent::Report(ExecutionReport::Facts(Box::new(batch))))
                            .map_err(|_|anyhow::anyhow!("execution fact receiver closed"))?;
                        return Ok::<(),anyhow::Error>(());
                    }
                    let fills=owner.fills_for_observation(account,id,&obs,verified,pages).await?;
                    if obs.lots_executed>0{
                        publish_execution_facts(&owner,id,verified,source_client,&sender)?;
                    }
                    sender.send(ExecutionEvent::Report(ExecutionReport::OrderWithFills(Box::new(report),fills)))
                        .map_err(|_|anyhow::anyhow!("execution receiver closed"))?;
                    Ok::<(),anyhow::Error>(())
                }=>result,
            };
            if let Err(error)=result{log::warn!("sandbox submission/reconciliation stopped: {error:#}");}
        })?;
        Ok(())
    }
    fn submit_order_list(&self,_:SubmitOrderList)->anyhow::Result<()>{blocked()}
    fn modify_order(&self,_:ModifyOrder)->anyhow::Result<()>{blocked()}
    fn batch_modify_orders(&self,_:BatchModifyOrders)->anyhow::Result<()>{blocked()}
    fn cancel_order(&self,cmd:CancelOrder)->anyhow::Result<()>{
        self.ready()?;
        let mode=self.sandbox.as_ref().context("read-only reconciliation mode")?;
        ensure!(cmd.trader_id==mode.trader&&cmd.client_id.is_none_or(|id|id==self.id)
            &&cmd.params.is_none(),"unsupported cancel routing");
        ensure!(self.tasks.len()==0,"sandbox command already in progress");
        {
            let cache=mode.cache.try_borrow()?;
            let order=cache.try_order_owned(&cmd.client_order_id)?;
            ensure!(order.trader_id()==cmd.trader_id&&order.strategy_id()==cmd.strategy_id
                &&order.instrument_id()==cmd.instrument_id&&order.account_id()==Some(self.account)
                &&order.venue_order_id()==cmd.venue_order_id&&!order.is_closed(),"cancel cache identity mismatch");
        }
        let owner=self.inner.try_lock().context("another reconciliation in progress")?;
        let id=self.find(&owner,Some(cmd.client_order_id),cmd.venue_order_id)?;
        ensure!(owner.journal().order(id).is_some_and(|o|o.instrument()==cmd.instrument_id),
            "cancel instrument mismatch");
        drop(owner);
        let verified=self.instruments.iter().find(|v|v.manifest.mapping.instrument==cmd.instrument_id)
            .context("missing cancel instrument")?.clone();
        let sender=try_get_exec_event_sender().context("execution event sender unavailable")?;
        let inner=Arc::clone(&self.inner);
        let account=self.account;
        let source_client=self.id;
        let pages=self.max_pages;
        let cancel=self.tasks.cancellation_token();
        self.tasks.spawn(async move{
            let result=tokio::select!{
                biased;
                ()=cancel.cancelled()=>return,
                result=async{
                    let mut owner=inner.lock().await;
                    ensure!(owner.account_access().await?.full_access,"sandbox account lacks full access");
                    let prior=owner.recover(id).await?;
                    if !prior.status.is_terminal(){owner.cancel(cmd.command_id,id).await?;}
                    let obs=owner.recover(id).await?;
                    let order=owner.journal().order(id).context("missing cancellation target")?;
                    let report=crate::reports::order_report(account,order,&obs)?;
                    if obs.lots_executed>0 && !obs.status.is_terminal(){
                        publish_execution_facts(&owner,id,&verified,source_client,&sender)?;
                        // Do not fabricate financial fills for active partial orders.
                        return Ok::<(),anyhow::Error>(());
                    }
                    let fills=owner.fills_for_observation(account,id,&obs,&verified,pages).await?;
                    if obs.lots_executed>0{
                        publish_execution_facts(&owner,id,&verified,source_client,&sender)?;
                    }
                    sender.send(ExecutionEvent::Report(ExecutionReport::OrderWithFills(Box::new(report),fills)))
                        .map_err(|_|anyhow::anyhow!("execution receiver closed"))?;
                    Ok::<(),anyhow::Error>(())
                }=>result,
            };
            if let Err(error)=result{log::warn!("sandbox cancel/reconciliation stopped: {error:#}");}
        })?;
        Ok(())
    }
    fn cancel_all_orders(&self,_:CancelAllOrders)->anyhow::Result<()>{blocked()}
    fn batch_cancel_orders(&self,_:BatchCancelOrders)->anyhow::Result<()>{blocked()}
    fn query_account(&self,cmd:QueryAccount)->anyhow::Result<()>{
        self.ready()?;
        let mode=self.sandbox.as_ref().context("read-only reconciliation mode")?;
        ensure!(cmd.trader_id==mode.trader&&cmd.account_id==self.account
            &&cmd.client_id.is_none_or(|id|id==self.id)&&cmd.params.is_none(),
            "account query scope mismatch");
        ensure!(self.tasks.is_empty()&&self.private_health.is_healthy(),"account refresh unavailable");
        let sessions=self.financial_sessions.context("financial sessions unavailable")?;
        let (native,positions,orders,evidence)={
            let owner=self.inner.try_lock().context("another reconciliation in progress")?;
            let cache=mode.cache.try_borrow()?;
            let native=cache.account(&self.account).context("native account not initialized")?.cloned();
            crate::recovery::verify_reported_cash_account(&native)?;
            let mut positions=HashMap::<InstrumentId,Decimal>::new();
            for position in cache.positions(None,None,None,Some(&self.account),None){
                ensure!(position.trader_id==mode.trader&&position.account_id==self.account,
                    "foreign native position in sandbox account");
                if !position.signed_qty.is_zero(){
                    ensure!(positions.insert(position.instrument_id,position.signed_qty).is_none(),
                        "split native position ownership not admitted");
                }
            }
            let orders=crate::recovery::capture_retained_orders(
                owner.journal(),&cache,self.account,mode.trader,self.id,None)?;
            let evidence=crate::recovery::RecoveryFeeEvidence::capture(&cache,self.account,&orders)?;
            evidence.verify_applied(owner.journal(),self.account,mode.trader,&orders)?;
            owner.journal().verify_financial_membership(sessions.0,sessions.1)?;
            (native,positions,orders,evidence)
        };
        let inner=Arc::clone(&self.inner);
        let health=self.private_health.clone();
        let trader=mode.trader;
        let account=self.account;
        let max_age=mode.max_age_ns;
        let instruments=self.instruments.clone();
        let sender=try_get_exec_event_sender().context("execution event sender unavailable")?;
        let cancel=self.tasks.cancellation_token();
        self.tasks.spawn(async move{
            let result=tokio::select!{
                biased;
                ()=cancel.cancelled()=>return,
                result=async{
                    let owner=inner.lock().await;
                    ensure!(health.is_healthy(),"private stream generation unavailable");
                    evidence.verify_applied(owner.journal(),account,trader,&orders)?;
                    let (balance,at)=owner.refresh_cash(&instruments,sessions,&positions,max_age).await?;
                    ensure!(health.is_healthy(),"private stream generation changed during refresh");
                    if let Some(event)=crate::recovery::cash_refresh_event(&native,balance,at)?{
                        sender.send(ExecutionEvent::Account(event))
                            .map_err(|_|anyhow::anyhow!("account state receiver closed"))?;
                    }
                    Ok::<(),anyhow::Error>(())
                }=>result,
            };
            if let Err(error)=result{log::warn!("sandbox cash refresh withheld: {error:#}");}
        })?;
        Ok(())
    }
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
        let source_client=self.id;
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
                    if obs.lots_executed>0 && !obs.status.is_terminal(){
                        publish_execution_facts(&owner,id,&verified,source_client,&sender)?;
                        // Do not fabricate financial fills for active partial orders.
                        anyhow::bail!("partial execution facts published; final fees pending");
                    }
                    let fills=owner.fills_for_observation(account,id,&obs,&verified,pages).await?;
                    if obs.lots_executed>0{
                        publish_execution_facts(&owner,id,&verified,source_client,&sender)?;
                    }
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
    async fn refresh_retained_execution_fee_correction(&self)
        ->anyhow::Result<Option<nautilus_model::reports::ExecutionFeeCorrectionDraft>>{
        // Explicit recovery is permitted with the locked journal even when
        // normal startup is blocked. No trading command or event is dispatched.
        let mut owner=self.inner.lock().await;
        let Some(review)=owner.journal().execution_conflict_review()? else{return Ok(None);};
        let verified=self.instruments.iter()
            .find(|v|v.manifest.mapping.instrument==review.original_order.instrument()
                &&v.manifest.mapping.uid==review.original_order.uid())
            .context("missing verified correction instrument")?;
        let proof=owner.refresh_verified_fee_correction(verified,self.max_pages).await?;
        let draft=proof.native_draft(self.id)?;
        ensure!(draft.account_id==self.account,"correction journal account mismatch");
        Ok(Some(draft))
    }
    async fn generate_retained_execution_facts(&self)
        ->anyhow::Result<Option<Vec<ExecutionFillFact>>>{
        Ok(self.generate_retained_execution_recovery().await?.map(|recovery|recovery.facts))
    }
    async fn generate_retained_execution_recovery(&self)
        ->anyhow::Result<Option<RetainedExecutionRecovery>>{
        self.ready()?;
        let mut inner=self.inner.lock().await;
        let before=inner.active_requests().await?;
        let mut active=HashSet::new();
        let mut seen=HashSet::new();
        let mut facts=Vec::new();
        let mut orders=Vec::new();
        let requests=inner.journal().requests();
        for id in requests{
            let obs=inner.recover(id).await?;
            let order=inner.journal().order(id).context("missing retained order")?;
            let report=crate::reports::order_report(self.account,order,&obs)?;
            if report.order_status.is_open(){active.insert(id.to_string());}
            let instrument_id=report.instrument_id;
            orders.push(report);
            if obs.lots_executed==0{continue;}
            let verified=self.instruments.iter()
                .find(|v|v.manifest.mapping.instrument==instrument_id)
                .context("missing verified recovery instrument")?;
            // Final cost evidence is obtained against exactly the refreshed
            // observation. Active partial executions keep their unknown fees.
            if obs.status.is_terminal(){
                inner.fills_for_observation(self.account,id,&obs,verified,self.max_pages).await?;
            }else{
                let order=inner.journal().order(id).context("missing retained order")?;
                let stages=inner.journal().complete_execution_prefix(id)?;
                let private=inner.journal().private_trades_for(id)?;
                if !private.is_empty(){
                    crate::reports::verify_private_spot(order,&stages,&private,verified)?;
                }
            }
            for fact in inner.retained_execution_facts(id,verified)?{
                ensure!(seen.insert((fact.account_id,fact.instrument_id,fact.trade_id)),
                    "duplicate retained broker execution");
                facts.push(fact);
            }
        }
        let after=inner.active_requests().await?;
        ensure!(before==after&&after==active,"active broker inventory incomplete or changed");
        inner.journal().verify_private_recovery_inventory()?;
        facts.sort_by_cached_key(|fact|(fact.ts_event,fact.instrument_id.to_string(),fact.trade_id.to_string()));
        Ok(Some(RetainedExecutionRecovery{orders:Some(orders),facts}))
    }
    async fn verify_retained_financial_state(&self)->anyhow::Result<bool>{
        self.ready()?;
        let Some(mode)=&self.sandbox else{return Ok(false);};
        ensure!(self.tasks.is_empty()&&self.private_health.is_healthy(),
            "private recovery generation or command lane unavailable");
        let sessions=self.financial_sessions.context("financial sessions unavailable")?;
        let mut owner=self.inner.lock().await;
        if !owner.journal().pending().is_empty(){
            let broker=owner.verify_active_recovery_inventory(&self.instruments,sessions,mode.max_age_ns).await?;
            ensure!(self.private_health.is_healthy(),"private generation changed during active recovery");
            {
                let cache=mode.cache.try_borrow()?;
                crate::recovery::verify_native_active_recovery(
                    &owner,&cache,self.account,mode.trader,self.id,&self.instruments,&broker)?;
            }
            // Native order prefixes, exposure and locked cash now agree.
            // The single-buy reserve is now scoped to its retained order,
            // but its unexplained component, full cash authority and
            // complete account history remain unproven.
            log::info!("Verified native active order inventory and locked cash; complete recovery remains unavailable");
            return Ok(false);
        }
        let before={
            let cache=mode.cache.try_borrow()?;
            crate::recovery::native_recovery_inventory(
                owner.journal(),&cache,self.account,mode.trader,self.id)?
        };
        let (broker,_)=owner.refresh_cash(&self.instruments,sessions,&before.positions,mode.max_age_ns).await?;
        let after={
            let cache=mode.cache.try_borrow()?;
            crate::recovery::native_recovery_inventory(
                owner.journal(),&cache,self.account,mode.trader,self.id)?
        };
        ensure!(self.private_health.is_healthy(),
            "private generation changed during financial recovery");
        crate::recovery::verify_native_cash_cut(&before,&after,&broker)?;
        Ok(true)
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

/// Explicit experimental sandbox command routing. The native account must
/// already be initialized and the supplied terms must be independently sourced.
#[derive(Clone,Debug)]
pub struct TBankSandboxExecutionConfig{
    pub reconciliation:TBankReconciliationConfig,
    pub terms:Vec<DatedTerms>,
    pub max_age_ns:u64,
}
impl ClientConfig for TBankSandboxExecutionConfig{
    fn as_any(&self)->&dyn Any{self}
}
#[derive(Debug)]
struct SandboxMode{
    trader:TraderId,
    cache:CacheView,
    clock:Rc<RefCell<dyn Clock>>,
    book:Arc<TermsBook>,
    max_age_ns:u64,
}

/// Separate opt-in factory; the existing reconciliation factory remains read-only.
#[derive(Clone,Copy,Debug,Default)]
pub struct TBankSandboxExecutionFactory;
impl ExecutionClientFactory for TBankSandboxExecutionFactory{
    fn create(&self,trader:TraderId,name:&str,config:&dyn ClientConfig,cache:CacheView,
        clock:Rc<RefCell<dyn Clock>>)->anyhow::Result<Box<dyn ExecutionClient>>{
        let config=config.as_any().downcast_ref::<TBankSandboxExecutionConfig>()
            .context("expected TBankSandboxExecutionConfig")?;
        let client=TBankReconciliationClient::new(ClientId::from(name),&config.reconciliation)?
            .with_sandbox(config,trader,cache,clock)?;
        Ok(Box::new(client))
    }
    fn name(&self)->&str{"TBANK_SANDBOX_EXECUTION"}
    fn config_type(&self)->&str{"TBankSandboxExecutionConfig"}
    fn requires_order_retention_on_command_timeout(&self)->bool{true}
}

//! Resolve only the exact native commands proven not to have reached the broker.

use std::{
    cell::RefCell,
    collections::HashMap,
    sync::{Arc, Weak},
};

use anyhow::Context;
use nautilus_common::{
    cache::CacheView,
    live::{runner::try_get_exec_event_sender, sender::EventSender},
    messages::{
        ExecutionEvent,
        execution::{CancelOrder, ModifyOrder},
    },
};
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_live::task::TaskGroup;
use nautilus_model::{
    enums::OrderStatus,
    events::{OrderCancelDenied, OrderEventAny, OrderModifyDenied},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TraderId, VenueOrderId,
    },
    orders::{Order, OrderAny},
};

use crate::{execution::SandboxOrderClient, order_journal::OrderJournal};

/// Cover the interval between accepting a task and writing its durable
/// intent. A duplicate must never refuse a command queued by another task.
#[derive(Debug, Default)]
pub(crate) struct Dispatches(RefCell<HashMap<UUID4, (Weak<()>, Request)>>);

impl Dispatches {
    // Match the exact pending native command, including the original venue
    // order ID. Never let a queued task for a peer hide a status query.
    pub(crate) fn covers_query(&self, account: AccountId, order: &OrderAny) -> bool {
        self.0.borrow().values().any(|(lease, request)| {
            lease.strong_count() > 0
                && order.status() == request.kind
                && request.matches(account, order)
        })
    }
}

pub(crate) struct CommandScope<'a> {
    pub client: ClientId,
    pub account: AccountId,
    pub trader: TraderId,
    pub cache: &'a CacheView,
    pub owner: &'a Arc<tokio::sync::Mutex<SandboxOrderClient>>,
    pub tasks: &'a TaskGroup,
    pub dispatches: &'a Dispatches,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Request {
    kind: OrderStatus,
    id: UUID4,
    trader: TraderId,
    client: Option<ClientId>,
    strategy: StrategyId,
    instrument: InstrumentId,
    order: ClientOrderId,
    venue: Option<VenueOrderId>,
}

impl From<&ModifyOrder> for Request {
    fn from(cmd: &ModifyOrder) -> Self {
        Self {
            kind: OrderStatus::PendingUpdate,
            id: cmd.command_id,
            trader: cmd.trader_id,
            client: cmd.client_id,
            strategy: cmd.strategy_id,
            instrument: cmd.instrument_id,
            order: cmd.client_order_id,
            venue: cmd.venue_order_id,
        }
    }
}

impl From<&CancelOrder> for Request {
    fn from(cmd: &CancelOrder) -> Self {
        Self {
            kind: OrderStatus::PendingCancel,
            id: cmd.command_id,
            trader: cmd.trader_id,
            client: cmd.client_id,
            strategy: cmd.strategy_id,
            instrument: cmd.instrument_id,
            order: cmd.client_order_id,
            venue: cmd.venue_order_id,
        }
    }
}

impl Request {
    fn matches(self, account: AccountId, order: &OrderAny) -> bool {
        order.account_id() == Some(account)
            && order.instrument_id() == self.instrument
            && order.trader_id() == self.trader
            && order.strategy_id() == self.strategy
            && order.client_order_id() == self.order
            && order.venue_order_id() == self.venue
            && order.has_pending_command(self.kind, self.id)
    }

    fn denial(self, journal: &OrderJournal, account: AccountId) -> Option<OrderEventAny> {
        let issuer = if journal.production_instrument().is_some() {
            "TBANK_PRODUCTION"
        } else {
            "TBANK_SANDBOX"
        };

        if account.get_issuer().as_str() != issuer
            || account.get_issuers_id() != journal.account()
            || !journal.proves_not_dispatched(self.id)
            || (self.kind == OrderStatus::PendingCancel
                && journal
                    .request_for_client(self.order)
                    .is_some_and(|target| journal.has_cancel_intent(target)))
        {
            return None;
        }
        let at = get_atomic_clock_realtime().get_time_ns();

        match self.kind {
            OrderStatus::PendingUpdate => {
                let mut event = OrderModifyDenied::new(
                    self.trader,
                    self.strategy,
                    self.instrument,
                    self.order,
                    "T-Bank replacement not dispatched".into(),
                    UUID4::new(),
                    at,
                    at,
                    self.venue,
                    Some(account),
                );
                event.causation_id = Some(self.id);
                Some(OrderEventAny::ModifyDenied(event))
            }
            OrderStatus::PendingCancel => {
                let mut event = OrderCancelDenied::new(
                    self.trader,
                    self.strategy,
                    self.instrument,
                    self.order,
                    "T-Bank cancellation not dispatched".into(),
                    UUID4::new(),
                    at,
                    at,
                    self.venue,
                    Some(account),
                );
                event.causation_id = Some(self.id);
                Some(OrderEventAny::CancelDenied(event))
            }
            _ => None,
        }
    }
}

pub(crate) fn modification_denial(
    journal: &OrderJournal,
    account: AccountId,
    cmd: &ModifyOrder,
    order: &OrderAny,
) -> Option<OrderEventAny> {
    let request = Request::from(cmd);
    if request.matches(account, order) {
        request.denial(journal, account)
    } else {
        None
    }
}

#[derive(Clone)]
pub(crate) struct Dispatch {
    _lease: Arc<()>,
    account: AccountId,
    pending: Vec<Request>,
}

impl Dispatch {
    // Send all admitted cancellations before settling any individual order.
    // A failed RPC still needs an independent broker status read.
    pub(crate) async fn cancel_orders(
        &self,
        owner: &mut SandboxOrderClient,
        commands: Vec<CancelOrder>,
        sender: &EventSender<ExecutionEvent>,
    ) -> anyhow::Result<Vec<UUID4>> {
        let plan = self.admit_cancels(owner, commands, sender).await?;
        let mut targets = Vec::with_capacity(plan.len());
        for (command, target) in plan {
            if let Err(e) = self.cancel(owner, command, target, sender).await {
                log::warn!("T-Bank cancellation needs reconciliation: {e:#}");
            }
            targets.push(target);
        }
        Ok(targets)
    }

    async fn admit_cancels(
        &self,
        owner: &SandboxOrderClient,
        commands: Vec<CancelOrder>,
        sender: &EventSender<ExecutionEvent>,
    ) -> anyhow::Result<Vec<(UUID4, UUID4)>> {
        let plan = match crate::execution_client::TBankReconciliationClient::cancel_plan(
            owner, commands,
        ) {
            Ok(plan) => plan,
            Err(e) => {
                self.deny(owner.journal(), None, sender)?;
                return Err(e);
            }
        };
        let journal = owner.journal();
        // A retry or a contract already settled by the owner only needs
        // reconciliation. Neither requires permission to cancel again.
        if plan
            .iter()
            .all(|(_, target)| journal.cancel_reconciliation_only(*target))
        {
            return Ok(plan);
        }
        let access = owner.account_access().await.and_then(|access| {
            anyhow::ensure!(access.full_access, "account lacks cancellation access");
            Ok(())
        });

        match access {
            Ok(()) => Ok(plan),
            Err(e) => self.recover_retained_cancels(journal, plan, sender, e),
        }
    }

    fn recover_retained_cancels(
        &self,
        journal: &OrderJournal,
        mut plan: Vec<(UUID4, UUID4)>,
        sender: &EventSender<ExecutionEvent>,
        access_error: anyhow::Error,
    ) -> anyhow::Result<Vec<(UUID4, UUID4)>> {
        // Deny only commands proven undispatched. Keep the original order
        // of previously sent targets for the caller's reconciliation pass.
        for &(command, target) in &plan {
            if !journal.cancel_reconciliation_only(target) {
                self.deny(journal, Some(command), sender)?;
            }
        }
        plan.retain(|(_, target)| journal.cancel_reconciliation_only(*target));
        if plan.is_empty() {
            return Err(access_error);
        }
        log::warn!("T-Bank new cancellations withheld during recovery: {access_error:#}");
        Ok(plan)
    }

    async fn cancel(
        &self,
        owner: &mut SandboxOrderClient,
        command: UUID4,
        target: UUID4,
        sender: &EventSender<ExecutionEvent>,
    ) -> anyhow::Result<()> {
        let result = async {
            // The caller reconciles every target after dispatch. A retained
            // cancellation may still be in flight, even under a different UUID.
            if !owner.journal().cancel_reconciliation_only(target)
                && owner.active_for_cancel(target).await?
            {
                owner.cancel(command, target).await?;
            }
            Ok::<(), anyhow::Error>(())
        }
        .await;

        if result.is_err() {
            self.deny(owner.journal(), Some(command), sender)?;
        }
        result
    }

    pub(crate) fn deny(
        &self,
        journal: &OrderJournal,
        command: Option<UUID4>,
        sender: &EventSender<ExecutionEvent>,
    ) -> anyhow::Result<()> {
        Self::publish_denials(self.denials(journal, command), sender)
    }

    fn denials<'a>(
        &'a self,
        journal: &'a OrderJournal,
        command: Option<UUID4>,
    ) -> impl Iterator<Item = OrderEventAny> + 'a {
        self.pending
            .iter()
            .filter(move |request| command.is_none_or(|id| id == request.id))
            .filter_map(move |request| request.denial(journal, self.account))
    }

    fn publish_denials(
        events: impl IntoIterator<Item = OrderEventAny>,
        sender: &EventSender<ExecutionEvent>,
    ) -> anyhow::Result<()> {
        for event in events {
            sender
                .send(ExecutionEvent::Order(event))
                .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
        }
        Ok(())
    }
}

impl CommandScope<'_> {
    /// Capture pending identities on the cache thread. Only immutable
    /// command metadata and the lease cross into the broker task.
    pub(crate) fn run(
        &self,
        requests: impl IntoIterator<Item = Request>,
        schedule: impl FnOnce(Dispatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let lease = Arc::new(());
        let mut pending = Vec::new();
        let mut duplicate = false;
        {
            let cache = self.cache.try_borrow()?;
            let mut active = self.dispatches.0.borrow_mut();
            active.retain(|_, (token, _)| token.strong_count() > 0);

            for request in requests {
                if active.contains_key(&request.id) {
                    duplicate = true;
                    continue;
                }
                active.insert(request.id, (Arc::downgrade(&lease), request));

                if request.trader == self.trader
                    && request.client.is_none_or(|id| id == self.client)
                    && cache.client_id(&request.order) == Some(&self.client)
                    && cache
                        .order(&request.order)
                        .is_some_and(|order| request.matches(self.account, &order))
                {
                    pending.push(request);
                }
            }
        }
        let dispatch = Dispatch {
            _lease: lease,
            account: self.account,
            pending,
        };
        let result = if duplicate {
            Err(anyhow::anyhow!("duplicate or in-flight T-Bank command"))
        } else {
            schedule(dispatch.clone())
        };

        if result.is_err() && !dispatch.pending.is_empty() {
            let sender =
                try_get_exec_event_sender().context("execution event sender unavailable")?;

            if let Ok(owner) = self.owner.try_lock() {
                dispatch.deny(owner.journal(), None, &sender)?;
            } else {
                let owner = Arc::clone(self.owner);

                self.tasks.spawn(async move {
                    // Validate the entire refusal under the journal lock, but
                    // release it before the receiver can issue its next command.
                    let events: Vec<_> = {
                        let guard = owner.lock().await;
                        dispatch.denials(guard.journal(), None).collect()
                    };

                    if let Err(e) = Dispatch::publish_denials(events, &sender) {
                        log::warn!("T-Bank command denial delivery failed: {e:#}");
                    }
                })?;
            }
        }
        result
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{cell::RefCell, rc::Rc};

    use nautilus_common::{
        cache::Cache,
        clock::VirtualClock,
        factories::ExecutionClientFactory,
        live::runner::set_exec_event_sender,
        messages::execution::{BatchCancelOrders, BatchModifyOrders},
    };
    use nautilus_model::{
        enums::{OrderSide, OrderType},
        events::{OrderPendingCancel, OrderPendingUpdate},
        orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
        types::{Price, Quantity},
    };
    use rstest::rstest;

    use super::*;
    use crate::{
        execution_client::{
            TBankReconciliationConfig, TBankSandboxExecutionConfig, TBankSandboxExecutionFactory,
        },
        orders::{
            BrokerOrderObservation, BrokerOrderStatus,
            tests::{fixture, prepared},
        },
        provider::InstrumentFamily,
    };

    fn accepted() -> OrderAny {
        let account = AccountId::from("TBANK_SANDBOX-account");
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(prepared().instrument())
            .client_order_id(ClientOrderId::from("client"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .build();
        order
            .apply(TestOrderEventStubs::submitted(&order, account))
            .unwrap();
        order
            .apply(TestOrderEventStubs::accepted(
                &order,
                account,
                VenueOrderId::from("V0"),
            ))
            .unwrap();
        order
    }

    fn modification(order: &mut OrderAny) -> ModifyOrder {
        let cmd = ModifyOrder::new(
            order.trader_id(),
            Some(ClientId::from("TBANK")),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.venue_order_id(),
            Some(Quantity::from(10)),
            None,
            None,
            UUID4::new(),
            20.into(),
            None,
            None,
        );
        let mut marker = OrderPendingUpdate::new(
            cmd.trader_id,
            cmd.strategy_id,
            cmd.instrument_id,
            cmd.client_order_id,
            order.account_id(),
            UUID4::new(),
            cmd.ts_init,
            cmd.ts_init,
            false,
            cmd.venue_order_id,
            order.pending_update_quantity(cmd.quantity),
        );
        marker.causation_id = Some(cmd.command_id);
        order.apply(OrderEventAny::PendingUpdate(marker)).unwrap();
        cmd
    }

    pub(crate) fn check_completed_contract(
        owner: &mut SandboxOrderClient,
        mut completed: OrderAny,
        mut working: OrderAny,
    ) {
        use std::task::{Context, Poll, Waker};

        use crate::execution_client::TBankReconciliationClient;

        let done = cancellation(&mut completed);
        let fresh = cancellation(&mut working);
        let dispatch = Dispatch {
            _lease: Arc::new(()),
            account: completed.account_id().unwrap(),
            pending: vec![Request::from(&fresh), Request::from(&done)],
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        let plan = TBankReconciliationClient::cancel_plan(owner, vec![fresh.clone(), done.clone()])
            .unwrap();
        let terminal = plan[1];
        assert!(!owner.journal().cancel_reconciliation_only(plan[0].1));
        assert!(owner.journal().cancel_reconciliation_only(terminal.1));

        // A terminal target must not even wait for a new access check.
        let result = std::pin::pin!(dispatch.cancel_orders(owner, vec![done], &sender))
            .poll(&mut Context::from_waker(Waker::noop()));
        let Poll::Ready(Ok(targets)) = result else {
            panic!("expected immediate read-only recovery");
        };
        assert_eq!(targets, vec![terminal.1]);
        assert!(rx.try_recv().is_err());
        assert!(!owner.journal().has_cancel_intent(terminal.1));

        let retained = dispatch
            .recover_retained_cancels(
                owner.journal(),
                plan,
                &sender,
                anyhow::anyhow!("access unavailable"),
            )
            .unwrap();
        assert_eq!(retained, vec![terminal]);
        let ExecutionEvent::Order(OrderEventAny::CancelDenied(event)) = rx.try_recv().unwrap()
        else {
            panic!("expected a denial only for the working sibling");
        };
        assert_eq!(event.causation_id, Some(fresh.command_id));
        assert_eq!(event.client_order_id, fresh.client_order_id);
        assert!(rx.try_recv().is_err());
    }

    pub(crate) fn cancellation(order: &mut OrderAny) -> CancelOrder {
        let cmd = CancelOrder::new(
            order.trader_id(),
            Some(ClientId::from("TBANK")),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.venue_order_id(),
            UUID4::new(),
            20.into(),
            None,
            None,
        );
        let mut marker = OrderPendingCancel::new(
            cmd.trader_id,
            cmd.strategy_id,
            cmd.instrument_id,
            cmd.client_order_id,
            order.account_id(),
            UUID4::new(),
            cmd.ts_init,
            cmd.ts_init,
            false,
            cmd.venue_order_id,
        );
        marker.causation_id = Some(cmd.command_id);
        order.apply(OrderEventAny::PendingCancel(marker)).unwrap();
        cmd
    }

    #[rstest]
    #[case::cash(InstrumentFamily::Share)]
    #[case::class(InstrumentFamily::Future)]
    fn factory_clients_resolve_local_command_refusals(#[case] family: InstrumentFamily) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        drop(OrderJournal::create(&path, "account").unwrap());
        let original = std::fs::read(&path).unwrap();
        let (mut verified, terms) = fixture();
        verified.manifest.family = family;
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".to_string(),
                token: "test-token".to_owned().into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified],
            },
            terms: vec![terms],
            max_age_ns: 100,
        };
        let mut order = accepted();
        let first = modification(&mut order);
        let second = modification(&mut order);
        let cancel = cancellation(&mut order);
        let mut cache = Cache::default();
        cache
            .add_order(order.clone(), None, first.client_id, false)
            .unwrap();
        let cache = Rc::new(RefCell::new(cache));
        let client = TBankSandboxExecutionFactory
            .create(
                order.trader_id(),
                "TBANK",
                &config,
                CacheView::new(Rc::clone(&cache)),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        set_exec_event_sender(tx);
        let mut foreign = first.clone();
        foreign.strategy_id = StrategyId::from("OTHER-001");
        assert!(client.modify_order(foreign).is_err());
        assert!(rx.try_recv().is_err());
        let batch = BatchModifyOrders::new(
            first.trader_id,
            first.client_id,
            first.strategy_id,
            first.instrument_id,
            vec![first.clone(), second.clone()],
            UUID4::new(),
            first.ts_init,
            None,
            None,
        );
        assert!(client.batch_modify_orders(batch).is_err());

        for cmd in [first, second] {
            let ExecutionEvent::Order(event) = rx.try_recv().unwrap() else {
                panic!("expected modification denial");
            };
            assert!(
                matches!(&event, OrderEventAny::ModifyDenied(d) if d.causation_id == Some(cmd.command_id))
            );
            order = cache.borrow_mut().update_order(&event).unwrap();
            assert!(order.has_pending_command(OrderStatus::PendingCancel, cancel.command_id));
            assert!(!order.has_pending_command(OrderStatus::PendingUpdate, cmd.command_id));
        }
        let invalid = BatchCancelOrders::new(
            cancel.trader_id,
            cancel.client_id,
            cancel.strategy_id,
            cancel.instrument_id,
            vec![cancel.clone(), cancel.clone()],
            UUID4::new(),
            cancel.ts_init,
            None,
            None,
        );
        assert!(client.batch_cancel_orders(invalid).is_err());
        let ExecutionEvent::Order(event) = rx.try_recv().unwrap() else {
            panic!("expected cancellation denial");
        };
        assert!(
            matches!(&event, OrderEventAny::CancelDenied(d) if d.causation_id == Some(cancel.command_id))
        );
        order = cache.borrow_mut().update_order(&event).unwrap();
        assert_eq!(order.status(), OrderStatus::Accepted);
        assert_eq!(order.quantity(), Quantity::from(20));
        assert_eq!(order.price(), Some(Price::from("100.25")));
        assert!(client.cancel_order(cancel).is_err());
        assert!(rx.try_recv().is_err());
        assert_eq!(std::fs::read(path).unwrap(), original);
    }

    #[tokio::test]
    async fn concurrent_dispatch_does_not_deny_the_original_or_drop_a_busy_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        drop(OrderJournal::create(&path, "account").unwrap());
        let owner = Arc::new(tokio::sync::Mutex::new(
            SandboxOrderClient::reopen(&path, "account", "test-token".to_owned().into(), 1)
                .unwrap(),
        ));
        let mut order = accepted();
        let update = modification(&mut order);
        let cancel = cancellation(&mut order);
        let mut cache = Cache::default();
        cache
            .add_order(order.clone(), None, update.client_id, false)
            .unwrap();
        let cache = CacheView::new(Rc::new(RefCell::new(cache)));
        let tasks = TaskGroup::new();
        let scope = CommandScope {
            client: update.client_id.unwrap(),
            account: order.account_id().unwrap(),
            trader: order.trader_id(),
            cache: &cache,
            owner: &owner,
            tasks: &tasks,
            dispatches: &Dispatches::default(),
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        set_exec_event_sender(tx);
        let mut queued = None;
        scope
            .run([Request::from(&update)], |dispatch| {
                queued = Some(dispatch);
                Ok(())
            })
            .unwrap();
        assert!(!scope.dispatches.covers_query(scope.account, &order));
        let guard = owner.lock().await;
        assert!(
            scope
                .run([Request::from(&update)], |_| unreachable!())
                .is_err()
        );
        assert_eq!(tasks.len(), 0);
        assert!(
            scope
                .run([Request::from(&cancel)], |_| anyhow::bail!(
                    "command lane full"
                ))
                .is_err()
        );
        assert_eq!(tasks.len(), 1);
        assert!(rx.try_recv().is_err());
        drop(guard);
        let event = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let ExecutionEvent::Order(event) = event else {
            panic!("expected local cancel denial");
        };
        assert!(
            matches!(&event, OrderEventAny::CancelDenied(d) if d.causation_id == Some(cancel.command_id))
        );
        assert!(owner.try_lock().is_ok());
        order.apply(event).unwrap();
        assert!(order.has_pending_command(OrderStatus::PendingUpdate, update.command_id));
        assert_eq!(order.status(), OrderStatus::PendingUpdate);
        assert!(scope.dispatches.covers_query(scope.account, &order));
        assert!(
            !scope
                .dispatches
                .covers_query(AccountId::from("TBANK_SANDBOX-other"), &order)
        );
        drop(queued);
        assert!(!scope.dispatches.covers_query(scope.account, &order));
        assert!(
            scope
                .run([Request::from(&update)], |_| anyhow::bail!("refused"))
                .is_err()
        );
        let ExecutionEvent::Order(event) = rx.try_recv().unwrap() else {
            panic!("expected local modification denial");
        };
        order.apply(event).unwrap();
        assert_eq!(order.status(), OrderStatus::Accepted);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn missing_journal_target_denies_the_entire_batch_before_broker_access() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        drop(OrderJournal::create(&path, "account").unwrap());
        let owner = SandboxOrderClient::reopen(&path, "account", "test-token".to_owned().into(), 1)
            .unwrap();
        let mut order = accepted();
        let cancel = cancellation(&mut order);
        let dispatch = Dispatch {
            _lease: Arc::new(()),
            account: order.account_id().unwrap(),
            pending: vec![Request::from(&cancel)],
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        assert!(
            dispatch
                .admit_cancels(&owner, vec![cancel], &sender)
                .await
                .is_err()
        );
        let ExecutionEvent::Order(event) = rx.try_recv().unwrap() else {
            panic!("expected cancellation denial");
        };
        order.apply(event).unwrap();
        assert_eq!(order.status(), OrderStatus::Accepted);
        assert!(owner.journal().requests().is_empty());
    }

    #[rstest]
    #[tokio::test]
    async fn retained_cancel_is_never_denied_after_restart(
        #[values(false, true)] acknowledged: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let order = prepared();
        let id = order.request_id();
        journal.admit_submit(order).unwrap();
        journal
            .observe(BrokerOrderObservation {
                request_id: id,
                venue_order_id: "V0".into(),
                status: BrokerOrderStatus::New,
                lots_requested: 2,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 13.into(),
                order_date: Some(12.into()),
            })
            .unwrap();
        let mut native = accepted();
        let cmd = cancellation(&mut native);
        let request = Request::from(&cmd);
        let account = native.account_id().unwrap();
        assert!(request.matches(account, &native));
        assert!(request.denial(&journal, account).is_some());
        journal.admit_cancel(cmd.command_id, id, 20.into()).unwrap();
        if acknowledged {
            journal
                .acknowledge_cancel(cmd.command_id, 21.into())
                .unwrap();
        }
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        assert!(request.denial(&journal, account).is_none());
        assert!(native.is_pending_cancel());
        drop(journal);

        // A new native command may arrive before the first broker response.
        let mut owner =
            SandboxOrderClient::reopen(&path, "account", "test-token".to_owned().into(), 1)
                .unwrap();
        let mut retry_order = accepted();
        let retry = cancellation(&mut retry_order);
        let dispatch = Dispatch {
            _lease: Arc::new(()),
            account,
            pending: vec![Request::from(&retry)],
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        dispatch.deny(owner.journal(), None, &sender).unwrap();
        dispatch
            .cancel(&mut owner, retry.command_id, id, &sender)
            .await
            .unwrap();
        assert!(rx.try_recv().is_err());
        assert!(owner.journal().proves_not_dispatched(retry.command_id));
        let before = std::fs::read(&path).unwrap();

        for command in [cmd, retry.clone()] {
            let targets = dispatch
                .cancel_orders(&mut owner, vec![command], &sender)
                .await
                .unwrap();
            assert_eq!(targets, vec![id]);
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert!(rx.try_recv().is_err());
        assert!(retry_order.is_pending_cancel());
    }

    #[rstest]
    fn mixed_cancellation_access_failure_recovers_only_retained_targets(
        #[values(false, true)] production: bool,
    ) {
        use crate::{
            execution_client::TBankReconciliationClient,
            recovery::tests::{reopen_with_limits, working_journal, working_pair_on},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = working_journal(&path, production);
        let mut pair = working_pair_on(&mut journal, true, true);
        let id = pair.snapshots[0].0;
        journal.admit_cancel(UUID4::new(), id, 20.into()).unwrap();
        drop(journal);

        let retry = cancellation(&mut pair.snapshots[0].1);
        let fresh = cancellation(&mut pair.snapshots[1].1);
        let mixed = Dispatch {
            _lease: Arc::new(()),
            account: pair.snapshots[0].1.account_id().unwrap(),
            pending: vec![Request::from(&fresh), Request::from(&retry)],
        };
        let owner = reopen_with_limits(&path, production, retry.strategy_id, 3, 3, 60);
        let before = std::fs::read(&path).unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let sender = EventSender::from(tx);
        let plan =
            TBankReconciliationClient::cancel_plan(&owner, vec![fresh.clone(), retry.clone()])
                .unwrap();
        let retained = (retry.command_id, id);
        let targets = mixed
            .recover_retained_cancels(
                owner.journal(),
                plan,
                &sender,
                anyhow::anyhow!("access unavailable"),
            )
            .unwrap();
        assert_eq!(targets, vec![retained]);
        let ExecutionEvent::Order(OrderEventAny::CancelDenied(event)) = rx.try_recv().unwrap()
        else {
            panic!("expected only the undispatched cancellation denial");
        };
        assert_eq!(event.causation_id, Some(fresh.command_id));
        assert_eq!(event.client_order_id, fresh.client_order_id);
        assert!(rx.try_recv().is_err());
        pair.snapshots[1]
            .1
            .apply(OrderEventAny::CancelDenied(event))
            .unwrap();
        assert_eq!(pair.snapshots[1].1.status(), OrderStatus::Accepted);
        assert!(pair.snapshots[0].1.is_pending_cancel());
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}

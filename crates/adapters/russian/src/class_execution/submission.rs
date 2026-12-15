//! Serialize independent DAY limits through the same admission path as single orders.

use std::fmt::Debug;

use nautilus_model::enums::{OrderType, TimeInForce};

use super::*;

pub(super) fn retained_leg(
    journal: &crate::order_journal::OrderJournal,
    order: &OrderAny,
    report: &OrderStatusReport,
) -> anyhow::Result<Option<OrderSubmitted>> {
    journal.require_consistent_executions()?;
    let request = journal
        .request_for_client(order.client_order_id())
        .context("missing retained class request")?;
    let intent = journal
        .order(request)
        .context("missing retained class intent")?;
    let Some(event) = retained_event(intent, order)? else {
        return Ok(None);
    };
    let observed = journal
        .latest(request)
        .context("missing class order status")?;
    let mut expected = reports::order_report(event.account_id, intent, observed)?;
    expected.report_id = report.report_id;
    anyhow::ensure!(
        &expected == report,
        "broker report differs from retained class submission"
    );
    Ok(Some(event))
}

pub(super) fn undispatched_members(
    journal: &crate::order_journal::OrderJournal,
    order: &OrderAny,
    report: &OrderStatusReport,
) -> anyhow::Result<Vec<(ClientOrderId, UUID4)>> {
    journal.require_consistent_executions()?;
    let request = journal
        .request_for_client(order.client_order_id())
        .context("missing retained list head")?;
    let intent = journal
        .order(request)
        .context("missing retained list intent")?;

    if intent.list_tail.is_empty() {
        return Ok(Vec::new());
    }
    retained_leg(journal, order, report)?.context("missing retained list submission")?;
    let mut missing = Vec::new();

    for &(id, init, request) in &intent.list_tail {
        if let Some(member) = journal.order(request) {
            let (list, event) = member
                .list_submission()
                .context("missing dispatched list member")?;
            anyhow::ensure!(
                missing.is_empty()
                    && member.client_order_id() == id
                    && member.side() == order.order_side()
                    && Some(list) == order.order_list_id()
                    && event.trader_id == order.trader_id()
                    && event.strategy_id == order.strategy_id()
                    && event.instrument_id == order.instrument_id()
                    && event.causation_id == Some(init)
                    && journal.request_for_client(id).is_some(),
                "inconsistent retained list dispatch sequence"
            );
        } else {
            anyhow::ensure!(
                journal.request_for_client(id).is_none() && journal.proves_not_dispatched(request),
                "uncertain retained list dispatch"
            );
            missing.push((id, init));
        }
    }
    Ok(missing)
}

pub(super) fn retained_event(
    intent: &PreparedOrder,
    order: &OrderAny,
) -> anyhow::Result<Option<OrderSubmitted>> {
    let (list_id, event) = match (intent.list_submission(), intent.direct_submission()) {
        (Some((list, event)), None) => (Some(list), event),
        (None, Some(event)) => (None, event),
        (None, None) => return Ok(None),
        _ => anyhow::bail!("ambiguous retained class submission"),
    };
    let init = order.init_event();
    let tif = match intent.instruction() {
        OrderInstruction::LimitDay => TimeInForce::Day,
        OrderInstruction::LimitIoc => TimeInForce::Ioc,
        _ => anyhow::bail!("unsupported retained class instruction"),
    };
    let initialized = order.status() == OrderStatus::Initialized
        && order.events_ref().len() == 1
        && order.account_id().is_none()
        && order.venue_order_id().is_none();
    let submitted = order.events_ref().get(1) == Some(&OrderEventAny::Submitted(event))
        && order.account_id() == Some(event.account_id);
    anyhow::ensure!(
        (initialized || submitted)
            && order.order_list_id() == list_id
            && init.order_list_id == list_id
            && init.order_side == intent.side()
            && init.quantity.as_decimal() == Decimal::from(intent.native_units(intent.lots())?)
            && init.price.map(|price| price.as_decimal()) == intent.native_price()
            && !init.post_only
            && !init.quote_quantity
            && !init.reconciliation
            && init.emulation_trigger.is_none()
            && Some(order.init_id()) == event.causation_id
            && order.trader_id() == event.trader_id
            && order.strategy_id() == event.strategy_id
            && order.instrument_id() == event.instrument_id
            && order.client_order_id() == event.client_order_id
            && order.order_type() == OrderType::Limit
            && order.time_in_force() == tif
            && order.contingency_type().is_none()
            && order.parent_order_id().is_none()
            && order.linked_order_ids().is_none_or(<[_]>::is_empty)
            && order.emulation_trigger().is_none()
            && order.is_reduce_only() == intent.reduction.is_some()
            && order.exec_algorithm_id().is_none(),
        "native order differs from retained class submission"
    );
    Ok(Some(event))
}

struct Snapshot {
    peers: Vec<OrderAny>,
    state: AccountState,
    balances: Vec<AccountBalance>,
    units: Decimal,
}

impl Snapshot {
    fn capture(
        cache: &Cache,
        client: ClientId,
        account: AccountId,
        cmd: &SubmitOrder,
    ) -> anyhow::Result<Self> {
        let native = cache
            .account(&account)
            .context("native class account missing")?;
        let mut peers = Vec::new();

        for peer in cache.orders_open_refs(None, None, None, Some(&account), None) {
            let peer_id = peer.client_order_id();
            anyhow::ensure!(
                cache.client_id(&peer_id) == Some(&client)
                    && peer.strategy_id() == cmd.strategy_id
                    && matches!(
                        peer.status(),
                        OrderStatus::Accepted | OrderStatus::PartiallyFilled
                    ),
                "class peer outside stable native strategy inventory"
            );
            peers.push(cache.try_order_owned(&peer_id)?);
        }
        let positions = cache.positions(None, None, None, Some(&account), None);
        anyhow::ensure!(
            positions
                .iter()
                .all(|p| p.trader_id == cmd.trader_id && p.instrument_id == cmd.instrument_id),
            "unscoped native class position"
        );
        let units: Decimal = positions.iter().map(|p| p.signed_qty).sum();

        if matches!(
            cache.instrument(&cmd.instrument_id),
            Some(InstrumentAny::FuturesContract(_))
        ) && (units < Decimal::ZERO || cmd.order_init.order_side == OrderSide::Sell)
        {
            anyhow::ensure!(
                cache.resolve_oms_type(cmd.strategy_id, Some(client)) == OmsType::Netting
                    && !cmd.strategy_id.is_external()
                    && positions
                        .iter()
                        .filter(|p| p.is_open())
                        .all(|p| p.strategy_id == cmd.strategy_id
                            && p.id
                                == nautilus_common::cache::netting_position_id(
                                    cmd.instrument_id,
                                    cmd.strategy_id
                                )),
                "futures sale or cover requires an owned netting position"
            );
        }
        Ok(Self {
            peers,
            state: native
                .last_event()
                .context("missing native account state")?,
            balances: native.balances().into_values().collect(),
            units,
        })
    }

    fn verify(&self, cut: &ClassCut) -> anyhow::Result<()> {
        cut.verify_evidence(&self.state)?;
        anyhow::ensure!(
            cut.units == self.units
                && cut.balances.len() == self.balances.len()
                && cut
                    .balances
                    .iter()
                    .all(|balance| self.balances.contains(balance)),
            "native custody or wallets changed before class submission"
        );
        Ok(())
    }
}

struct PendingLeg {
    prior: Arc<SubmitOrder>,
    next: Arc<SubmitOrder>,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<Snapshot>>,
}

// Workers cannot borrow CacheView. Request a fresh snapshot from the node's
// lifecycle callback only after publication of the previous leg.
#[derive(Clone, Default)]
pub(super) struct ListSync(Arc<Mutex<Option<PendingLeg>>>);

impl Debug for ListSync {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(ListSync)).finish_non_exhaustive()
    }
}

impl ListSync {
    async fn snapshot(
        &self,
        prior: Arc<SubmitOrder>,
        next: Arc<SubmitOrder>,
        max_age: u64,
    ) -> anyhow::Result<Snapshot> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        *self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("list snapshot lock poisoned"))? =
            Some(PendingLeg { prior, next, reply });
        tokio::time::timeout(Duration::from_nanos(max_age), receive).await??
    }

    pub(super) fn answer(
        &self,
        view: &CacheView,
        client: ClientId,
        account: AccountId,
    ) -> anyhow::Result<bool> {
        let Some(pending) = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("list snapshot lock poisoned"))?
            .take()
        else {
            return Ok(false);
        };

        if !pending.reply.is_closed() {
            let result = (|| {
                let cache = view.try_borrow()?;
                let prior = cache.try_order_owned(&pending.prior.client_order_id)?;
                anyhow::ensure!(
                    prior.init_event() == &pending.prior.order_init
                        && prior.account_id() == Some(account)
                        && cache.client_id(&prior.client_order_id()) == Some(&client)
                        && prior.venue_order_id().is_some()
                        && matches!(
                            prior.status(),
                            OrderStatus::Accepted
                                | OrderStatus::PartiallyFilled
                                | OrderStatus::Filled
                        ),
                    "previous list leg has not reached native execution"
                );
                check_leg(&cache, client, &pending.next)?;
                Snapshot::capture(&cache, client, account, &pending.next)
            })();
            let _ = pending.reply.send(result);
        }
        Ok(true)
    }
}

fn check_leg(cache: &Cache, client: ClientId, cmd: &SubmitOrder) -> anyhow::Result<()> {
    let order = cache.try_order_owned(&cmd.client_order_id)?;
    let init = &cmd.order_init;
    anyhow::ensure!(
        order.init_event() == init
            && order.status() == OrderStatus::Initialized
            && order.venue_order_id().is_none()
            && order.account_id().is_none()
            && order.quantity() == init.quantity
            && order.price() == init.price
            && order.filled_qty().is_zero()
            && order.events_ref().len() == 1
            && cache.client_id(&cmd.client_order_id) == Some(&client)
            && cache.position_id(&cmd.client_order_id).is_none()
            && init.order_type == OrderType::Limit
            && init.time_in_force == TimeInForce::Day
            && init.contingency_type.is_none()
            && init.linked_order_ids.as_ref().is_none_or(Vec::is_empty)
            && init.parent_order_id.is_none()
            && init.emulation_trigger.is_none()
            && !init.reduce_only,
        "list requires independent native DAY limits"
    );
    Ok(())
}

impl ClassExecutionClient {
    pub(super) fn list_commands(&self, cmd: &SubmitOrderList) -> anyhow::Result<Vec<SubmitOrder>> {
        let cache = self.cache.try_borrow()?;
        let list = &cmd.order_list;
        list.validate()?;
        let stored = cache.try_order_list(&list.id)?;
        anyhow::ensure!(
            self.client.environment() == Environment::Sandbox
                && cmd.trader_id == self.trader
                && cmd.client_id.is_none_or(|id| id == self.id)
                && cmd.instrument_id == self.scope.instrument()
                && cmd.position_id.is_none()
                && cmd.params.is_none()
                && cmd.exec_algorithm_id.is_none()
                && list.len() == cmd.order_inits.len()
                && list.ts_init == cmd.ts_init
                && list.strategy_id == cmd.strategy_id
                && list.instrument_id == cmd.instrument_id
                && stored.instrument_id == list.instrument_id
                && stored.strategy_id == list.strategy_id
                && stored.ts_init == list.ts_init
                && stored.client_order_ids == list.client_order_ids,
            "unsupported or mismatched class list"
        );
        let mut commands = Vec::with_capacity(list.len());

        for (id, init) in list.client_order_ids.iter().zip(&cmd.order_inits) {
            anyhow::ensure!(
                init.client_order_id == *id
                    && init.instrument_id == cmd.instrument_id
                    && init.trader_id == cmd.trader_id
                    && init.strategy_id == cmd.strategy_id
                    && init.order_list_id == Some(list.id)
                    && init.order_side == cmd.order_inits[0].order_side,
                "class list leg identity or direction conflict"
            );
            let mut leg = SubmitOrder::new(
                cmd.trader_id,
                Some(self.id),
                cmd.strategy_id,
                cmd.instrument_id,
                *id,
                init.clone(),
                None,
                None,
                None,
                UUID4::new(),
                cmd.ts_init,
                cmd.correlation_id,
            );
            leg.causation_id = Some(cmd.command_id);
            check_leg(&cache, self.id, &leg)?;
            commands.push(leg);
        }
        Ok(commands)
    }

    pub(super) fn submit_commands(
        &self,
        mut commands: Vec<SubmitOrder>,
        list: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.derivative_recovery,
            "derivative recovery is read-only"
        );
        let command = reserve_command(&self.commands)?;
        anyhow::ensure!(
            self.admission.state() == ClassAdmission::Ready,
            "class command lane unavailable"
        );
        let cmd = commands.first_mut().context("empty class submission")?;
        anyhow::ensure!(
            cmd.trader_id == self.trader
                && cmd.instrument_id == self.scope.instrument()
                && cmd.client_id.is_none_or(|id| id == self.id),
            "class command scope mismatch"
        );
        let cache = self.cache.try_borrow()?;
        self.interrupted_releases
            .require_clear(&cache, self.account)?;
        let snapshot = Snapshot::capture(&cache, self.id, self.account, cmd)?;
        let (release_id, entry) = if list {
            (None, None)
        } else {
            let order = cache.try_order_owned(&cmd.client_order_id)?;
            anyhow::ensure!(
                cmd.order_init.order_list_id == order.order_list_id()
                    && cache.client_id(&cmd.client_order_id) == Some(&self.id)
                    && order.instrument_id() == cmd.instrument_id
                    && order.trader_id() == cmd.trader_id
                    && order.strategy_id() == cmd.strategy_id
                    && order.quantity() == cmd.order_init.quantity
                    && order.price() == cmd.order_init.price
                    && order.order_side() == cmd.order_init.order_side
                    && order.time_in_force() == cmd.order_init.time_in_force
                    && order.order_type() == cmd.order_init.order_type
                    && order.account_id().is_none_or(|id| id == self.account)
                    && order.is_reduce_only() == cmd.order_init.reduce_only
                    && !order.is_post_only()
                    && !order.is_quote_quantity(),
                "native class order differs from command"
            );
            let release = crate::orders::resolve_local_release(
                cmd,
                &order,
                &cache,
                self.id,
                self.client.environment(),
            )?;

            if release.is_none() {
                anyhow::ensure!(
                    order.init_event() == &cmd.order_init
                        && order.events_ref().len() == 1
                        && order.account_id().is_none(),
                    "standalone order differs from native initialization"
                );
            }
            let entry =
                resolve_class_target(cmd, &order, &cache, self.id, self.account, &snapshot.peers)?;
            anyhow::ensure!(
                snapshot.peers.is_empty() || (entry.is_none() && release.is_none()),
                "linked class order requires exclusive admission"
            );
            (release, entry)
        };
        drop(cache);
        let batch = Batch {
            client: self.client.clone(),
            scope: self.scope.clone(),
            admission: Arc::clone(&self.admission),
            account: self.account,
            id: self.id,
            bond_reference: Arc::clone(&self.bond_reference),
            sender: try_get_exec_event_sender().context("missing execution sender")?,
            sync: self.list_sync.clone(),
        };
        let owner = Arc::clone(&self.owner);
        let commands: Vec<_> = commands.into_iter().map(Arc::new).collect();
        *self.submissions.borrow_mut() = commands.iter().map(Arc::downgrade).collect();

        self.tasks.spawn(async move {
            let _command = command;
            let mut owner = owner.lock().await;
            Box::pin(batch.run(&mut owner, commands, snapshot, release_id, entry)).await;
        })?;
        Ok(())
    }
}

struct Batch {
    client: TBankClient,
    scope: ClassScope,
    admission: Arc<ClassGate>,
    account: AccountId,
    id: ClientId,
    bond_reference: Arc<RwLock<VerifiedInstrument>>,
    sender: EventSender<ExecutionEvent>,
    sync: ListSync,
}

impl Batch {
    fn deny(&self, commands: &[Arc<SubmitOrder>]) {
        for cmd in commands {
            let at = clock();
            let event = OrderDenied::new(
                cmd.trader_id,
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                "T-Bank class admission refused".into(),
                UUID4::new(),
                at,
                at,
            );

            if let Err(e) = send(
                &self.sender,
                ExecutionEvent::Order(OrderEventAny::Denied(event)),
            ) {
                self.admission
                    .transition(ClassAdmission::Ready, ClassAdmission::Halted);
                log::warn!("T-Bank class denial delivery failed: {e:#}");
            }
        }
    }

    async fn run(
        &self,
        owner: &mut SandboxOrderClient,
        commands: Vec<Arc<SubmitOrder>>,
        mut snapshot: Snapshot,
        release_id: Option<UUID4>,
        entry: Option<OrderAny>,
    ) {
        for (index, cmd) in commands.iter().enumerate() {
            if index != 0 {
                match self
                    .sync
                    .snapshot(
                        Arc::clone(&commands[index - 1]),
                        Arc::clone(cmd),
                        self.scope.max_age_ns,
                    )
                    .await
                {
                    Ok(next) => snapshot = next,
                    Err(e) => {
                        log::warn!("T-Bank list stopped before dispatch: {e:#}");
                        self.deny(&commands[index..]);
                        return;
                    }
                }
            }

            let prepared = self
                .prepare_leg(
                    owner,
                    &commands[index..],
                    &snapshot,
                    release_id,
                    entry.as_ref(),
                )
                .await;
            let mut order = match prepared {
                Ok(order) => order,
                Err(e) => {
                    log::warn!("T-Bank class admission withheld: {e:#}");
                    self.deny(&commands[index..]);
                    return;
                }
            };
            let request = order.request_id();
            let submitted = order.class_submission_event(cmd, self.account, release_id, clock());

            if index == 0 {
                order.list_tail = commands[1..]
                    .iter()
                    .map(|member| {
                        (
                            member.client_order_id,
                            member.order_init.event_id,
                            member.command_id,
                        )
                    })
                    .collect();
            }

            if let Err(e) = owner
                .submit_after_admission(order, self.scope.max_age_ns, None, || {
                    send(
                        &self.sender,
                        ExecutionEvent::Order(OrderEventAny::Submitted(submitted)),
                    )
                })
                .await
            {
                if e.is::<crate::production_risk::AdmissionDenied>() {
                    self.deny(&commands[index..]);
                    return;
                }
                log::warn!("T-Bank class submission needs recovery: {e:#}");
            }

            if let Err(e) = publish_order(
                &self.client,
                owner,
                &self.scope,
                self.account,
                self.id,
                ClassPublication::Submit(request, snapshot.units),
                &self.sender,
            )
            .await
            {
                let next =
                    if owner.journal().request_for_client(cmd.client_order_id) == Some(request) {
                        ClassAdmission::Recovering(request)
                    } else {
                        ClassAdmission::Halted
                    };
                self.admission.transition(ClassAdmission::Ready, next);
                log::warn!("T-Bank class execution requires reconciliation: {e:#}");
                // Never deny the leg whose dispatch is uncertain.
                self.deny(&commands[index + 1..]);
                return;
            }
        }
    }

    async fn prepare_leg(
        &self,
        owner: &mut SandboxOrderClient,
        remaining: &[Arc<SubmitOrder>],
        snapshot: &Snapshot,
        release_id: Option<UUID4>,
        entry: Option<&OrderAny>,
    ) -> anyhow::Result<PreparedOrder> {
        anyhow::ensure!(
            self.admission.state() == ClassAdmission::Ready,
            "class command lane closed"
        );
        let cut = self
            .scope
            .reconcile(&self.client, owner, self.account)
            .await?;
        snapshot.verify(&cut)?;

        if let Some(entry) = entry {
            verify_class_entry(entry, &cut.orders)?;
        }
        let mut cmd = remaining[0].as_ref().clone();
        // Keep list membership in the native cache. The sandbox endpoint
        // receives one independent order per request.
        let list = cmd.order_init.order_list_id.take();

        if list.is_some() {
            let at = clock();
            anyhow::ensure!(
                cmd.ts_init <= at && at.as_u64() - cmd.ts_init.as_u64() <= self.scope.max_age_ns,
                "class order list expired before admission"
            );
        }
        let (mut order, verified) = prepare(
            &self.client,
            owner,
            &self.scope,
            &cmd,
            &cut,
            &snapshot.peers,
            release_id.is_some(),
        )
        .await?;

        if remaining.len() > 1 {
            let at = clock();
            let terms = self.scope.book.resolve(cmd.instrument_id, at, at)?;

            let mut tail = Vec::new();

            for next in &remaining[1..] {
                anyhow::ensure!(
                    owner
                        .journal()
                        .request_for_client(next.client_order_id)
                        .is_none(),
                    "retained list leg requires recovery"
                );
                let mut child = next.as_ref().clone();
                child.order_init.order_list_id = None;
                let mut pending = PreparedOrder::from_command(
                    owner.journal().account(),
                    &child,
                    &verified,
                    terms,
                    at,
                    self.scope.max_age_ns,
                )?;

                if matches!(
                    verified.manifest.family,
                    InstrumentFamily::Bond | InstrumentFamily::Future
                ) {
                    pending.short_strategy = order.short_strategy;
                    pending.validate()?;
                    tail.push(pending);
                }
            }

            if !tail.is_empty() {
                verify_pending_cash(
                    owner.journal(),
                    None,
                    &order,
                    &verified,
                    terms,
                    &class_funding(
                        &self.client,
                        &order,
                        &verified,
                        &cut,
                        self.scope.max_short_lots,
                    )
                    .await?,
                    &tail,
                )?;
            }
        }

        if list.is_some() {
            let at = clock();
            anyhow::ensure!(
                self.admission.state() == ClassAdmission::Ready
                    && cmd.ts_init <= at
                    && at.as_u64() - cmd.ts_init.as_u64() <= self.scope.max_age_ns,
                "class order list expired or stopped before dispatch"
            );
        }
        retain_bond_reference(&self.bond_reference, &verified)?;

        if let Some(entry) = entry {
            order.reduction = Some((
                entry.strategy_id(),
                entry
                    .position_id()
                    .context("missing class reduction target")?,
            ));
        }
        Ok(order)
    }
}

#[cfg(test)]
mod tests {
    use nautilus_common::clock::VirtualClock;
    use nautilus_model::{
        identifiers::OrderListId,
        instruments::Bond,
        orders::{OrderList, OrderTestBuilder, stubs::TestOrderEventStubs},
        types::{Money, Price, Quantity},
    };

    use super::*;
    use crate::{execution_client::TBankReconciliationConfig, order_journal::OrderJournal};

    fn fixture(
        bond: bool,
        side: OrderSide,
        total: Money,
    ) -> (
        tempfile::TempDir,
        ClassExecutionClient,
        Rc<RefCell<Cache>>,
        SubmitOrderList,
        TBankSandboxExecutionConfig,
    ) {
        let (mut verified, mut terms) = crate::orders::tests::bond_fixture();
        if bond {
            verified.observed_at = clock();
        } else {
            verified.manifest.family = InstrumentFamily::Future;
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::ONE,
            };
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("list.jsonl");
        drop(OrderJournal::create(&path, "account").unwrap());
        let client = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let mut cache = Cache::default();

        if bond {
            let book = TermsBook::new(vec![terms.clone()]).unwrap();
            let definition = Bond::new(
                terms.instrument,
                terms.instrument.symbol,
                1.into(),
                100.into(),
                2.into(),
                2.into(),
                2,
                &book,
            )
            .unwrap();
            cache.add_bond_definition(definition, &book).unwrap();
            cache.add_client_account(client, account);
        }
        let state = AccountState::new(
            account,
            if bond {
                AccountType::Cash
            } else {
                AccountType::Margin
            },
            vec![if bond {
                AccountBalance::new_checked(total, Money::zero(Currency::RUB()), total).unwrap()
            } else {
                AccountBalance::new_checked(total, total, Money::zero(Currency::RUB())).unwrap()
            }],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(Currency::RUB()),
        );
        cache.add_account(AccountAny::from(state)).unwrap();
        let orders = ["first", "second"].map(|id| {
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(terms.instrument)
                .client_order_id(ClientOrderId::from(id))
                .order_list_id(OrderListId::from("PAIR"))
                .side(side)
                .time_in_force(TimeInForce::Day)
                .quantity(Quantity::from(2))
                .price(Price::from("100.00"))
                .build()
        });
        let cmd = SubmitOrderList::new(
            orders[0].trader_id(),
            Some(client),
            orders[0].strategy_id(),
            OrderList::from_orders(&orders, 11.into()),
            orders
                .iter()
                .map(|order| order.init_event().clone())
                .collect(),
            None,
            None,
            None,
            UUID4::new(),
            11.into(),
            None,
        );

        for order in orders {
            cache.add_order(order, None, Some(client), true).unwrap();
        }
        cache.add_order_list(cmd.order_list.clone()).unwrap();
        let cache = Rc::new(RefCell::new(cache));
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".to_owned(),
                token: "test-token".to_owned().into(),
                journal_path: path,
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified],
            },
            terms: vec![terms],
            max_age_ns: if bond { 60_000_000_000 } else { 100 },
        };
        let adapter = ClassExecutionClient::new(
            client,
            cmd.trader_id,
            CacheView::new(cache.clone()),
            Rc::new(RefCell::new(VirtualClock::new())),
            &config,
            false,
        )
        .unwrap();
        (dir, adapter, cache, cmd, config)
    }

    #[rstest::rstest]
    #[case("4010.00 RUB", 2004, false)]
    #[case("4010.01 RUB", 2003, false)]
    #[case("4010.01 RUB", 2004, true)]
    fn bond_list_risk_checks_individual_dirty_limits_and_aggregate_fees(
        #[case] total: &str,
        #[case] limit: i32,
        #[case] allowed: bool,
    ) {
        use nautilus_common::{
            messages::execution::TradingCommand,
            msgbus::{self, MessagingSwitchboard, stubs::get_typed_into_message_saving_handler},
        };
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};

        let (_dir, adapter, cache, cmd, _) = fixture(true, OrderSide::Buy, Money::from(total));
        let mut clock = VirtualClock::new();
        clock.advance_time(12.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut risk = RiskEngine::new(RiskEngineConfig::default(), portfolio, clock, cache);
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        let (handler, events) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
        msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);
        let instrument = cmd.instrument_id;
        risk.register_bond_submit_route(instrument, Rc::new(|_, _| unreachable!()))
            .unwrap();
        risk.register_reported_bond_list_route(
            instrument,
            adapter.id,
            adapter.account,
            Rc::new(move |list| adapter.reported_bond_list_economics(list)),
        )
        .unwrap();
        risk.set_max_notional_per_order(instrument, Decimal::from(limit));
        risk.execute(TradingCommand::SubmitOrderList(cmd));

        if allowed {
            assert!(matches!(
                execution.get_messages().as_slice(),
                [TradingCommand::SubmitOrderList(_)]
            ));
            assert!(events.get_messages().is_empty());
        } else {
            assert!(execution.get_messages().is_empty());
            assert!(matches!(
                events.get_messages().as_slice(),
                [OrderEventAny::Denied(_), OrderEventAny::Denied(_)]
            ));
        }
    }

    #[rstest::rstest]
    #[case(OrderSide::Buy, "4010.00 RUB", 0, false)]
    #[case(OrderSide::Buy, "4010.01 RUB", 0, true)]
    #[case(OrderSide::Sell, "2.01 RUB", 3, false)]
    #[case(OrderSide::Sell, "2.00 RUB", 4, false)]
    #[case(OrderSide::Sell, "2.01 RUB", 4, true)]
    fn fresh_bond_cut_covers_all_remaining_limits(
        #[case] side: OrderSide,
        #[case] cash: &str,
        #[case] units: i32,
        #[case] allowed: bool,
    ) {
        let total = Money::from(cash);
        let (dir, adapter, _, cmd, config) = fixture(true, side, total);
        let verified = &config.reconciliation.instruments[0];
        let terms = &config.terms[0];
        let journal = OrderJournal::create(&dir.path().join("fresh.jsonl"), "account").unwrap();
        let pending: Vec<_> = adapter
            .list_commands(&cmd)
            .unwrap()
            .into_iter()
            .map(|mut leg| {
                leg.order_init.order_list_id = None;
                PreparedOrder::from_command(
                    "account",
                    &leg,
                    verified,
                    terms,
                    clock(),
                    config.max_age_ns,
                )
                .unwrap()
            })
            .collect();
        let funding = ClassFunding {
            max_short_lots: None,
            balances: &[
                AccountBalance::new_checked(total, Money::zero(Currency::RUB()), total).unwrap(),
            ],
            holdings: Decimal::from(units),
            margin_per_lot: None,
        };
        verify_group_cash(&journal, None, &pending[0], verified, terms, &funding).unwrap();
        let result = verify_pending_cash(
            &journal,
            None,
            &pending[0],
            verified,
            terms,
            &funding,
            &pending[1..],
        );
        assert_eq!(result.is_ok(), allowed, "{result:?}");
    }

    #[rstest::rstest]
    fn list_admission_binds_each_leg_to_its_native_identity() {
        let (_dir, adapter, _, cmd, _) = fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let legs = adapter.list_commands(&cmd).unwrap();
        assert_eq!(legs.len(), 2);
        assert_ne!(legs[0].command_id, legs[1].command_id);

        for (leg, init) in legs.iter().zip(&cmd.order_inits) {
            assert_eq!(leg.causation_id, Some(cmd.command_id));
            assert_eq!(&leg.order_init, init);
        }
        let mut duplicate = cmd.clone();
        duplicate.order_list.client_order_ids[1] = duplicate.order_list.client_order_ids[0];
        assert!(adapter.list_commands(&duplicate).is_err());
        let mut altered = cmd.clone();
        altered.order_inits[1].price = Some(Price::from("101.00"));
        assert!(adapter.list_commands(&altered).is_err());
        let mut linked = cmd.clone();
        linked.order_inits[1].parent_order_id = Some(legs[0].client_order_id);
        assert!(adapter.list_commands(&linked).is_err());
        let mut foreign = cmd;
        foreign.client_id = Some(ClientId::from("OTHER"));
        assert!(adapter.list_commands(&foreign).is_err());
        assert!(
            adapter
                .owner
                .try_lock()
                .unwrap()
                .journal()
                .requests()
                .is_empty()
        );
    }

    #[rstest::rstest]
    #[case::unconfirmed(false)]
    #[case::resting(true)]
    fn list_continuation_requires_applied_broker_acceptance(#[case] accepted: bool) {
        let (_dir, adapter, cache, cmd, _) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let legs = adapter.list_commands(&cmd).unwrap();
        let prior = Arc::new(legs[0].clone());
        let next = Arc::new(legs[1].clone());
        let mut order = cache
            .borrow()
            .try_order_owned(&prior.client_order_id)
            .unwrap();
        order
            .apply(TestOrderEventStubs::submitted(&order, adapter.account))
            .unwrap();

        if accepted {
            order
                .apply(TestOrderEventStubs::accepted(
                    &order,
                    adapter.account,
                    VenueOrderId::from("venue-first"),
                ))
                .unwrap();
        }

        for event in order.events().iter().skip(1) {
            cache.borrow_mut().update_order(event).unwrap();
        }
        let (reply, mut receiver) = tokio::sync::oneshot::channel();
        *adapter.list_sync.0.lock().unwrap() = Some(PendingLeg { prior, next, reply });
        assert!(
            adapter
                .list_sync
                .answer(&adapter.cache, adapter.id, adapter.account)
                .unwrap()
        );
        assert!(
            !adapter
                .list_sync
                .answer(&adapter.cache, adapter.id, adapter.account)
                .unwrap()
        );
        let snapshot = receiver.try_recv().unwrap();
        assert_eq!(snapshot.is_ok(), accepted);

        if accepted {
            let peers = snapshot.unwrap().peers;
            assert_eq!(peers.len(), 1);
            assert_eq!(peers[0].client_order_id(), order.client_order_id());
        }
    }

    #[rstest::rstest]
    #[case::uncertain(false)]
    #[case::gap(true)]
    fn never_deny_a_journaled_request_without_a_broker_reply(#[case] gap: bool) {
        use crate::orders::{BrokerOrderObservation, BrokerOrderStatus};

        let (dir, adapter, cache, cmd, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let legs = adapter.list_commands(&cmd).unwrap();
        let prepare = |leg: &SubmitOrder| {
            let mut intent = PreparedOrder::prepare(
                "account",
                leg.command_id,
                leg.client_order_id,
                &config.reconciliation.instruments[0],
                &config.terms[0],
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::from(2),
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap();
            intent.submission_event(leg, adapter.account, None, 12.into());
            intent
        };
        let mut head = prepare(&legs[0]);
        let second = &legs[1];
        let member = (
            second.client_order_id,
            second.order_init.event_id,
            second.command_id,
        );
        head.list_tail.push(member);

        if gap {
            head.list_tail.insert(
                0,
                (ClientOrderId::from("missing"), UUID4::new(), UUID4::new()),
            );
        }
        let observation = BrokerOrderObservation {
            request_id: head.request_id(),
            venue_order_id: "venue-first".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 2,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 14.into(),
            order_date: Some(13.into()),
        };
        let report = reports::order_report(adapter.account, &head, &observation).unwrap();
        let path = dir.path().join("interrupted.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(head).unwrap();
        journal.observe(observation).unwrap();
        journal.admit_submit(prepare(second)).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        let order = cache
            .borrow()
            .try_order_owned(&legs[0].client_order_id)
            .unwrap();
        let result = undispatched_members(&journal, &order, &report);

        if gap {
            assert!(result.is_err());
        } else {
            assert!(result.unwrap().is_empty());
        }
    }

    #[rstest::rstest]
    #[case::legacy(true, None)]
    #[case::different_initialization(false, None)]
    #[case::undispatched(true, Some(true))]
    #[case::conflicting_tail(true, Some(false))]
    fn restore_only_the_proven_leg_after_a_list_interruption(
        #[case] matching: bool,
        #[case] tail: Option<bool>,
    ) {
        use nautilus_execution::engine::ExecutionEngine;

        use crate::orders::{BrokerOrderObservation, BrokerOrderStatus};

        let (_dir, adapter, cache, cmd, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        let mut legs = adapter.list_commands(&cmd).unwrap();
        drop(adapter);
        let first = &mut legs[0];

        if !matching {
            first.order_init.event_id = UUID4::new();
        }
        let mut intent = PreparedOrder::prepare(
            "account",
            first.command_id,
            first.client_order_id,
            &config.reconciliation.instruments[0],
            &config.terms[0],
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(2),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        let submitted = intent.submission_event(first, account, None, 12.into());

        if let Some(valid) = tail {
            let next = &legs[1];
            let init = if valid {
                next.order_init.event_id
            } else {
                UUID4::new()
            };
            intent
                .list_tail
                .push((next.client_order_id, init, next.command_id));
            let mut duplicate = intent.clone();
            duplicate.list_tail.push(duplicate.list_tail[0]);
            assert!(duplicate.validate().is_err());
        }
        let observation = BrokerOrderObservation {
            request_id: intent.request_id(),
            venue_order_id: "venue-first".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 2,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 14.into(),
            order_date: Some(13.into()),
        };
        let report = reports::order_report(account, &intent, &observation).unwrap();
        let mut journal =
            OrderJournal::reopen(&config.reconciliation.journal_path, "account").unwrap();
        journal.admit_submit(intent.clone()).unwrap();
        journal.observe(observation).unwrap();
        drop(journal);

        let mut clock = VirtualClock::new();
        clock.advance_time(15.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let adapter = ClassExecutionClient::new(
            client,
            cmd.trader_id,
            CacheView::new(cache.clone()),
            clock.clone(),
            &config,
            false,
        )
        .unwrap();
        let reports = [report];
        assert_eq!(
            verify_class_working_orders(
                &cache.borrow(),
                cmd.trader_id,
                client,
                account,
                &reports,
                &[],
                Some(adapter.owner.try_lock().unwrap().journal()),
            )
            .is_ok(),
            matching
        );
        let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
        engine.register_client(Box::new(adapter)).unwrap();

        for _ in 0..2 {
            assert_eq!(
                engine
                    .recover_retained_order_acceptance(client, &reports, &[])
                    .is_ok(),
                matching
            );
            let cache = cache.borrow();
            let first = cache.try_order_owned(&legs[0].client_order_id).unwrap();
            let second = cache.try_order_owned(&legs[1].client_order_id).unwrap();
            assert_eq!(second.status(), OrderStatus::Initialized);
            assert_eq!(second.events_ref().len(), 1);

            if matching {
                assert_eq!(retained_event(&intent, &first).unwrap(), Some(submitted));
                assert_eq!(first.status(), OrderStatus::Accepted);
                assert_eq!(first.events_ref().len(), 3);
                assert_eq!(first.events_ref()[1], OrderEventAny::Submitted(submitted));
            } else {
                assert!(retained_event(&intent, &first).is_err());
                assert_eq!(first.status(), OrderStatus::Initialized);
            }
        }

        if matching {
            for _ in 0..2 {
                let result = engine.recover_retained_order_terminal(client, &reports);
                assert_eq!(result.is_ok(), tail != Some(false), "{result:?}");
                let second = cache
                    .borrow()
                    .try_order_owned(&legs[1].client_order_id)
                    .unwrap();

                if tail == Some(true) {
                    assert_eq!(second.status(), OrderStatus::Denied);
                    assert_eq!(second.events_ref().len(), 2);
                    assert!(matches!(second.last_event(), OrderEventAny::Denied(denied)
                        if denied.causation_id == Some(second.init_id())));
                } else {
                    assert_eq!(second.status(), OrderStatus::Initialized);
                    assert_eq!(second.events_ref().len(), 1);
                }
            }
        }
    }
}

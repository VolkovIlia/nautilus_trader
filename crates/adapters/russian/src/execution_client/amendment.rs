//! Serial amendments using the cash client's regular replacement and recovery checks.

use super::*;
use crate::{
    automatic_recovery::{AmendmentSnapshot, CashCut},
    orders::command_time_left,
    private_supervisor::PrivateHealth,
    recovery::{self, SpotPosition},
};

enum Snapshot {
    Single(Box<OrderAny>, Vec<SpotPosition>),
    Working(Box<AmendmentSnapshot>),
}

impl TBankReconciliationClient {
    pub(super) fn schedule_modifications(
        &self,
        commands: Vec<ModifyOrder>,
        dispatch: Dispatch,
    ) -> anyhow::Result<()> {
        self.ready()?;
        let cmd = commands.first().context("missing cash replacement")?;
        let batch = commands.len() > 1;
        anyhow::ensure!(
            !batch || self.tasks.is_empty(),
            "cash batch requires a free command lane"
        );
        anyhow::ensure!(
            self.production_order_scope
                .as_ref()
                .is_none_or(|scope| scope.contains(&cmd.instrument_id)),
            "production replacement falls outside the configured instrument scope"
        );
        let mode = self
            .sandbox
            .as_ref()
            .context("read-only reconciliation mode")?;
        anyhow::ensure!(
            cmd.trader_id == mode.trader
                && cmd.client_id.is_none_or(|id| id == self.id)
                && cmd.trigger_price.is_none()
                && cmd.params.is_none(),
            "unsupported replacement routing"
        );
        anyhow::ensure!(
            self.startup_verified.load(Ordering::Acquire) && self.tasks.len() < 2,
            "replacement startup or command lane unavailable"
        );
        let initial = {
            let cache = mode.cache.try_borrow()?;
            self.interrupted_releases
                .try_borrow()?
                .require_clear(&cache, self.account)?;
            validate_modify_inventory(&cache, self.account, &commands)?;
            let order = cache.try_order_owned(&cmd.client_order_id)?;
            anyhow::ensure!(
                order.trader_id() == cmd.trader_id
                    && order.strategy_id() == cmd.strategy_id
                    && order.instrument_id() == cmd.instrument_id
                    && order.account_id() == Some(self.account)
                    && cache.client_id(&cmd.client_order_id) == Some(&self.id)
                    && order.venue_order_id() == cmd.venue_order_id
                    && order.filled_qty().is_zero()
                    && matches!(
                        order.status(),
                        OrderStatus::Accepted | OrderStatus::PendingUpdate
                    ),
                "replacement scope differs from native order"
            );

            if order.contingency_type() == Some(ContingencyType::Oto) {
                let owner = self
                    .owner()?
                    .try_lock()
                    .context("bracket recovery in progress")?;
                crate::bracket::verify_bracket_amendment(
                    owner.journal(),
                    &order,
                    &cache,
                    self.id,
                    self.account,
                )?;
            }

            if order.is_sell()
                && let Some(quantity) = cmd.quantity
                && quantity > order.quantity()
                && let Some(position_id) = cache.position_id(&cmd.client_order_id)
            {
                let position = cache
                    .position(position_id)
                    .context("missing replacement position")?;
                anyhow::ensure!(
                    position.trader_id == cmd.trader_id
                        && position.strategy_id == cmd.strategy_id
                        && position.instrument_id == cmd.instrument_id
                        && position.account_id == self.account
                        && position.signed_qty >= quantity.as_decimal(),
                    "replacement exceeds targeted native holding"
                );
            }

            if batch
                || cache
                    .orders_open_refs(None, None, None, Some(&self.account), None)
                    .iter()
                    .any(|other| other.client_order_id() != cmd.client_order_id)
            {
                let owner = self
                    .owner()?
                    .try_lock()
                    .context("another reconciliation in progress")?;
                let native = cache
                    .account(&self.account)
                    .context("missing native cash account")?;
                let balance = crate::recovery::reported_rub_balance(&native)?;
                let snapshots = crate::recovery::capture_retained_orders(
                    owner.journal(),
                    &cache,
                    self.account,
                    mode.trader,
                    self.id,
                    None,
                )?;
                let fees = crate::recovery::RecoveryFeeEvidence::capture(
                    &cache,
                    self.account,
                    &snapshots,
                )?;
                let cut = self
                    .recovery_cash_cut
                    .lock()
                    .map_err(|_| anyhow::anyhow!("cash cut lock poisoned"))?
                    .clone()
                    .context("working order cash not yet synchronized")?;

                anyhow::ensure!(
                    cut.current(owner.journal(), &balance),
                    "stale working cash balance"
                );
                let positions = recovery::sandbox_position_quantities(
                    owner.journal(),
                    &cache,
                    self.account,
                    mode.trader,
                )?;
                Snapshot::Working(Box::new(AmendmentSnapshot {
                    native: native.cloned(),
                    positions,
                    orders: snapshots,
                    evidence: fees,
                    cut,
                }))
            } else {
                let positions = cache
                    .positions(None, None, None, Some(&self.account), None)
                    .into_iter()
                    .map(|position| crate::recovery::SpotPosition::from(&*position))
                    .collect::<Vec<_>>();
                Snapshot::Single(Box::new(order), positions)
            }
        };
        let instrument_index = self
            .instruments
            .iter()
            .position(|i| i.manifest.mapping.instrument == cmd.instrument_id)
            .context("missing replacement instrument")?;
        let financial_source = self.private_health.borrow().financial_source()?;

        anyhow::ensure!(
            !batch
                || matches!(
                    self.instruments[instrument_index].manifest.family,
                    InstrumentFamily::Share | InstrumentFamily::Fund
                ),
            "cash batch requires shares or funds"
        );
        let inner = Arc::clone(self.owner()?);
        let worker = Worker {
            account: self.account,
            health: self.private_health.borrow().clone(),
            financial_source,
            instruments: self.instruments.clone(),
            instrument_index,
            book: Arc::clone(&mode.book),
            max_age: mode.max_age_ns,
            pages: self.max_pages,
            sender: try_get_exec_event_sender().context("execution event sender unavailable")?,
            cash: Arc::clone(&self.recovery_cash_cut),
            sync: self.list_sync.clone(),
        };
        let cancel = self.tasks.cancellation_token();
        self.tasks.spawn(async move {
            tokio::select! {
                biased;
                ()=cancel.cancelled()=>(),
                ()=Box::pin(worker.run(inner,commands,initial,dispatch))=>(),
            }
        })?;
        Ok(())
    }
}

struct Worker {
    account: AccountId,
    health: PrivateHealth,
    financial_source: FinancialSource,
    instruments: Vec<VerifiedInstrument>,
    instrument_index: usize,
    book: Arc<TermsBook>,
    max_age: u64,
    pages: usize,
    sender: EventSender<ExecutionEvent>,
    cash: Arc<std::sync::Mutex<Option<CashCut>>>,
    sync: CashListSync,
}

type Continuation = tokio::sync::oneshot::Receiver<anyhow::Result<AmendmentSnapshot>>;

impl Worker {
    async fn run(
        &self,
        inner: Arc<tokio::sync::Mutex<SandboxOrderClient>>,
        commands: Vec<ModifyOrder>,
        mut snapshot: Snapshot,
        dispatch: Dispatch,
    ) {
        for (index, cmd) in commands.iter().enumerate() {
            let remaining = &commands[index..];
            let owner = inner.lock().await;
            let result =
                Box::pin(self.replace(owner, remaining, &mut snapshot, commands.len() > 1)).await;
            let failure = match result {
                Ok(None) => return,
                Ok(Some(receiver)) => {
                    let now = get_atomic_clock_realtime().get_time_ns();
                    let wait = command_time_left(cmd.ts_init, now, self.max_age);
                    match wait {
                        Err(e) => e,
                        Ok(wait) => match tokio::time::timeout(wait, receiver).await {
                            Ok(Ok(Ok(next))) => {
                                snapshot = Snapshot::Working(Box::new(next));
                                continue;
                            }
                            Ok(Ok(Err(e))) => e,
                            _ => anyhow::anyhow!("cash replacement snapshot unavailable"),
                        },
                    }
                }
                Err(e) => e,
            };
            let owner = inner.lock().await;
            let denial = match &snapshot {
                Snapshot::Single(cached, _) => {
                    if let Some(event) =
                        modification_denial(owner.journal(), self.account, cmd, cached)
                    {
                        self.sender
                            .send(ExecutionEvent::Order(event))
                            .map_err(|_| anyhow::anyhow!("execution receiver closed"))
                    } else {
                        Ok(())
                    }
                }
                Snapshot::Working(_) => dispatch.deny(owner.journal(), None, &self.sender),
            };

            if let Err(e) = denial {
                log::warn!("T-Bank modification denial delivery failed: {e:#}");
            }
            log::warn!("T-Bank replacement withheld: {failure:#}");
            return;
        }
    }

    async fn replace(
        &self,
        mut owner: tokio::sync::MutexGuard<'_, SandboxOrderClient>,
        commands: &[ModifyOrder],
        snapshot: &mut Snapshot,
        batch: bool,
    ) -> anyhow::Result<Option<Continuation>> {
        let cmd = &commands[0];
        command_time_left(
            cmd.ts_init,
            get_atomic_clock_realtime().get_time_ns(),
            self.max_age,
        )?;
        let target = owner.retained_request(Some(cmd.client_order_id), cmd.venue_order_id)?;
        let mut queued = Vec::new();
        let mut changes = Vec::new();
        let (cached, positions, group) = match snapshot {
            Snapshot::Single(order, positions) => {
                anyhow::ensure!(
                    !batch && owner.journal().pending() == [target],
                    "missing native working order inventory"
                );
                let local = recovery::spot_position_quantities(
                    owner.journal(),
                    std::mem::take(positions),
                    self.account,
                    cmd.trader_id,
                )?;
                (&**order, local, None)
            }
            Snapshot::Working(group) => {
                if batch {
                    owner.verify_cash_group_scope(cmd.instrument_id, cmd.strategy_id)?;
                    self.financial_source.verify_membership(owner.journal())?;
                }

                for change in commands {
                    let id = owner
                        .retained_request(Some(change.client_order_id), change.venue_order_id)?;
                    let order = group
                        .orders
                        .iter()
                        .find(|(request, _)| *request == id)
                        .map(|(_, order)| order)
                        .context("missing active replacement member")?;

                    if batch {
                        verify_member(change, order)?;
                    }
                    changes.push((id, change.command_id));
                    queued.push((change, order));
                }
                let (_, order) = queued.remove(0);
                (order, group.positions.clone(), Some(&**group))
            }
        };
        let verify = |owner: &SandboxOrderClient| -> anyhow::Result<_> {
            anyhow::ensure!(
                self.health.is_current(self.financial_source),
                "private streams unavailable for replacement"
            );

            if let Some(group) = group {
                let balance = recovery::reported_rub_balance(&group.native)?;
                anyhow::ensure!(
                    group.cut.current(owner.journal(), &balance),
                    "stale working order cash"
                );
                let working = group.evidence.working_limits(
                    owner,
                    self.account,
                    cmd.trader_id,
                    &group.orders,
                    &self.instruments,
                    WorkingAction::Replace(&changes),
                )?;
                Ok(Some((working, balance)))
            } else {
                anyhow::ensure!(
                    owner.journal().pending() == [target],
                    "working order inventory changed"
                );
                Ok(None)
            }
        };
        let working = verify(&owner)?;
        let broker = owner
            .verify_active_recovery_inventory(
                &self.instruments,
                self.financial_source,
                self.max_age,
            )
            .await?;
        broker.verify_positions(&positions)?;
        anyhow::ensure!(
            verify(&owner)? == working,
            "working inventory changed during replacement"
        );
        let mut expected = owner.journal().pending();
        let request = owner
            .replace(
                target,
                cmd,
                cached,
                &self.instruments[self.instrument_index],
                &self.book,
                self.max_age,
                &broker,
                working,
                batch.then_some(queued.as_slice()),
                || {
                    anyhow::ensure!(
                        self.health.is_current(self.financial_source),
                        "private streams changed before replacement"
                    );

                    command_time_left(
                        cmd.ts_init,
                        get_atomic_clock_realtime().get_time_ns(),
                        self.max_age,
                    )?;
                    Ok(())
                },
            )
            .await?;
        let updates = retained_replacement_updates(owner.journal(), request, cached)?;
        for event in &updates {
            self.sender
                .send(ExecutionEvent::Order(event.clone()))
                .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
        }

        if queued.is_empty() {
            return Ok(None);
        }
        let [OrderEventAny::Updated(update)] = updates.as_slice() else {
            anyhow::bail!("expected a single confirmed replacement");
        };
        let group = group.context("missing working cash snapshot")?;
        let pending = owner.journal().pending();
        let old = expected
            .iter_mut()
            .find(|id| **id == target)
            .context("missing predecessor")?;
        *old = request;
        anyhow::ensure!(
            pending.len() == expected.len() && expected.iter().all(|id| pending.contains(id)),
            "cash peer closed during replacement"
        );
        owner.journal().verify_working_limits(&pending)?;
        // A broker can publish the old cancellation and the new acceptance
        // in separate bursts. Retry only the read, within the original deadline.
        let remaining = command_time_left(
            cmd.ts_init,
            get_atomic_clock_realtime().get_time_ns(),
            self.max_age,
        )?;
        let (owner, (balance, event)) = tokio::time::timeout(remaining, async {
            loop {
                owner = self.health.after_private_writes(owner).await?;
                if self.health.cash_read_pending(self.financial_source)? {
                    continue;
                }
                anyhow::ensure!(
                    owner.journal().pending() == pending,
                    "cash replacement group changed before reconciliation"
                );
                self.financial_source.verify_membership(owner.journal())?;
                owner.journal().verify_working_limits(&pending)?;
                let refreshed = owner
                    .refresh_active_cash(
                        &self.instruments,
                        self.financial_source,
                        &positions,
                        &group.native,
                        self.max_age,
                        self.pages,
                    )
                    .await?;
                anyhow::ensure!(
                    owner.journal().pending() == pending,
                    "cash replacement group changed"
                );
                owner.journal().verify_working_limits(&pending)?;

                if !self.health.cash_read_pending(self.financial_source)? {
                    return Ok::<_, anyhow::Error>((owner, refreshed));
                }
            }
        })
        .await
        .context("cash refresh exceeded replacement deadline")??;

        if let Some(event) = event {
            self.sender
                .send(ExecutionEvent::Account(event))
                .map_err(|_| anyhow::anyhow!("account receiver closed"))?;
        }
        let cut = CashCut::capture(owner.journal(), balance);
        *self
            .cash
            .lock()
            .map_err(|_| anyhow::anyhow!("cash cut lock poisoned"))? = Some(cut.clone());
        self.sync.await_amendment(*update, cut).map(Some)
    }
}

fn verify_member(cmd: &ModifyOrder, order: &OrderAny) -> anyhow::Result<()> {
    let quantity = cmd.quantity.unwrap_or(order.quantity());
    let shrinking = quantity < order.quantity();
    anyhow::ensure!(
        order.client_order_id() == cmd.client_order_id
            && order.instrument_id() == cmd.instrument_id
            && order.strategy_id() == cmd.strategy_id
            && order.trader_id() == cmd.trader_id
            && cmd.venue_order_id.is_some()
            && order.venue_order_id() == cmd.venue_order_id
            && order.has_only_pending_command(OrderStatus::PendingUpdate, cmd.command_id)
            && order.filled_qty().is_zero()
            && !order.is_reduce_only()
            && order.exec_algorithm_id().is_none()
            && recovery::independent_day_limit(order)
            && !quantity.is_zero()
            && quantity <= order.quantity()
            && order.order_list_id() == order.init_event().order_list_id
            && (shrinking || (cmd.price.is_some() && cmd.price != order.price())),
        "cash batch requires independent price changes or quantity reductions"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use nautilus_model::{events::OrderPendingUpdate, identifiers::OrderListId};

    use super::*;
    use crate::recovery::tests::{working_journal, working_pair_on};

    #[rstest::rstest]
    fn timed_out_increase_blocks_replacements_until_venue_rejection() {
        use nautilus_model::events::OrderModifyRejected;

        let dir = tempfile::tempdir().unwrap();
        let mut journal = working_journal(&dir.path().join("timeout.jsonl"), false);
        let mut pair = working_pair_on(&mut journal, true, true);
        let order = &mut pair.snapshots[0].1;
        let account = order.account_id().unwrap();
        let command = UUID4::new();
        let mut marker = OrderPendingUpdate::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            Some(account),
            UUID4::new(),
            14.into(),
            14.into(),
            false,
            order.venue_order_id(),
            Some(Quantity::from(30)),
        );
        marker.causation_id = Some(command);
        order.apply(OrderEventAny::PendingUpdate(marker)).unwrap();

        for (reason, reconciliation, ts) in
            [("INFLIGHT_TIMEOUT", true, 15_u64), ("REJECTED", false, 16)]
        {
            let mut reject = OrderModifyRejected::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                reason.into(),
                UUID4::new(),
                ts.into(),
                ts.into(),
                reconciliation,
                order.venue_order_id(),
                Some(account),
            );
            reject.causation_id = Some(command);
            order.apply(OrderEventAny::ModifyRejected(reject)).unwrap();
            assert_eq!(order.status(), OrderStatus::Accepted);
            assert!(!order.has_pending_update_command());
            assert_eq!(order.has_pending_quantity_upsizes(), reconciliation);
            let mut cache = Cache::default();
            cache
                .add_order(order.clone(), None, Some(ClientId::from("TBANK")), false)
                .unwrap();
            let other = AccountId::from("TBANK_SANDBOX-other");
            validate_modify_inventory(&cache, other, &[]).unwrap();
            let result = validate_modify_inventory(&cache, account, &[]);

            if reconciliation {
                let err = result.unwrap_err();
                assert!(err.to_string().contains("unresolved quantity increase"));
            } else {
                result.unwrap();
            }
        }
    }

    #[rstest::rstest]
    fn cash_batch_checks_pending_prices_and_standalone_reductions() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = working_journal(&dir.path().join("batch.jsonl"), false);
        let mut pair = working_pair_on(&mut journal, true, true);
        let client = Some(ClientId::from("TBANK"));
        let mut commands = Vec::new();

        for (_, order) in &mut pair.snapshots {
            let cmd = ModifyOrder::new(
                order.trader_id(),
                client,
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                order.venue_order_id(),
                None,
                Some(Price::from("100.00")),
                None,
                UUID4::new(),
                14.into(),
                None,
                None,
            );
            assert!(verify_member(&cmd, order).is_err());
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
            verify_member(&cmd, order).unwrap();
            let mut invalid = cmd.clone();
            invalid.quantity = Some(Quantity::from(30));
            assert!(verify_member(&invalid, order).is_err());
            invalid.quantity = Some(Quantity::from(0));
            assert!(verify_member(&invalid, order).is_err());
            let mut shrink = cmd.clone();
            shrink.quantity = Some(Quantity::from(10));
            verify_member(&shrink, order).unwrap();
            shrink.price = None;
            verify_member(&shrink, order).unwrap();
            let mut linked = order.clone();
            linked.set_order_list_id(OrderListId::from("GROUP"));
            verify_member(&shrink, &linked).unwrap();
            verify_member(&cmd, &linked).unwrap();
            let id = journal.request_for_client(cmd.client_order_id).unwrap();
            assert!(!recovery::retained_day_limit(&journal, id, &linked));
            invalid = cmd.clone();
            invalid.price = order.price();
            assert!(verify_member(&invalid, order).is_err());
            invalid = cmd.clone();
            invalid.command_id = UUID4::new();
            assert!(verify_member(&invalid, order).is_err());
            commands.push(cmd);
        }
        let account = pair.snapshots[0].1.account_id().unwrap();
        let mut cache = Cache::default();
        for (_, order) in &pair.snapshots {
            cache.add_order(order.clone(), None, client, false).unwrap();
        }
        validate_modify_inventory(&cache, account, &commands).unwrap();
        assert!(validate_modify_inventory(&cache, account, &commands[..1]).is_err());
        let mut unrelated = commands.clone();
        unrelated[0].command_id = UUID4::new();
        assert!(validate_modify_inventory(&cache, account, &unrelated).is_err());
        let first = &commands[0];
        let mut batch = BatchModifyOrders::new(
            first.trader_id,
            client,
            first.strategy_id,
            first.instrument_id,
            commands.clone(),
            UUID4::new(),
            first.ts_init,
            None,
            None,
        );
        validate_modify_batch(&batch).unwrap();
        let mut mixed = batch.clone();
        mixed.modifies[0].price = None;
        assert!(validate_modify_batch(&mixed).is_err());
        mixed.modifies[0].quantity = Some(Quantity::from(10));
        validate_modify_batch(&mixed).unwrap();
        mixed.modifies[0].trigger_price = Some(Price::from("100.00"));
        assert!(validate_modify_batch(&mixed).is_err());
        batch.modifies[1].client_order_id = first.client_order_id;
        assert!(validate_modify_batch(&batch).is_err());
        batch.modifies[1] = commands[1].clone();
        batch.modifies[1].command_id = first.command_id;
        assert!(validate_modify_batch(&batch).is_err());
    }
}

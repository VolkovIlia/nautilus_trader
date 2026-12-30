//! Cash orders and independent DAY limits use the same admission and reconciliation path.

use super::*;
use crate::{
    automatic_recovery::SubmissionSnapshot,
    bracket::CashAdmission,
    execution::{CashReference, CashSubmissionRisk, SubmissionRisk},
    order_list::{ListAdmission, ListStop, prepare_within_budget, until_cancel},
    orders::{command_time_left, submission_time},
    private_supervisor::PrivateHealth,
    production_risk::AdmissionDenied,
};

impl TBankReconciliationClient {
    pub(super) fn dispatch_cash(
        &self,
        mut commands: Vec<SubmitOrder>,
        list: bool,
    ) -> anyhow::Result<()> {
        let cmd = commands.first_mut().context("empty cash submission")?;
        self.ready()?;
        anyhow::ensure!(
            self.production_order_scope
                .as_ref()
                .is_none_or(|scope| scope.contains(&cmd.instrument_id)),
            "production order falls outside the configured instrument scope"
        );
        let mode = self
            .sandbox
            .as_ref()
            .context("read-only reconciliation mode")?;
        anyhow::ensure!(
            cmd.trader_id == mode.trader && cmd.client_id.is_none_or(|id| id == self.id),
            "sandbox command routing mismatch"
        );
        anyhow::ensure!(
            self.startup_verified.load(Ordering::Acquire)
                && self.private_health.borrow().is_healthy(),
            "sandbox startup or private stream generation unavailable"
        );
        anyhow::ensure!(self.tasks.is_empty(), "sandbox command already in progress");
        let health = self.private_health.borrow().clone();
        let financial_source = self.private_health.borrow().financial_source()?;
        let action = WorkingAction::Submit {
            instrument: cmd.instrument_id,
            strategy: cmd.strategy_id,
            side: cmd.order_init.order_side,
        };
        let bracket_entry = cmd.order_init.contingency_type == Some(ContingencyType::Oto);
        // Position routing and reduce-only flags can be normalized for the
        // broker. Match cancellation against the original native command.
        let original = (!list && !bracket_entry).then(|| Arc::new(cmd.clone()));
        let (
            local_positions,
            prior_orders,
            local_cash,
            fee_evidence,
            admission,
            working,
            command_at,
        ) = {
            let owner = self
                .owner()?
                .try_lock()
                .context("another reconciliation in progress")?;
            let cache = mode.cache.try_borrow()?;
            self.interrupted_releases
                .try_borrow()?
                .require_clear(&cache, self.account)?;
            let native = cache
                .account(&self.account)
                .context("native account not initialized")?;
            let local_cash = crate::recovery::reported_rub_balance(&native)?;
            let order = cache.try_order_owned(&cmd.client_order_id)?;
            anyhow::ensure!(
                matches!(
                    order.status(),
                    OrderStatus::Initialized | OrderStatus::Released
                ) && cache.client_id(&cmd.client_order_id) == Some(&self.id)
                    && order.trader_id() == cmd.trader_id
                    && order.strategy_id() == cmd.strategy_id
                    && order.instrument_id() == cmd.instrument_id
                    && order.account_id().is_none_or(|id| id == self.account)
                    && order.order_type() == cmd.order_init.order_type
                    && order.order_side() == cmd.order_init.order_side
                    && order.quantity() == cmd.order_init.quantity
                    && order.price() == cmd.order_init.price
                    && order.time_in_force() == cmd.order_init.time_in_force
                    && !order.is_post_only()
                    && order.is_reduce_only() == cmd.order_init.reduce_only
                    && !order.is_quote_quantity(),
                "native cached order differs from command"
            );

            let admission = if list {
                crate::order_list::check_leg(&cache, self.id, cmd)?;
                CashAdmission::list_member()
            } else {
                crate::bracket::resolve_cash_order(
                    cmd,
                    &order,
                    &cache,
                    self.id,
                    self.account,
                    owner.environment(),
                    owner.journal(),
                )?
            };
            let positions = crate::recovery::sandbox_position_quantities(
                owner.journal(),
                &cache,
                self.account,
                mode.trader,
            )?;
            let prior_orders = crate::recovery::capture_retained_orders(
                owner.journal(),
                &cache,
                self.account,
                mode.trader,
                self.id,
                Some(cmd.client_order_id),
            )?;
            financial_source.verify_membership(owner.journal())?;
            let fee_evidence =
                crate::recovery::RecoveryFeeEvidence::capture(&cache, self.account, &prior_orders)?;
            let working = fee_evidence.working_limits(
                &owner,
                self.account,
                mode.trader,
                &prior_orders,
                &self.instruments,
                action,
            )?;

            if working.is_empty() {
                crate::recovery::verify_reported_cash_account(&native)?;
            } else {
                anyhow::ensure!(
                    admission.release_id.is_none()
                        && (list || crate::recovery::standalone_day_limit(&order)),
                    "additional cash orders must be standalone DAY limits"
                );
                anyhow::ensure!(
                    admission.reduction.is_none()
                        || prior_orders
                            .iter()
                            .all(|(id, peer)| peer.instrument_id() != cmd.instrument_id
                                || !working.contains(&id.to_string())),
                    "targeted reduction requires exclusive use of the instrument"
                );
                anyhow::ensure!(
                    self.recovery_cash_cut
                        .lock()
                        .map_err(|_| anyhow::anyhow!("cash cut lock poisoned"))?
                        .as_ref()
                        .is_some_and(|cut| cut.current(owner.journal(), &local_cash)),
                    "working order cash has not reached native account"
                );
            }
            let command_at = submission_time(cmd, &order, admission.release_id)?;
            (
                positions,
                prior_orders,
                local_cash,
                fee_evidence,
                admission,
                working,
                command_at,
            )
        };
        let trader = mode.trader;
        let instrument_index = self
            .instruments
            .iter()
            .position(|v| v.manifest.mapping.instrument == cmd.instrument_id)
            .context("missing sandbox instrument manifest")?;
        let instruments = self.instruments.clone();
        let book = Arc::clone(&mode.book);
        let max_age = mode.max_age_ns;
        let account = self.account;
        let source_client = self.id;
        let pages = self.max_pages;
        let inner = Arc::clone(self.owner()?);
        let sender = try_get_exec_event_sender().context("execution event sender unavailable")?;

        if !list && !bracket_entry && admission.release_id.is_none() {
            inner.try_lock()?.journal().retain_admission(
                &*mode.cache.try_borrow()?,
                self.id,
                cmd,
                &instruments[instrument_index],
            )?;
        }

        if list {
            let owner = inner.try_lock()?;
            let cache = mode.cache.try_borrow()?;

            if commands.iter().any(|leg| {
                leg.instrument_id != instruments[instrument_index].manifest.mapping.instrument
            }) {
                owner.journal().retain_cash_list(
                    &cache,
                    self.id,
                    &commands,
                    &instruments,
                    owner.mixed_cash_policy(),
                )?;
            } else {
                owner.journal().retain_list_admission(
                    &cache,
                    self.id,
                    &commands,
                    &instruments[instrument_index],
                )?;
            }
        }
        let cancel = self.tasks.cancellation_token();
        let commands: Vec<_> = commands.into_iter().map(Arc::new).collect();
        *self.submissions.borrow_mut() = commands.iter().map(Arc::downgrade).collect();
        let sync = self.list_sync.clone();
        let initial = SubmissionSnapshot {
            positions: local_positions,
            prior_orders,
            local_cash,
            fee_evidence,
            working,
        };
        let batch = CashBatch {
            active: if list {
                Some(self.active_list.register(&commands)?)
            } else if let Some(original) = original.filter(|_| admission.release_id.is_none()) {
                Some(self.active_list.register(&[original])?)
            } else {
                None
            },
            list,
            command_age: crate::order_list::submission_age(list, max_age, self.list_age_ns),
            command_at,
            inner,
            sync,
            sender,
            health,
            financial_source,
            trader,
            account,
            source_client,
            instruments,
            book,
            max_age,
            pages,
            bracket_entry,
        };

        self.tasks.spawn(async move {
            tokio::select! {
                biased;
                () = cancel.cancelled() => (),
                () = Box::pin(batch.run(commands, initial, admission)) => (),
            }
        })?;
        Ok(())
    }
}

struct CashBatch {
    active: Option<Arc<ListAdmission>>,
    command_age: u64,
    command_at: UnixNanos,
    list: bool,
    inner: Arc<tokio::sync::Mutex<SandboxOrderClient>>,
    sync: CashListSync,
    sender: EventSender<ExecutionEvent>,
    health: PrivateHealth,
    financial_source: FinancialSource,
    trader: TraderId,
    account: AccountId,
    source_client: ClientId,
    instruments: Vec<VerifiedInstrument>,
    book: Arc<TermsBook>,
    max_age: u64,
    pages: usize,
    bracket_entry: bool,
}

impl CashBatch {
    async fn run(
        &self,
        commands: Vec<Arc<SubmitOrder>>,
        initial: SubmissionSnapshot,
        admission: CashAdmission,
    ) {
        let mut first = Some((initial, admission));

        for (index, cmd) in commands.iter().enumerate() {
            let remaining = &commands[index..];
            let (snapshot, admission) = if let Some(first) = first.take() {
                first
            } else {
                let now = get_atomic_clock_realtime().get_time_ns();
                let next = async {
                    let wait = command_time_left(cmd.ts_init, now, self.command_age)?;
                    self.sync.next(&commands[index - 1], cmd, wait).await
                };

                match until_cancel(self.active.as_deref(), next).await {
                    Ok(next) => (next, CashAdmission::list_member()),
                    Err(e) => {
                        deny(
                            remaining,
                            &self.sender,
                            ListStop::classify(&e, ListStop::Sync),
                        );
                        return;
                    }
                }
            };
            let mut owner = self.inner.lock().await;

            if let Err(e) = self
                .dispatch(&mut owner, remaining, snapshot, admission, index == 0)
                .await
            {
                if self.list {
                    // A request already in the journal can have reached the venue.
                    let skip = usize::from(
                        !owner.journal().proves_not_dispatched(cmd.command_id)
                            || owner
                                .journal()
                                .request_for_client(cmd.client_order_id)
                                .is_some(),
                    );
                    let reason = if skip == 0 {
                        ListStop::classify(&e, ListStop::Admission)
                    } else {
                        ListStop::Recovery
                    };
                    deny(&remaining[skip..], &self.sender, reason);
                }
                log::warn!("T-Bank submission or reconciliation stopped");
                return;
            }
        }
    }

    async fn dispatch(
        &self,
        owner: &mut SandboxOrderClient,
        remaining: &[Arc<SubmitOrder>],
        snapshot: SubmissionSnapshot,
        admission: CashAdmission,
        head: bool,
    ) -> anyhow::Result<()> {
        let cmd = &remaining[0];
        let instruments = &self.instruments;
        let verified = instruments
            .iter()
            .find(|item| item.manifest.mapping.instrument == cmd.instrument_id)
            .context("cash command outside verified inventory")?;
        let book = &self.book;
        let SubmissionSnapshot {
            positions: local_positions,
            prior_orders,
            local_cash,
            fee_evidence,
            working,
        } = snapshot;
        let action = WorkingAction::Submit {
            instrument: cmd.instrument_id,
            strategy: cmd.strategy_id,
            side: cmd.order_init.order_side,
        };

        // Never deny a retained submission based on a later local check.
        anyhow::ensure!(
            owner
                .journal()
                .request_for_client(cmd.client_order_id)
                .is_none(),
            "retained order requires recovery"
        );
        let prepared = Box::pin(async {
            command_time_left(
                self.command_at,
                get_atomic_clock_realtime().get_time_ns(),
                self.command_age,
            )?;
            anyhow::ensure!(
                self.health.is_current(self.financial_source),
                "private stream generation unavailable"
            );
            self.financial_source.verify_membership(owner.journal())?;
            let check_working = |owner: &SandboxOrderClient| -> anyhow::Result<()> {
                anyhow::ensure!(
                    fee_evidence.working_limits(
                        owner,
                        self.account,
                        self.trader,
                        &prior_orders,
                        instruments,
                        action
                    )? == working,
                    "working inventory changed"
                );
                Ok(())
            };
            check_working(owner)?;

            for leg in &remaining[1..] {
                if leg.instrument_id != cmd.instrument_id {
                    let peers = fee_evidence.working_limits(
                        owner,
                        self.account,
                        self.trader,
                        &prior_orders,
                        instruments,
                        WorkingAction::Submit {
                            instrument: leg.instrument_id,
                            strategy: leg.strategy_id,
                            side: leg.order_init.order_side,
                        },
                    )?;
                    anyhow::ensure!(peers == working, "working list inventory changed");
                }
            }
            owner.verify_no_stops().await?;
            let mut budget = None;
            let prepare = async {
                if self.list {
                    let (order, reserve) = owner
                        .prepare_cash_limits(remaining, instruments, book, self.max_age, &working)
                        .await?;
                    budget = Some(reserve);
                    Ok::<_, anyhow::Error>(order)
                } else {
                    owner
                        .prepare_cash_command(
                            cmd,
                            self.command_at,
                            CashReference::Retained(verified),
                            book,
                            self.max_age,
                            &working,
                        )
                        .await
                }
            };
            let (order, after, estimate) = if working.is_empty() {
                let before = owner.account_observation(instruments).await?;
                let left = owner.withdrawal_observation().await?;
                let order = prepare.await?;
                let after = owner.account_observation(instruments).await?;
                let right = owner.withdrawal_observation().await?;
                anyhow::ensure!(
                    owner.active_requests().await?.is_empty(),
                    "broker active inventory changed"
                );
                owner.verify_no_stops().await?;
                let now = get_atomic_clock_realtime().get_time_ns();
                let broker_cash = crate::accounts::unencumbered_cash_balance(
                    &before,
                    &left,
                    &after,
                    &right,
                    now,
                    self.max_age,
                )?;
                anyhow::ensure!(
                    local_cash == broker_cash,
                    "native and broker cash balances disagree"
                );
                let estimate = if self.list {
                    None
                } else {
                    owner
                        .verify_production_buy_cost(&order, broker_cash.free)
                        .await?
                };
                self.financial_source
                    .verify_inventory(owner.journal(), &after, false)?;
                (order, after, estimate)
            } else {
                let order = prepare.await?;
                let estimate = if self.list {
                    None
                } else {
                    owner
                        .verify_working_buy_cost(&order, local_cash.free)
                        .await?
                };
                let after = owner
                    .verify_active_recovery_inventory(
                        instruments,
                        self.financial_source,
                        self.max_age,
                    )
                    .await?;
                check_working(owner)?;
                crate::execution::verify_working_wallet(&order, &after, local_cash)?;
                (order, after, estimate)
            };
            after.verify_positions(&local_positions)?;
            if let Some(budget) = &budget {
                budget.verify_inventory(&order, local_cash.free, &after)?;
            }
            owner
                .verify_cash_session(
                    &verified.manifest.mapping,
                    &order,
                    self.list || self.bracket_entry || admission.release_id.is_some(),
                )
                .await?;
            let slot = owner
                .reserve_dispatch(
                    &order,
                    self.max_age,
                    Some(book),
                    Some((self.command_at, self.command_age)),
                )
                .await?;
            anyhow::ensure!(
                self.health.is_current(self.financial_source),
                "private stream generation lost during admission"
            );
            let at = get_atomic_clock_realtime().get_time_ns();
            command_time_left(self.command_at, at, self.command_age)?;
            after
                .positions_window
                .validate(at, self.max_age, self.max_age)?;
            after
                .portfolio_window
                .validate(at, self.max_age, self.max_age)?;
            Ok::<_, anyhow::Error>((order, after, estimate, budget, at, slot))
        });
        let prepared = prepare_within_budget(
            self.list.then_some(self.command_at),
            get_atomic_clock_realtime().get_time_ns(),
            self.command_age,
            prepared,
        );
        let prepared = crate::order_list::admit(self.active.as_deref(), cmd, prepared).await;
        let (mut order, after, estimate, budget, at, slot) = match prepared {
            Ok(order) => order,
            Err(e) if self.list => return Err(e),
            Err(e) => {
                let at = get_atomic_clock_realtime().get_time_ns();
                let event = match ListStop::classify(&e, ListStop::Admission) {
                    ListStop::Interrupted => ListStop::Interrupted.denial(cmd, at),
                    _ => OrderDenied::new(
                        cmd.trader_id,
                        cmd.strategy_id,
                        cmd.instrument_id,
                        cmd.client_order_id,
                        "VALIDATION_FAILED: T-Bank admission refused".into(),
                        UUID4::new(),
                        at,
                        at,
                        None,
                    ),
                };
                self.sender
                    .send(ExecutionEvent::Order(OrderEventAny::Denied(event)))
                    .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
                return Err(e);
            }
        };
        let id = order.request_id();

        if self.list && head {
            crate::order_list::retain_tail(&mut order, &remaining[1..]);
        }
        let event = admission.submission_event(&mut order, cmd, self.account, at);
        let result = owner
            .submit_after_admission(
                order,
                self.max_age,
                Some(slot),
                Some(SubmissionRisk::Cash(CashSubmissionRisk {
                    strategy: cmd.strategy_id,
                    snapshot: &after,
                    purchase: estimate.as_ref(),
                    list: budget.as_ref(),
                })),
                || {
                    anyhow::ensure!(
                        self.health.is_current(self.financial_source),
                        "private stream generation lost before RPC"
                    );
                    self.sender
                        .send(ExecutionEvent::Order(OrderEventAny::Submitted(event)))
                        .map_err(|_| anyhow::anyhow!("execution receiver closed"))
                },
            )
            .await;

        if let Err(e) = result {
            if !self.list
                && let Some(reason) = e.downcast_ref::<AdmissionDenied>()
            {
                let at = get_atomic_clock_realtime().get_time_ns();
                let event = OrderDenied::new(
                    cmd.trader_id,
                    cmd.strategy_id,
                    cmd.instrument_id,
                    cmd.client_order_id,
                    format!("VALIDATION_FAILED: {reason}").into(),
                    UUID4::new(),
                    at,
                    at,
                    None,
                );
                self.sender
                    .send(ExecutionEvent::Order(OrderEventAny::Denied(event)))
                    .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
            }
            return Err(e);
        }
        let obs = owner.recover(id).await?;
        let retained = owner
            .journal()
            .order(id)
            .context("missing admitted order")?;
        let report = crate::reports::order_report(self.account, retained, &obs)?;

        if obs.lots_executed > 0 && !obs.status.is_terminal() {
            let facts = owner.active_spot_facts(id, verified, self.pages).await?;
            return publish_partial(
                report,
                ExecutionFactBatch {
                    client_id: self.source_client,
                    facts,
                },
                true,
                &self.sender,
            );
        }
        let fills = CashFillRecovery {
            client_id: self.source_client,
            sender: &self.sender,
            health: &self.health,
            source: Some(self.financial_source),
            cached: None,
        }
        .reconcile(owner, &obs, &report, verified, self.pages)
        .await?;

        if obs.lots_executed > 0 {
            publish_execution_facts(owner, id, verified, self.source_client, &self.sender)?;
        }
        self.sender
            .send(ExecutionEvent::Report(ExecutionReport::OrderWithFills(
                Box::new(report),
                fills,
            )))
            .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
        Ok::<(), anyhow::Error>(())
    }
}

fn deny(commands: &[Arc<SubmitOrder>], sender: &EventSender<ExecutionEvent>, reason: ListStop) {
    for command in commands {
        let event = reason.denial(command, get_atomic_clock_realtime().get_time_ns());

        if sender
            .send(ExecutionEvent::Order(OrderEventAny::Denied(event)))
            .is_err()
        {
            log::error!("cash list denial receiver closed");
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_common::{cache::Cache, clock::VirtualClock};
    use nautilus_execution::engine::ExecutionEngine;
    use nautilus_model::identifiers::{OrderListId, VenueOrderId};

    use super::*;
    use crate::{
        orders::{BrokerOrderObservation, BrokerOrderStatus, PreparedOrder, tests::fixture},
        recovery::{self, RecoveryFeeEvidence},
        tbank::Environment,
    };

    #[rstest::rstest]
    fn standalone_cash_admission_recovers_only_the_original_route(
        #[values(
            InstrumentFamily::Share,
            InstrumentFamily::Fund,
            InstrumentFamily::Bond
        )]
        family: InstrumentFamily,
        #[values(false, true)] production: bool,
        #[values(false, true)] reduction: bool,
        #[values("original", "price", "position")] change: &str,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            identifiers::PositionId,
            orders::OrderTestBuilder,
        };

        let (mut verified, terms) = if family == InstrumentFamily::Bond {
            crate::orders::tests::bond_fixture()
        } else {
            fixture()
        };
        verified.manifest.family = family;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        let journal = recovery::tests::working_journal(&path, production);
        let client = ClientId::from("TBANK");
        let id = ClientOrderId::from("admission");
        let target = reduction.then(|| PositionId::from("TARGET"));
        let init = UUID4::new();
        let build = |price| {
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(terms.instrument)
                .client_order_id(id)
                .init_id(init)
                .side(if reduction {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                })
                .time_in_force(TimeInForce::Day)
                .quantity(Quantity::from(20))
                .price(Price::from(price))
                .reduce_only(reduction)
                .build()
        };
        let order = build("100.00");
        let trader = order.trader_id();
        let mut cmd = SubmitOrder::from_order(
            &order,
            trader,
            Some(client),
            target,
            UUID4::new(),
            11.into(),
        );
        let mut cache = Cache::default();
        cache.add_order(order, target, Some(client), true).unwrap();
        cmd.position_id = None;
        cmd.order_init.reduce_only = false;
        journal
            .retain_admission(&cache, client, &cmd, &verified)
            .unwrap();
        assert!(
            journal
                .retain_admission(&cache, client, &cmd, &verified)
                .is_err()
        );
        assert!(journal.requests().is_empty());
        drop(journal);

        let order = build(if change == "price" {
            "100.05"
        } else {
            "100.00"
        });
        let route = if change == "position" {
            Some(PositionId::from("OTHER"))
        } else {
            target
        };
        let mut cache = Cache::default();
        cache.add_order(order, route, Some(client), true).unwrap();
        let cache = Rc::new(RefCell::new(cache));
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified],
            },
            terms: vec![terms],
            max_age_ns: 100,
        };
        let owner = recovery::tests::reopen_working(&path, production, cmd.strategy_id, 1);
        let adapter = TBankReconciliationClient::from_owner(client, &config.reconciliation, owner)
            .unwrap()
            .with_sandbox(
                &config,
                trader,
                CacheView::new(cache.clone()),
                clock.clone(),
            )
            .unwrap();
        let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
        engine.register_client(Box::new(adapter)).unwrap();

        for _ in 0..2 {
            let result = engine.recover_retained_order_terminal(client, &[]);
            assert_eq!(result.is_ok(), change == "original", "{result:?}");
            let order = cache.borrow().try_order_owned(&id).unwrap();
            if change == "original" {
                assert_eq!(order.status(), OrderStatus::Denied);
                assert_eq!(order.events_ref().len(), 2);
                let OrderEventAny::Denied(event) = order.events_ref()[1] else {
                    panic!("expected local denial");
                };
                assert_eq!(event.causation_id, Some(init));
            } else {
                assert_eq!(order.status(), OrderStatus::Initialized);
                assert_eq!(order.events_ref().len(), 1);
            }
        }
    }

    #[rstest::rstest]
    fn standalone_admission_matches_original_native_economics(
        #[values(false, true)] production: bool,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            orders::OrderTestBuilder,
        };

        let (item, terms) = fixture();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("intent.jsonl");
        let journal = recovery::tests::working_journal(&path, production);
        let client = ClientId::from("TBANK");
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(OrderSide::Buy)
            .time_in_force(TimeInForce::Day)
            .quantity(Quantity::from(20))
            .price(Price::from("100.00"))
            .build();
        let cmd = SubmitOrder::from_order(
            &order,
            order.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            11.into(),
        );
        let mut cache = Cache::default();
        cache.add_order(order, None, Some(client), true).unwrap();
        journal
            .retain_admission(&cache, client, &cmd, &item)
            .unwrap();

        drop(journal);
        let before = std::fs::read(&path).unwrap();
        let mut journal =
            OrderJournal::reopen_scoped(&path, "account", production.then_some(terms.instrument))
                .unwrap();
        let receipts = journal.undispatched_queue().unwrap();
        let [receipt] = receipts.as_slice() else {
            panic!("expected a standalone receipt");
        };

        for change in ["uid", "position", "terms", "lot", "tick"] {
            let mut changed = item.clone();
            let mut revised = terms.clone();

            match change {
                "uid" => changed.manifest.mapping.uid.push('2'),
                "position" => changed.manifest.position_uid.push('2'),
                "terms" => {
                    changed.terms_id.push('2');
                    revised.id.clone_from(&changed.terms_id);
                }
                "lot" => {
                    changed.manifest.mapping.lot_size = 5;
                    revised.money.lot_size = Decimal::from(5);
                }
                _ => {
                    changed.min_price_increment *= Decimal::TWO;
                    revised.money.price_increment = changed.min_price_increment;
                }
            }
            assert!(
                receipt
                    .verify_native(
                        &cache,
                        client,
                        cmd.trader_id,
                        std::slice::from_ref(&changed)
                    )
                    .is_err()
            );
            let mut intent =
                PreparedOrder::from_command("account", &cmd, &changed, &revised, 11.into(), 5)
                    .unwrap();
            intent.initial_submission_event(
                &cmd,
                recovery::tests::working_account(production),
                None,
                12.into(),
            );
            assert!(journal.admit_submit(intent).is_err());
            assert!(journal.requests().is_empty());
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }

        for (price, quantity) in [("100.05", 20), ("100.00", 10), ("100.00", 20)] {
            let mut wire = cmd.clone();
            wire.order_init.price = Some(Price::from(price));
            wire.order_init.quantity = Quantity::from(quantity);
            let mut intent =
                PreparedOrder::from_command("account", &wire, &item, &terms, 11.into(), 5).unwrap();
            intent.initial_submission_event(
                &wire,
                recovery::tests::working_account(production),
                None,
                12.into(),
            );

            if price == "100.00" && quantity == 20 {
                journal.admit_submit(intent).unwrap();
            } else {
                assert!(journal.admit_submit(intent).is_err());
                assert!(journal.requests().is_empty());
                assert_eq!(journal.undispatched_queue().unwrap().len(), 1);
            }
        }
        drop(journal);
        let reopened =
            OrderJournal::reopen_scoped(&path, "account", production.then_some(terms.instrument))
                .unwrap();
        assert!(reopened.undispatched_queue().unwrap().is_empty());
        assert_eq!(reopened.pending(), vec![cmd.command_id]);
    }

    #[rstest::rstest]
    fn list_admission_recovery_preflights_every_member(
        #[values(false, true)] production: bool,
        #[values(InstrumentFamily::Share, InstrumentFamily::Fund)] family: InstrumentFamily,
        #[values(
            "complete",
            "events",
            "missing",
            "changed",
            "extra",
            "uid",
            "position_uid"
        )]
        scenario: &str,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            orders::OrderTestBuilder,
        };

        let (mut verified, terms) = fixture();
        verified.manifest.family = family;
        let client = ClientId::from("TBANK");
        let (original, cmd) = crate::order_list::tests::cash_pair(client, terms.instrument);
        let legs = crate::order_list::list_commands(
            &original,
            Environment::Sandbox,
            client,
            cmd.trader_id,
            terms.instrument,
            &cmd,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("list.jsonl");
        let journal = recovery::tests::working_journal(&path, production);
        let mut reversed = legs.clone();
        reversed.reverse();
        for invalid in [&legs[..1], reversed.as_slice()] {
            assert!(
                journal
                    .retain_list_admission(&original, client, invalid, &verified)
                    .is_err()
            );
        }
        let mut mixed = legs.clone();
        mixed[1].causation_id = Some(UUID4::new());
        assert!(
            journal
                .retain_list_admission(&original, client, &mixed, &verified)
                .is_err()
        );
        assert!(!journal.has_pending_list_members().unwrap());
        journal
            .retain_list_admission(&original, client, &legs, &verified)
            .unwrap();
        assert!(
            journal
                .retain_list_admission(&original, client, &legs, &verified)
                .is_err()
        );
        assert!(journal.requests().is_empty());
        assert!(journal.undispatched_queue().unwrap().is_empty());
        drop(journal);

        let mut cache = Cache::default();

        for (index, leg) in legs.iter().enumerate() {
            if index == 1 && scenario == "missing" {
                continue;
            }
            let order = if index == 1 && scenario == "changed" {
                OrderTestBuilder::new(OrderType::Limit)
                    .instrument_id(terms.instrument)
                    .trader_id(leg.trader_id)
                    .client_order_id(leg.client_order_id)
                    .init_id(leg.order_init.event_id)
                    .order_list_id(cmd.order_list.id)
                    .side(OrderSide::Buy)
                    .time_in_force(TimeInForce::Day)
                    .quantity(Quantity::from(20))
                    .price(Price::from("100.30"))
                    .build()
            } else {
                original.try_order_owned(&leg.client_order_id).unwrap()
            };
            cache.add_order(order, None, Some(client), true).unwrap();
        }

        if scenario == "uid" {
            verified.manifest.mapping.uid.push('2');
        }

        if scenario == "position_uid" {
            verified.manifest.position_uid.push('2');
        }

        if scenario == "complete" {
            cache.add_order_list(cmd.order_list.clone()).unwrap();
        }

        if scenario == "extra" {
            let extra = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(terms.instrument)
                .trader_id(cmd.trader_id)
                .client_order_id(ClientOrderId::from("extra"))
                .order_list_id(cmd.order_list.id)
                .side(OrderSide::Buy)
                .time_in_force(TimeInForce::Day)
                .quantity(Quantity::from(20))
                .price(Price::from("100.25"))
                .build();
            cache.add_order(extra, None, Some(client), true).unwrap();
        }
        let cache = Rc::new(RefCell::new(cache));
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified],
            },
            terms: vec![terms],
            max_age_ns: 100,
        };
        let owner =
            recovery::tests::reopen_with_limits(&path, production, cmd.strategy_id, 3, 3, 60);
        let adapter = TBankReconciliationClient::from_owner(client, &config.reconciliation, owner)
            .unwrap()
            .with_sandbox(
                &config,
                cmd.trader_id,
                CacheView::new(cache.clone()),
                clock.clone(),
            )
            .unwrap();
        let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
        engine.register_client(Box::new(adapter)).unwrap();
        let valid = matches!(scenario, "complete" | "events");

        for _ in 0..2 {
            let result = engine.recover_retained_order_terminal(client, &[]);
            assert_eq!(result.is_ok(), valid, "{result:?}");
            for order in cache.borrow().orders(None, None, None, None, None) {
                if valid {
                    assert_eq!(order.status(), OrderStatus::Denied);
                    assert_eq!(order.events_ref().len(), 2);
                    let OrderEventAny::Denied(event) = order.events_ref()[1] else {
                        panic!("expected local denial");
                    };
                    assert_eq!(event.causation_id, Some(order.init_id()));
                } else {
                    assert_eq!(order.status(), OrderStatus::Initialized);
                    assert_eq!(order.events_ref().len(), 1);
                }
            }
        }
    }

    #[rstest::rstest]
    fn mixed_cash_list_recovers_each_leg_after_restart(
        #[values(None, Some(1), Some(2))] production_cap: Option<usize>,
        #[values(0, 1, 2)] dispatched: usize,
        #[values(false, true)] events_only: bool,
        #[values(OrderSide::Buy, OrderSide::Sell)] second_side: OrderSide,
    ) {
        use nautilus_model::identifiers::InstrumentId;

        let (first, first_terms) = fixture();
        let (mut second, mut second_terms) = fixture();
        second_terms.instrument = InstrumentId::from("SECOND.MOEX");
        second_terms.id = "second-terms".into();
        second_terms.money.lot_size = rust_decimal::Decimal::from(5);
        second.terms_id = second_terms.id.clone();
        second.manifest.mapping.instrument = second_terms.instrument;
        second.manifest.mapping.lot_size = 5;
        second.manifest.mapping.uid = "second-uid".into();
        second.manifest.position_uid = "second-position".into();
        second.manifest.ticker = "SECOND".into();
        second.manifest.family = InstrumentFamily::Fund;
        let client = ClientId::from("TBANK");
        let live = production_cap.is_some();
        let account = recovery::tests::working_account(live);
        let (mut cache, cmd) = crate::order_list::tests::cash_members(
            client,
            [
                (first_terms.instrument, OrderSide::Buy),
                (second_terms.instrument, second_side),
            ],
        );
        assert!(
            crate::order_list::list_commands(
                &cache,
                Environment::Sandbox,
                client,
                cmd.trader_id,
                first_terms.instrument,
                &cmd
            )
            .is_err()
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        let mut journal = recovery::tests::working_journal(&path, live);

        if !live {
            recovery::tests::retain_cash_baseline(&mut journal);
        }
        drop(journal);
        let anchor = live.then_some(first_terms.instrument);
        let owner = if let Some(cap) = production_cap {
            use crate::production_risk::{CashExposureLimits, ProductionAdmissionRisk};
            let (mut profile, _, _) = crate::production_risk::tests::setup();
            profile.strategy_id = cmd.strategy_id;
            profile.limits.insert(
                second_terms.instrument,
                profile.limits[&first_terms.instrument].clone(),
            );
            let risk = ProductionAdmissionRisk {
                max_order_value_rub_nanos: None,
                profile,
                allow_order_lists: true,
                allow_mixed_cash_lists: true,
                allow_immediate_limits: false,
                exposure: Some(CashExposureLimits {
                    max_purchase_rub_nanos: 2_010_000_000_000,
                    max_gross_exposure_rub_nanos: 4_010_000_000_000,
                }),
                max_working_orders: 2,
                max_working_orders_per_instrument: cap,
            };
            crate::execution::SandboxOrderClient::reopen_production(
                &path,
                "account",
                "test-token".to_owned().into(),
                1,
                first_terms.instrument,
                Some(risk),
            )
            .unwrap()
        } else {
            recovery::tests::reopen_with_limits(&path, false, cmd.strategy_id, 3, 3, 60)
        };
        let legs =
            crate::order_list::cash_commands(&cache, &owner, client, cmd.trader_id, &cmd).unwrap();
        let items = vec![first, second];
        let terms = vec![first_terms, second_terms];
        let production =
            recovery::tests::working_journal(&dir.path().join("production.jsonl"), true);
        assert!(
            production
                .retain_cash_list(&cache, client, &legs, &items, None)
                .is_err()
        );

        for conflict in ["uid", "position", "family"] {
            let mut invalid = items.clone();
            match conflict {
                "uid" => invalid[1].manifest.mapping.uid = items[0].manifest.mapping.uid.clone(),
                "position" => {
                    invalid[1].manifest.position_uid = items[0].manifest.position_uid.clone();
                }
                _ => invalid[1].manifest.family = InstrumentFamily::Bond,
            }
            assert!(
                owner
                    .journal()
                    .retain_cash_list(&cache, client, &legs, &invalid, owner.mixed_cash_policy())
                    .is_err()
            );
        }
        owner
            .journal()
            .retain_cash_list(&cache, client, &legs, &items, owner.mixed_cash_policy())
            .unwrap();
        drop(owner);
        let mut journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        let legs: Vec<_> = legs.into_iter().map(Arc::new).collect();
        let mut reports = Vec::new();

        for (index, leg) in legs.iter().take(dispatched).enumerate() {
            let mut wire = leg.as_ref().clone();
            wire.order_init.order_list_id = None;
            let mut order = PreparedOrder::from_command(
                "account",
                &wire,
                &items[index],
                &terms[index],
                11.into(),
                5,
            )
            .unwrap();
            CashAdmission::list_member().submission_event(&mut order, leg, account, 12.into());

            if index == 0 {
                crate::order_list::retain_tail(&mut order, &legs[1..]);
            }
            let obs = BrokerOrderObservation {
                request_id: leg.command_id,
                venue_order_id: format!("V{index}"),
                status: BrokerOrderStatus::New,
                lots_requested: [2, 4][index],
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 14.into(),
                order_date: Some(13.into()),
            };
            reports.push(crate::reports::order_report(account, &order, &obs).unwrap());
            journal.admit_submit(order).unwrap();
            journal.observe(obs).unwrap();
        }
        drop(journal);

        if events_only {
            let original = std::mem::take(&mut cache);
            for leg in &legs {
                let order = original.try_order_owned(&leg.client_order_id).unwrap();
                cache.add_order(order, None, Some(client), true).unwrap();
            }
        }
        let cache = Rc::new(RefCell::new(cache));
        let mut clock = VirtualClock::new();
        clock.advance_time(15.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: items,
            },
            terms,
            max_age_ns: 100,
        };
        let owner = recovery::tests::reopen_with_limits(
            &path,
            live,
            cmd.strategy_id,
            3,
            production_cap.unwrap_or(3),
            60,
        );
        assert!(owner.mixed_cash_policy().is_none());
        let adapter = TBankReconciliationClient::from_owner(client, &config.reconciliation, owner)
            .unwrap()
            .with_sandbox(
                &config,
                cmd.trader_id,
                CacheView::new(cache.clone()),
                clock.clone(),
            )
            .unwrap();
        let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
        engine.register_client(Box::new(adapter)).unwrap();

        for _ in 0..2 {
            engine
                .recover_retained_order_acceptance(client, &reports, &[])
                .unwrap();
            engine
                .recover_retained_order_terminal(client, &reports)
                .unwrap();

            for (index, leg) in legs.iter().enumerate() {
                let order = cache
                    .borrow()
                    .try_order_owned(&leg.client_order_id)
                    .unwrap();
                assert_eq!(order.instrument_id(), leg.instrument_id);
                assert_eq!(order.order_side(), leg.order_init.order_side);
                if index < dispatched {
                    assert_eq!(order.status(), OrderStatus::Accepted);
                    assert_eq!(order.events_ref().len(), 3);
                } else {
                    assert_eq!(order.status(), OrderStatus::Denied);
                    assert_eq!(order.events_ref().len(), 2);
                }
            }
        }
    }

    #[rstest::rstest]
    fn cash_list_restores_only_dispatched_limits_after_restart(
        #[values(InstrumentFamily::Share, InstrumentFamily::Fund)] family: InstrumentFamily,
        #[values(1, 2)] dispatched: usize,
        #[values(false, true)] production: bool,
        #[values(None, Some(0), Some(1))] reduce_at: Option<usize>,
        #[values(false, true)] passive: bool,
        #[values(false, true)] passive_reduction: bool,
    ) {
        let (mut verified, terms) = fixture();
        verified.manifest.family = family;
        let client = ClientId::from("TBANK");
        let account = recovery::tests::working_account(production);
        let (cache, cmd) = crate::order_list::tests::cash_pair(client, terms.instrument);
        let trader = cmd.trader_id;
        let initialized: Vec<_> = cmd
            .order_inits
            .iter()
            .map(|init| cache.try_order_owned(&init.client_order_id).unwrap())
            .collect();
        let legs: Vec<_> = crate::order_list::list_commands(
            &cache,
            Environment::Sandbox,
            client,
            trader,
            terms.instrument,
            &cmd,
        )
        .unwrap()
        .into_iter()
        .map(Arc::new)
        .collect();
        assert!(
            crate::order_list::list_commands(
                &cache,
                Environment::Production,
                client,
                trader,
                terms.instrument,
                &cmd
            )
            .is_err()
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        let mut journal = recovery::tests::working_journal(&path, production);

        if !production {
            recovery::tests::retain_cash_baseline(&mut journal);
        }
        let mut reports = Vec::new();

        for (index, leg) in legs.iter().take(dispatched).enumerate() {
            let mut wire = leg.as_ref().clone();
            wire.order_init.order_list_id = None;
            let mut order =
                PreparedOrder::from_command("account", &wire, &verified, &terms, 11.into(), 5)
                    .unwrap();
            CashAdmission::list_member().submission_event(&mut order, leg, account, 12.into());

            if index == 0 {
                crate::order_list::retain_tail(&mut order, &legs[1..]);
            }
            let obs = BrokerOrderObservation {
                request_id: leg.command_id,
                venue_order_id: format!("V{index}"),
                status: BrokerOrderStatus::New,
                lots_requested: 2,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 14.into(),
                order_date: Some(13.into()),
            };
            reports.push(crate::reports::order_report(account, &order, &obs).unwrap());
            if production && index > 0 {
                journal.admit_production_peer(order).unwrap();
            } else {
                journal.admit_submit(order).unwrap();
            }
            journal.observe(obs).unwrap();
        }
        drop(journal);
        let config = TBankReconciliationConfig {
            broker_account: "account".into(),
            token: "test-token".to_owned().into(),
            journal_path: path,
            timeout_secs: 1,
            max_operation_pages: 1,
            instruments: vec![verified],
        };
        let reopen = || {
            if production {
                let owner = recovery::tests::reopen_with_limits(
                    &config.journal_path,
                    true,
                    cmd.strategy_id,
                    3,
                    3,
                    60,
                );
                TBankReconciliationClient::from_owner(client, &config, owner).unwrap()
            } else {
                TBankReconciliationClient::new(client, &config).unwrap()
            }
        };
        let adapter = reopen();
        let inner = Arc::clone(adapter.owner().unwrap());
        let mut clock = VirtualClock::new();
        clock.advance_time(15.into(), true);
        let cache = Rc::new(RefCell::new(cache));
        let mut engine = ExecutionEngine::new(Rc::new(RefCell::new(clock)), cache.clone(), None);
        engine.register_client(Box::new(adapter)).unwrap();

        for _ in 0..2 {
            engine
                .recover_retained_order_acceptance(client, &reports, &[])
                .unwrap();
            engine
                .recover_retained_order_terminal(client, &reports)
                .unwrap();
            let cache = cache.borrow();
            let owner = inner.try_lock().unwrap();
            let snapshots = recovery::capture_retained_orders(
                owner.journal(),
                &cache,
                account,
                trader,
                client,
                None,
            )
            .unwrap();
            assert_eq!(snapshots.len(), dispatched);
            let evidence = RecoveryFeeEvidence::capture(&cache, account, &snapshots).unwrap();
            let action = WorkingAction::Submit {
                instrument: cmd.instrument_id,
                strategy: cmd.strategy_id,
                side: OrderSide::Buy,
            };
            let working = evidence
                .working_limits(
                    &owner,
                    account,
                    trader,
                    &snapshots,
                    &config.instruments,
                    action,
                )
                .unwrap();
            assert_eq!(working.len(), dispatched);

            for (index, leg) in legs.iter().enumerate() {
                let order = cache.try_order_owned(&leg.client_order_id).unwrap();
                if index < dispatched {
                    assert_eq!(order.status(), OrderStatus::Accepted);
                    assert_eq!(order.events_ref().len(), 3);
                    assert!(working.contains(&leg.command_id.to_string()));
                } else {
                    assert_eq!(order.status(), OrderStatus::Denied);
                    assert_eq!(order.events_ref().len(), 2);
                    assert!(owner.journal().proves_not_dispatched(leg.command_id));
                }
            }
        }

        drop(engine);
        drop(inner);
        let mut target = legs[0].command_id;
        let mut stale = cache
            .borrow()
            .try_order_owned(&legs[0].client_order_id)
            .unwrap();

        for (index, price) in ["100.20", "100.15"].into_iter().enumerate() {
            let at = 16 + index as u64 * 5;
            let order = cache
                .borrow()
                .try_order_owned(&legs[0].client_order_id)
                .unwrap();
            let reducing = reduce_at == Some(index);
            let toward = if reducing { passive_reduction } else { passive };
            let price = if toward {
                ["100.30", "100.35"][index]
            } else {
                price
            };
            let command = ModifyOrder::new(
                trader,
                Some(client),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                order.venue_order_id(),
                reducing.then(|| Quantity::from(10)),
                Some(Price::from(price)),
                None,
                UUID4::new(),
                at.into(),
                None,
                None,
                None,
            );
            let mut journal = OrderJournal::reopen_scoped(
                &config.journal_path,
                "account",
                production.then_some(terms.instrument),
            )
            .unwrap();
            let mut resized = legs[0].as_ref().clone();
            resized.command_id = UUID4::new();
            resized.order_init.order_list_id = None;
            resized.order_init.quantity = if order.quantity() == Quantity::from(20) {
                Quantity::from(10)
            } else {
                Quantity::from(20)
            };
            resized.order_init.price = command.price;
            let invalid = PreparedOrder::from_command(
                "account",
                &resized,
                &config.instruments[0],
                &terms,
                at.into(),
                30,
            )
            .unwrap();
            assert!(journal.admit_replace(target, invalid).is_err());
            assert!(journal.unconfirmed_replacement().is_none());
            let original = journal.order(target).unwrap();
            let mut revised = original
                .replacement_candidate(
                    &command,
                    &order,
                    &config.instruments[0],
                    &terms,
                    at.into(),
                    30,
                )
                .unwrap();

            if toward {
                use nautilus_model::data::QuoteTick;

                assert!(revised.validate_replacement(original).is_err());
                let quote = QuoteTick::new_checked(
                    terms.instrument,
                    Price::from("100.35"),
                    Price::from("100.40"),
                    Quantity::from(20),
                    Quantity::from(20),
                    at.into(),
                    at.into(),
                )
                .unwrap();
                let mut wrong = revised.clone();
                wrong.retain_reprice_book(
                    target,
                    &[target, UUID4::new()],
                    account,
                    quote,
                    at.into(),
                    5,
                );
                assert!(journal.admit_replace(target, wrong).is_err());

                if dispatched == 2 {
                    let mut missing = revised.clone();
                    missing.retain_reprice_book(target, &[target], account, quote, at.into(), 5);
                    assert!(journal.admit_replace(target, missing).is_err());
                }
                revised.retain_reprice_book(
                    target,
                    &journal.pending(),
                    account,
                    quote,
                    at.into(),
                    5,
                );
            }
            revised
                .validate_replacement(journal.order(target).unwrap())
                .unwrap();
            let request = revised.request_id();
            let list = order.order_list_id().unwrap();
            let init = order.init_id();
            let lots = revised.lots();
            assert!(
                journal
                    .admit_cash_list_reduction(
                        target,
                        revised.clone(),
                        OrderListId::from("OTHER"),
                        init
                    )
                    .is_err()
            );
            assert!(
                journal
                    .admit_cash_list_reduction(target, revised.clone(), list, UUID4::new())
                    .is_err()
            );

            if reducing {
                assert!(journal.admit_replace(target, revised.clone()).is_err());
                journal
                    .admit_cash_list_reduction(target, revised, list, init)
                    .unwrap();
            } else {
                assert!(
                    journal
                        .admit_cash_list_reduction(target, revised.clone(), list, init)
                        .is_err()
                );
                journal.admit_replace(target, revised).unwrap();
            }
            drop(journal);
            let mut journal = OrderJournal::reopen_scoped(
                &config.journal_path,
                "account",
                production.then_some(terms.instrument),
            )
            .unwrap();
            assert_eq!(journal.unconfirmed_replacement(), Some(request));
            assert_eq!(
                journal.request_for_client(order.client_order_id()),
                Some(target)
            );
            let mut old = journal.latest(target).unwrap().clone();
            old.status = BrokerOrderStatus::Cancelled;
            old.observed_at = (at + 1).into();
            journal.observe(old).unwrap();
            journal
                .observe(BrokerOrderObservation {
                    request_id: request,
                    venue_order_id: format!("replacement-{index}"),
                    status: BrokerOrderStatus::New,
                    lots_requested: lots,
                    lots_executed: 0,
                    actual_commission: None,
                    stages: vec![],
                    observed_at: (at + 3).into(),
                    order_date: Some((at + 2).into()),
                })
                .unwrap();
            journal.confirm_replace(request).unwrap();
            drop(journal);

            let adapter = reopen();
            let owner = adapter.owner().unwrap().try_lock().unwrap();
            let updates = retained_replacement_updates(owner.journal(), request, &order).unwrap();
            assert_eq!(updates.len(), 1);
            let revised = cache.borrow_mut().update_order(&updates[0]).unwrap();
            assert_eq!(revised.price(), Some(Price::from(price)));
            assert_eq!(revised.order_list_id(), order.order_list_id());
            assert_eq!(revised.init_event().quantity, Quantity::from(20));
            let expected = if reduce_at.is_some_and(|step| index >= step) {
                10
            } else {
                20
            };
            assert_eq!(revised.quantity(), Quantity::from(expected));
            assert!(!recovery::retained_day_limit(
                owner.journal(),
                target,
                &order
            ));

            if reducing {
                assert!(!recovery::retained_day_limit(
                    owner.journal(),
                    request,
                    &order
                ));
            }
            assert!(
                retained_replacement_updates(owner.journal(), request, &revised)
                    .unwrap()
                    .is_empty()
            );
            let cache = cache.borrow();
            let snapshots = recovery::capture_retained_orders(
                owner.journal(),
                &cache,
                account,
                trader,
                client,
                None,
            )
            .unwrap();
            let evidence = RecoveryFeeEvidence::capture(&cache, account, &snapshots).unwrap();
            let working = evidence
                .working_limits(
                    &owner,
                    account,
                    trader,
                    &snapshots,
                    &config.instruments,
                    WorkingAction::Submit {
                        instrument: cmd.instrument_id,
                        strategy: cmd.strategy_id,
                        side: OrderSide::Buy,
                    },
                )
                .unwrap();
            assert_eq!(working.len(), dispatched);
            assert!(working.contains(&request.to_string()));
            assert!(!working.contains(&target.to_string()));

            if dispatched == 2 {
                assert!(working.contains(&legs[1].command_id.to_string()));
            }

            if index == 1 {
                // Both confirmations may be durable while the native cache
                // still points at the original venue order.
                let missing =
                    retained_replacement_updates(owner.journal(), request, &stale).unwrap();
                assert_eq!(missing.len(), 2);
                for event in missing {
                    stale.apply(event).unwrap();
                }
                assert_eq!(stale.order_list_id(), Some(list));
                assert_eq!(stale.init_id(), init);
                assert_eq!(stale.venue_order_id(), revised.venue_order_id());
                assert_eq!(stale.quantity(), revised.quantity());
                assert_eq!(stale.price(), revised.price());
                assert!(
                    retained_replacement_updates(owner.journal(), request, &stale)
                        .unwrap()
                        .is_empty()
                );
            }
            target = request;
        }
        // Restore from either side of the submission boundary without ever
        // installing a synthetic acceptance for the final venue ID.
        for submitted in [false, true] {
            let adapter = reopen();
            let mut fresh = Cache::default();
            {
                let owner = adapter.owner().unwrap().try_lock().unwrap();
                let journal = owner.journal();
                reports[0] = crate::reports::order_report(
                    account,
                    journal.order(target).unwrap(),
                    journal.latest(target).unwrap(),
                )
                .unwrap();

                for initial in &initialized {
                    let mut order = initial.clone();
                    if submitted && order.client_order_id() == legs[0].client_order_id {
                        let event = recovery::retained_submission(journal, &order, &reports[0])
                            .unwrap()
                            .unwrap();
                        order.apply(OrderEventAny::Submitted(event)).unwrap();
                    }
                    fresh.add_order(order, None, Some(client), true).unwrap();
                }
                fresh.add_order_list(cmd.order_list.clone()).unwrap();
                let mut preview = fresh.try_order_owned(&legs[0].client_order_id).unwrap();
                project_replacement(journal, target, &mut preview, &reports[0]).unwrap();
                assert_eq!(preview.venue_order_id(), Some(reports[0].venue_order_id));
                assert_eq!(preview.quantity(), reports[0].quantity);
            }
            let fresh = Rc::new(RefCell::new(fresh));
            let mut clock = VirtualClock::new();
            clock.advance_time(30.into(), true);
            let clock = Rc::new(RefCell::new(clock));
            let adapter = adapter
                .with_sandbox(
                    &TBankSandboxExecutionConfig {
                        reconciliation: config.clone(),
                        terms: vec![terms.clone()],
                        max_age_ns: 30,
                    },
                    trader,
                    CacheView::new(fresh.clone()),
                    clock.clone(),
                )
                .unwrap();
            let mut engine = ExecutionEngine::new(clock, fresh.clone(), None);
            engine.register_client(Box::new(adapter)).unwrap();

            let mut forged = reports.clone();
            forged[0].price = Some(Price::from("99.00"));
            assert!(
                engine
                    .recover_retained_order_acceptance(client, &forged, &[])
                    .is_err()
            );
            assert_eq!(
                fresh
                    .borrow()
                    .order(&legs[0].client_order_id)
                    .unwrap()
                    .events_ref()
                    .len(),
                if submitted { 2 } else { 1 }
            );

            for _ in 0..2 {
                engine
                    .recover_retained_order_acceptance(client, &reports, &[])
                    .unwrap();
                engine
                    .recover_retained_order_terminal(client, &reports)
                    .unwrap();
                let fresh = fresh.borrow();
                let first = fresh.order(&legs[0].client_order_id).unwrap();
                assert_eq!(first.events_ref().len(), 5);
                assert!(
                    matches!(&first.events_ref()[2], OrderEventAny::Accepted(event) if event.venue_order_id == VenueOrderId::from("V0"))
                );
                assert_eq!(first.venue_order_id(), Some(reports[0].venue_order_id));
                assert_eq!(first.quantity(), reports[0].quantity);
                assert_eq!(first.price(), reports[0].price);
                let peer = fresh.order(&legs[1].client_order_id).unwrap();
                assert_eq!(
                    peer.status(),
                    if dispatched == 1 {
                        OrderStatus::Denied
                    } else {
                        OrderStatus::Accepted
                    }
                );
            }
        }
    }
}

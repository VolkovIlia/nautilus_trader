//! Bounded, core-clock-driven recovery of known sandbox orders and cash.
//! The callback reads `CacheView` only on the core thread. Owned workers receive
//! cloned snapshots and perform read-only broker queries, never resubmission.

use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, HashSet},
    fmt::Debug,
    rc::Rc,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use nautilus_common::{
    cache::{Cache, CacheView},
    clock::Clock,
    live::sender::EventSender,
    messages::{
        ExecutionEvent,
        execution::{ExecutionFactBatch, ExecutionReport, SubmitOrder},
    },
    timer::{TimeEvent, TimeEventCallback},
};
use nautilus_core::UUID4;
use nautilus_live::task::TaskSpawner;
use nautilus_model::{
    accounts::AccountAny,
    enums::{InstrumentClass, OrderStatus},
    events::{OrderEventAny, OrderUpdated},
    financial::{ExactMoney, ReportedBondValuation},
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, TraderId},
    orders::{Order, OrderAny},
    types::AccountBalance,
};
use rust_decimal::Decimal;

use crate::{
    execution::SandboxOrderClient, order_journal::OrderJournal, private_supervisor::PrivateHealth,
    provider::VerifiedInstrument, recovery,
};

pub(crate) const MAX_PENDING_ORDERS: usize = 128;
const INTERVAL: Duration = Duration::from_secs(15);

#[derive(Default)]
struct SandboxPoll {
    elapsed: Cell<u64>,
    progress: Cell<u64>,
}

impl SandboxPoll {
    fn advance(&self) {
        self.elapsed
            .set((self.elapsed.get() + 1).min(INTERVAL.as_secs()));
    }

    fn due(&self, journal: &OrderJournal, waiting: bool) -> bool {
        let progress = journal.order_progress();
        if !waiting && self.progress.get() == progress && self.elapsed.get() < INTERVAL.as_secs() {
            return false;
        }
        self.elapsed.set(0);
        self.progress.set(progress);
        true
    }
}

struct Busy(Arc<AtomicBool>);
impl Drop for Busy {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}
fn acquire(busy: &Arc<AtomicBool>) -> Option<Busy> {
    busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .ok()
        .map(|_| Busy(busy.clone()))
}
// Advance at selection time, not on successful RPC completion: a permanently
// unresolved order must not starve other retained orders or their final fees.
// The journal supplies deterministic request ordering. Each tick reads at
// most one order from the broker, regardless of the retained history length.
fn next_recovery_target(
    len: usize,
    cursor: &Cell<usize>,
    mut needs_recovery: impl FnMut(usize) -> bool,
) -> Option<usize> {
    if len == 0 {
        cursor.set(0);
        return None;
    }
    let start = cursor.get() % len;
    for offset in 0..len {
        let index = (start + offset) % len;
        if needs_recovery(index) {
            cursor.set((index + 1) % len);
            return Some(index);
        }
    }
    None
}

#[derive(Clone, Debug)]
pub(crate) struct CashCut {
    requests: Vec<UUID4>,
    pending: Vec<(UUID4, Option<ActiveCashProgress>)>,
    balance: AccountBalance,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ActiveCashProgress {
    executed_lots: i64,
    actual_commission: Option<ExactMoney>,
}

impl CashCut {
    pub(crate) fn capture(
        journal: &crate::order_journal::OrderJournal,
        balance: AccountBalance,
    ) -> Self {
        Self {
            requests: journal.requests(),
            pending: Self::pending_orders(journal),
            balance,
        }
    }

    fn pending_orders(
        journal: &crate::order_journal::OrderJournal,
    ) -> Vec<(UUID4, Option<ActiveCashProgress>)> {
        journal
            .pending()
            .into_iter()
            .map(|request| {
                (
                    request,
                    journal
                        .latest(request)
                        .map(|observation| ActiveCashProgress {
                            executed_lots: observation.lots_executed,
                            actual_commission: observation.actual_commission,
                        }),
                )
            })
            .collect()
    }

    // A terminal order event can precede both commission settlement and the
    // account event. Keep stops local until the same cut is visible in cache.
    pub(crate) fn allows_release(
        &self,
        journal: &OrderJournal,
        cache: &Cache,
        account: AccountId,
        trader: TraderId,
        client: ClientId,
        parent: Option<ClientOrderId>,
    ) -> bool {
        if let Some(parent) = parent {
            let Some(request) = journal.request_for_client(parent) else {
                return false;
            };

            if !self.requests.contains(&request) || journal.matched_costs(request).is_none() {
                return false;
            }
        }

        if !self.pending.is_empty()
            || !journal.pending().is_empty()
            || self.requests != journal.requests()
            || !self.balance.locked.as_decimal().is_zero()
            || self.balance.free != self.balance.total
        {
            return false;
        }
        recovery::native_recovery_inventory(journal, cache, account, trader, client)
            .is_ok_and(|native| native.cash == self.balance)
    }

    pub(crate) fn current(
        &self,
        journal: &crate::order_journal::OrderJournal,
        native: &AccountBalance,
    ) -> bool {
        self.matches(&journal.requests(), &Self::pending_orders(journal), native)
    }

    fn matches(
        &self,
        requests: &[UUID4],
        pending: &[(UUID4, Option<ActiveCashProgress>)],
        native: &AccountBalance,
    ) -> bool {
        self.requests == requests && self.pending == pending && self.balance == *native
    }
}

/// Owned evidence captured on the node thread for one cash submission.
pub(crate) struct SubmissionSnapshot {
    pub positions: HashMap<InstrumentId, Decimal>,
    pub prior_orders: Vec<(UUID4, OrderAny)>,
    pub local_cash: AccountBalance,
    pub fee_evidence: recovery::RecoveryFeeEvidence,
    pub working: HashSet<String>,
}

struct PendingLeg {
    prior: SubmitOrder,
    next: SubmitOrder,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<SubmissionSnapshot>>,
}

pub(crate) struct AmendmentSnapshot {
    pub native: AccountAny,
    pub positions: HashMap<InstrumentId, Decimal>,
    pub orders: Vec<(UUID4, OrderAny)>,
    pub evidence: recovery::RecoveryFeeEvidence,
    pub cut: CashCut,
}

struct PendingAmendment {
    update: OrderUpdated,
    cut: CashCut,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<AmendmentSnapshot>>,
}

impl PendingAmendment {
    fn applied(
        &self,
        journal: &OrderJournal,
        orders: &[(UUID4, OrderAny)],
        balance: &AccountBalance,
    ) -> anyhow::Result<bool> {
        let update = &self.update;
        let order = orders
            .iter()
            .find(|(request, _)| *request == update.event_id)
            .map(|(_, order)| order)
            .context("confirmed cash replacement no longer retained")?;
        anyhow::ensure!(
            self.cut.current(journal, &self.cut.balance)
                && journal.request_for_client(update.client_order_id) == Some(update.event_id)
                && order.client_order_id() == update.client_order_id
                && order.filled_qty().is_zero()
                && !order.has_pending_cancel_command(),
            "cash inventory changed before batch continuation"
        );

        if order.is_pending_update()
            && order.has_pending_command(OrderStatus::PendingUpdate, update.event_id)
        {
            return Ok(false);
        }
        let applied = order.events_ref().iter().any(|event| {
            matches!(event, OrderEventAny::Updated(actual) if actual.event_id == update.event_id)
        });
        anyhow::ensure!(
            applied
                && order.status() == OrderStatus::Accepted
                && order.price() == update.price
                && order.quantity() == update.quantity
                && order.venue_order_id() == update.venue_order_id,
            "confirmed cash replacement differs from native order"
        );
        Ok(*balance == self.cut.balance)
    }
}

#[derive(Clone, Default)]
pub(crate) struct CashListSync(
    Arc<StdMutex<Option<PendingLeg>>>,
    Arc<StdMutex<Option<PendingAmendment>>>,
);

impl Debug for CashListSync {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(CashListSync))
            .finish_non_exhaustive()
    }
}

impl CashListSync {
    pub(crate) fn await_amendment(
        &self,
        update: OrderUpdated,
        cut: CashCut,
    ) -> anyhow::Result<tokio::sync::oneshot::Receiver<anyhow::Result<AmendmentSnapshot>>> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        let mut slot = self
            .1
            .lock()
            .map_err(|_| anyhow::anyhow!("cash amendment lock poisoned"))?;
        anyhow::ensure!(
            slot.as_ref()
                .is_none_or(|pending| pending.reply.is_closed()),
            "another cash amendment is waiting"
        );
        *slot = Some(PendingAmendment { update, cut, reply });
        Ok(receive)
    }

    pub(crate) async fn next(
        &self,
        prior: &SubmitOrder,
        next: &SubmitOrder,
        wait: Duration,
    ) -> anyhow::Result<SubmissionSnapshot> {
        let (reply, receive) = tokio::sync::oneshot::channel();
        {
            let mut pending = self
                .0
                .lock()
                .map_err(|_| anyhow::anyhow!("cash list lock poisoned"))?;
            anyhow::ensure!(
                pending.as_ref().is_none_or(|leg| leg.reply.is_closed()),
                "another cash list is waiting"
            );
            // Do not keep the worker's weak submission handles alive on cancellation.
            *pending = Some(PendingLeg {
                prior: prior.clone(),
                next: next.clone(),
                reply,
            });
        }
        tokio::time::timeout(wait, receive).await??
    }

    fn take_ready(
        &self,
        journal: &OrderJournal,
        native: &AccountBalance,
        cut: &StdMutex<Option<CashCut>>,
    ) -> anyhow::Result<Option<PendingLeg>> {
        if !self.waiting()
            || !cut
                .lock()
                .map_err(|_| anyhow::anyhow!("cash cut lock poisoned"))?
                .as_ref()
                .is_some_and(|cut| cut.current(journal, native))
        {
            return Ok(None);
        }
        let mut pending = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("cash list lock poisoned"))?;
        Ok(pending.take().filter(|leg| !leg.reply.is_closed()))
    }

    fn waiting(&self) -> bool {
        self.0
            .lock()
            .is_ok_and(|pending| pending.as_ref().is_some_and(|leg| !leg.reply.is_closed()))
            || self
                .1
                .lock()
                .is_ok_and(|pending| pending.as_ref().is_some_and(|leg| !leg.reply.is_closed()))
    }
}

impl PendingLeg {
    fn validate(&self, cache: &Cache, client: ClientId, account: AccountId) -> anyhow::Result<()> {
        let order = cache.try_order_ref(&self.prior.client_order_id)?;
        anyhow::ensure!(
            order.init_event() == &self.prior.order_init
                && order.account_id() == Some(account)
                && cache.client_id(&order.client_order_id()) == Some(&client)
                && order.venue_order_id().is_some()
                && matches!(order.status(), OrderStatus::Accepted | OrderStatus::Filled)
                && self.next.order_init.order_list_id == order.order_list_id()
                && order.order_list_id().is_some(),
            "previous cash limit was not accepted or filled"
        );
        crate::order_list::check_leg(cache, client, &self.next)
    }
}

pub(crate) struct AutoRecovery {
    pub owner: std::sync::Weak<tokio::sync::Mutex<SandboxOrderClient>>,
    pub cache: CacheView,
    pub account: AccountId,
    pub client_id: ClientId,
    pub trader: TraderId,
    pub health: PrivateHealth,
    pub startup_verified: Arc<AtomicBool>,
    pub production: bool,
    pub list_sync: CashListSync,
    pub cash_cut: Arc<StdMutex<Option<CashCut>>>,
    pub instruments: Vec<VerifiedInstrument>,
    pub max_age: u64,
    pub max_pages: usize,
    pub sender: EventSender<ExecutionEvent>,
    pub spawner: TaskSpawner,
}

// A flat production account can still receive dividends, withholding or coupons.
// Held bonds also need mark renewal before the observation expires.
fn production_cash_due(last: &Cell<Option<u64>>, at: u64, held_bond: bool, max_age: u64) -> bool {
    let cadence = if held_bond {
        (max_age / 2).clamp(3_000_000_000, 60_000_000_000)
    } else {
        60_000_000_000
    };
    let due = last
        .get()
        .is_some_and(|prior| at.saturating_sub(prior) >= cadence);
    if last.get().is_none() || due {
        last.set(Some(at));
    }
    due
}

impl AutoRecovery {
    pub(crate) fn install(self, clock: &Rc<RefCell<dyn Clock>>, name: &str) -> anyhow::Result<()> {
        let busy = Arc::new(AtomicBool::new(false));
        let cursor = Cell::new(0_usize);
        let last_cash_poll = Cell::new(None::<u64>);
        let has_production_bond = self.production
            && self
                .instruments
                .iter()
                .any(|row| row.manifest.family == crate::provider::InstrumentFamily::Bond);
        let cancel = self.spawner.cancellation_token();
        // Inspect sandbox order progress on the core clock without issuing
        // a broker query for every tick. Keep production on its own cadence.
        let interval = Duration::from_secs(if self.production { 3 } else { 1 });
        let sandbox_poll = SandboxPoll::default();
        let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |event| {
            if cancel.is_cancelled()
                || !self.startup_verified.load(Ordering::Acquire)
                || !self.health.is_healthy()
            {
                return;
            }

            if !self.production {
                sandbox_poll.advance();
            }
            let Some(lease) = acquire(&busy) else {
                return;
            };
            let at = event.ts_event.as_u64();
            let held = has_production_bond
                && self.cache.try_borrow().is_ok_and(|cache| {
                    cache
                        .positions_open(None, None, None, Some(&self.account), None)
                        .iter()
                        .any(|position| {
                            self.instruments.iter().any(|row| {
                                row.manifest.family == crate::provider::InstrumentFamily::Bond
                                    && row.manifest.mapping.instrument == position.instrument_id
                            })
                        })
                });
            let poll_cash =
                self.production && production_cash_due(&last_cash_poll, at, held, self.max_age);

            if let Err(e) = self.tick(lease, &cursor, &sandbox_poll, poll_cash) {
                log::debug!("T-Bank automatic recovery deferred: {e:#}");
            }
        });
        clock.try_borrow_mut()?.set_timer(
            name,
            interval,
            None,
            None,
            Some(TimeEventCallback::from(callback)),
            Some(false),
            Some(false),
        )
    }

    fn tick(
        &self,
        lease: Busy,
        cursor: &Cell<usize>,
        sandbox_poll: &SandboxPoll,
        poll_cash: bool,
    ) -> anyhow::Result<()> {
        let lane = self
            .owner
            .upgrade()
            .context("T-Bank reconciliation client disposed")?;
        let owner = lane.try_lock().context("sandbox command lane busy")?;
        let financial_source = self.health.financial_source()?;
        // Consume a change only after acquiring both the recovery lease and
        // the command lane. Repeated reports still use the idle cadence.
        if !self.production && !sandbox_poll.due(owner.journal(), self.list_sync.waiting()) {
            return Ok(());
        }
        let requests = owner.journal().requests();
        let pending = CashCut::pending_orders(owner.journal());

        if requests.is_empty() && !poll_cash {
            return Ok(());
        }
        anyhow::ensure!(
            pending.len() <= MAX_PENDING_ORDERS,
            "automatic recovery pending order budget exceeded"
        );
        let (native, native_balance, positions, snapshots, evidence) = {
            let cache = self.cache.try_borrow()?;
            let native = cache
                .account(&self.account)
                .context("native cash account unavailable")?
                .cloned();
            let native_balance = recovery::reported_rub_balance(&native)?;
            let positions = recovery::sandbox_position_quantities(
                owner.journal(),
                &cache,
                self.account,
                self.trader,
            )?;
            let snapshots = recovery::capture_retained_orders(
                owner.journal(),
                &cache,
                self.account,
                self.trader,
                self.client_id,
                None,
            )?;
            let evidence =
                recovery::RecoveryFeeEvidence::capture(&cache, self.account, &snapshots)?;
            (native, native_balance, positions, snapshots, evidence)
        };

        // The worker has verified the replacement and published the new wallet.
        // Never replay the update while it is still queued on the node thread.
        {
            let mut slot = self
                .list_sync
                .1
                .lock()
                .map_err(|_| anyhow::anyhow!("cash amendment lock poisoned"))?;

            if let Some(waiting) = slot.as_ref() {
                if waiting.reply.is_closed() {
                    slot.take();
                } else {
                    let result = waiting.applied(owner.journal(), &snapshots, &native_balance);
                    if matches!(result, Ok(false)) {
                        return Ok(());
                    }
                    let pending = slot.take().context("missing cash amendment")?;
                    let _ = pending.reply.send(result.map(|_| AmendmentSnapshot {
                        native,
                        positions,
                        orders: snapshots,
                        evidence,
                        cut: pending.cut,
                    }));
                    return Ok(());
                }
            }
        }

        // A report alone is insufficient. Wait for the corresponding broker
        // cash observation and its application by the native account.
        if let Some(leg) =
            self.list_sync
                .take_ready(owner.journal(), &native_balance, &self.cash_cut)?
        {
            let result = (|| {
                let cache = self.cache.try_borrow()?;
                leg.validate(&cache, self.client_id, self.account)?;
                anyhow::ensure!(
                    owner
                        .journal()
                        .request_for_client(leg.prior.client_order_id)
                        == Some(leg.prior.command_id)
                        && owner
                            .journal()
                            .request_for_client(leg.next.client_order_id)
                            .is_none()
                        && owner.journal().proves_not_dispatched(leg.next.command_id),
                    "cash list dispatch sequence changed"
                );
                financial_source.verify_membership(owner.journal())?;
                let working = evidence.working_limits(
                    &owner,
                    self.account,
                    self.trader,
                    &snapshots,
                    &self.instruments,
                    recovery::WorkingAction::Submit {
                        instrument: leg.next.instrument_id,
                        strategy: leg.next.strategy_id,
                        side: leg.next.order_init.order_side,
                    },
                )?;

                if working.is_empty() {
                    recovery::verify_reported_cash_account(&native)?;
                }
                Ok(SubmissionSnapshot {
                    positions,
                    prior_orders: snapshots,
                    local_cash: native_balance,
                    fee_evidence: evidence,
                    working,
                })
            })();
            let _ = leg.reply.send(result);
            return Ok(());
        }

        if let Some(request) = owner.journal().unconfirmed_replacement() {
            let original = owner
                .journal()
                .replacement_target(request)
                .context("replacement target missing")?;
            let cached = snapshots
                .iter()
                .find(|(id, _)| *id == original)
                .context("native replacement target missing")?
                .1
                .clone();
            let inner = Arc::clone(&lane);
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
                        anyhow::ensure!(health.is_current(financial_source) && owner.journal().unconfirmed_replacement() == Some(request),
                            "replacement generation or intent changed");
                        anyhow::ensure!(owner.reconcile_replacement().await? == Some(request),
                            "replacement outcome unresolved");
                        for update in crate::execution_client::retained_replacement_updates(owner.journal(), request, &cached)? {
                            sender.send(ExecutionEvent::Order(update))
                                .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
                        }
                        Ok::<(), anyhow::Error>(())
                    } => result,
                };

                if let Err(e) = result { log::debug!("T-Bank replacement recovery deferred: {e:#}"); }
            })?;
            return Ok(());
        }

        for (request, cached) in &snapshots {
            let updates = crate::execution_client::retained_replacement_updates(
                owner.journal(),
                *request,
                cached,
            )?;

            if !updates.is_empty() {
                for update in updates {
                    self.sender
                        .send(ExecutionEvent::Order(update))
                        .map_err(|_| anyhow::anyhow!("execution receiver closed"))?;
                }
                return Ok(());
            }
        }
        let target = next_recovery_target(snapshots.len(), cursor, |index| {
            let (id, order) = &snapshots[index];
            evidence
                .verify_order_applied(owner.journal(), self.account, self.trader, *id, order)
                .is_err()
        });
        let new_cash_cut = if target.is_none() {
            evidence.verify_applied(owner.journal(), self.account, self.trader, &snapshots)?;

            if !pending.is_empty() {
                // Cash refresh uses unencumbered cash and must wait for active orders to close
                return Ok(());
            }
            let synced = self
                .cash_cut
                .lock()
                .map_err(|_| anyhow::anyhow!("cash cut lock poisoned"))?;
            let changed = !synced
                .as_ref()
                .is_some_and(|cut| cut.matches(&requests, &pending, &native_balance));

            if !poll_cash && !changed {
                return Ok(());
            }
            changed
        } else {
            false
        };
        let renew_marks = poll_cash
            && self.instruments.iter().any(|row| {
                row.manifest.family == crate::provider::InstrumentFamily::Bond
                    && positions
                        .get(&row.manifest.mapping.instrument)
                        .is_some_and(|qty| !qty.is_zero())
            });
        let prior_values = if renew_marks && !new_cash_cut && target.is_none() {
            let cache = self.cache.try_borrow()?;
            let prior = native.last_event().context("missing prior account event")?;
            cache
                .positions(None, None, None, Some(&self.account), None)
                .iter()
                .filter(|position| position.instrument_class == InstrumentClass::Bond)
                .map(|position| ReportedBondValuation::resolve(&prior, position, prior.ts_event))
                .collect::<Option<Vec<_>>>()
                .filter(|values| values.iter().any(|value| !value.quantity.is_zero()))
        } else {
            None
        };
        drop(owner);
        let inner = lane;
        let cash = Arc::clone(&self.cash_cut);
        let health = self.health.clone();
        let instruments = self.instruments.clone();
        let account = self.account;
        let client_id = self.client_id;
        let trader = self.trader;
        let max_age = self.max_age;
        let pages = self.max_pages;
        let production = self.production;
        let sender = self.sender.clone();
        let cancel = self.spawner.cancellation_token();
        self.spawner.spawn_named("tbank-auto-recovery",async move{
            let _lease=lease;
            let result=tokio::select!{
                biased;
                ()=cancel.cancelled()=>return,
                result=async{
                    let mut owner=inner.try_lock().context("sandbox command lane busy")?;
                    anyhow::ensure!(health.is_current(financial_source)&&owner.journal().requests()==requests
                        && CashCut::pending_orders(owner.journal())==pending,
                        "private generation or retained inventory changed");
                    if let Some(index)=target{
                        let (id,cached)=&snapshots[index];
                        let obs=owner.recover(*id).await?;
                        let order=owner.journal().order(*id).context("retained order missing")?;
                        let report=crate::reports::order_report(account,order,&obs)?;
                        let verified=instruments.iter().find(|v|v.manifest.mapping.instrument==order.instrument())
                            .context("missing verified execution instrument")?;
                        if !obs.status.is_terminal(){
                            let facts=owner.active_spot_facts(*id,verified, pages).await?;
                            let complete=recovery::verify_active_fact_prefix(cached,trader,&report,&facts)?;
                            anyhow::ensure!(health.is_current(financial_source),"private generation changed during partial recovery");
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
                            if !production || !complete {
                                crate::execution_client::publish_execution_facts(&owner,*id,verified,client_id,&sender)?;
                            }
                            let pending = CashCut::pending_orders(owner.journal());
                            let synchronized = cash.lock().map_err(|_|anyhow::anyhow!("cash cut lock poisoned"))?
                                .as_ref().is_some_and(|cut|cut.matches(&requests, &pending, &native_balance));
                            if complete && (!synchronized || poll_cash) {
                                evidence.verify_active_snapshots(&owner, account, trader, &snapshots, &instruments, &[])?;
                                let (balance, event) = owner.refresh_active_cash(
                                    &instruments, financial_source, &positions, &native, max_age, pages,
                                ).await?;
                                anyhow::ensure!(CashCut::pending_orders(owner.journal()) == pending,
                                    "active orders changed during cash refresh");
                                evidence.verify_active_snapshots(&owner, account, trader, &snapshots, &instruments, &[])?;
                                anyhow::ensure!(health.is_current(financial_source), "private generation changed during active cash refresh");
                                if let Some(event) = event {
                                    sender.send(ExecutionEvent::Account(event))
                                        .map_err(|_| anyhow::anyhow!("account state receiver closed"))?;
                                }
                                *cash.lock().map_err(|_|anyhow::anyhow!("cash cut lock poisoned"))? =
                                    Some(CashCut::capture(owner.journal(), balance));
                            }
                            return Ok::<(),anyhow::Error>(());
                        }
                        anyhow::ensure!(health.is_current(financial_source),"private generation changed during cancellation recovery");
                        if crate::execution_client::publish_cancel_facts_before_fee(
                            &owner,*id,verified,client_id,Some((cached,trader)),&sender,
                        )? {
                            return Ok(());
                        }
                        let fills=match owner.fills_for_observation(account,*id,&obs,verified,pages).await {
                            Err(e) if !production && e.is::<crate::reports::FeeDebitMismatch>()
                                && report.order_status==OrderStatus::Filled && !cached.is_closed() => {
                                let facts=owner.disputed_sandbox_facts(*id,verified,pages).await?;
                                let applied=recovery::verify_unsettled_fact_prefix(cached,trader,&report,&facts)?;
                                anyhow::ensure!(health.is_current(financial_source),"private generation changed during sandbox trade recovery");
                                if !applied {
                                    crate::execution_client::publish_observed_trades(
                                        report,ExecutionFactBatch{client_id,facts},cached.status()==OrderStatus::Submitted,&sender,
                                    )?;
                                }
                                return Err(e);
                            }
                            result=>result?,
                        };
                        let (complete,fee_pending)=evidence.preflight_terminal_report(cached,trader,&report,&fills)?;
                        anyhow::ensure!(health.is_current(financial_source),"private generation changed during order recovery");
                        // Preflight precedes any publication. A legitimate deferred
                        // fee can progress independently of a completed lifecycle.
                        if obs.lots_executed>0&&(!complete||fee_pending){
                            crate::execution_client::publish_execution_facts(&owner,*id,verified,client_id,&sender)?;
                        }
                        if !complete{
                            // A pending cancel is not evidence that the order was
                            // canceled. Do not regress it to a nonterminal status.
                            anyhow::ensure!(!cached.is_pending_cancel()||report.order_status.is_closed(),
                                "cancellation outcome not yet terminal");
                            sender.send(ExecutionEvent::Report(ExecutionReport::OrderWithFills(Box::new(report),fills)))
                                .map_err(|_|anyhow::anyhow!("execution receiver closed"))?;
                        }
                    } else {
                        evidence.verify_applied(owner.journal(), account, trader, &snapshots)?;
                        let (balance, at, inventory) = owner.refresh_cash_snapshot(
                            &instruments, financial_source, &positions, max_age,
                        ).await?;
                        let verify_history = production && (new_cash_cut || balance != native_balance || (renew_marks && prior_values.is_none()));
                        let event = if verify_history {
                            Some(owner.production_cash_history_event(
                                &native, &instruments, &positions, balance, max_age, pages,
                            ).await?)
                        } else if let Some(values) = prior_values {
                            Some(crate::bond_valuation::renew_marks(&native, balance, at, &inventory, max_age, values)?)
                        } else {
                            recovery::cash_refresh_event(&native, balance, at)?
                        };
                        anyhow::ensure!(health.is_current(financial_source), "private generation changed during cash refresh");

                        if let Some(event) = event {
                            sender.send(ExecutionEvent::Account(event))
                                .map_err(|_|anyhow::anyhow!("account state receiver closed"))?;
                        }
                        *cash.lock().map_err(|_| anyhow::anyhow!("cash cut lock poisoned"))? =
                            Some(CashCut::capture(owner.journal(), balance));
                    }
                    Ok::<(),anyhow::Error>(())
                }=>result,
            };

            if let Err(e)=result{log::debug!("T-Bank automatic recovery withheld: {e:#}");}
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    fn production_cash_poll_covers_flat_accounts_and_renews_bond_marks() {
        let last = Cell::new(None);
        let second = 1_000_000_000;
        let age = 10 * second;
        assert!(!production_cash_due(&last, second, false, age));
        assert!(!production_cash_due(&last, 60 * second, false, age));
        assert!(production_cash_due(&last, 61 * second, false, age));
        assert!(!production_cash_due(&last, 61 * second, false, age));
        assert!(!production_cash_due(&last, 65 * second, true, age));
        assert!(production_cash_due(&last, 66 * second, true, age));
    }

    #[rstest::rstest]
    fn sandbox_poll_coalesces_order_changes_and_ignores_duplicate_snapshots() {
        use crate::{orders::BrokerOrderStatus, recovery::tests::working_pair};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("poll.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let poll = SandboxPoll::default();
        assert!(!poll.due(&journal, false));
        let pair = working_pair(&mut journal, true);
        assert!(poll.due(&journal, false));
        assert!(!poll.due(&journal, false));
        let id = pair.snapshots[0].0;
        let mut report = journal.latest(id).unwrap().clone();
        report.observed_at = 14.into();
        journal.observe(report.clone()).unwrap();
        assert!(!poll.due(&journal, false));
        report.status = BrokerOrderStatus::Cancelled;
        report.observed_at = 15.into();
        journal.observe(report.clone()).unwrap();
        assert!(poll.due(&journal, false));
        report.observed_at = 16.into();
        journal.observe(report).unwrap();

        for _ in 1..INTERVAL.as_secs() {
            poll.advance();
            assert!(!poll.due(&journal, false));
        }
        // A busy command lane must not consume the periodic fallback.
        poll.advance();
        poll.advance();
        assert!(poll.due(&journal, false));
        assert!(!poll.due(&journal, false));
        assert!(poll.due(&journal, true));
        assert!(!poll.due(&journal, false));
    }

    #[rstest::rstest]
    fn cash_amendment_waits_for_exact_revision_and_cash_after_reopen(
        #[values(false, true)] production: bool,
        #[values(false, true)] fund: bool,
        #[values(false, true)] shrink: bool,
    ) {
        use nautilus_common::messages::execution::ModifyOrder;
        use nautilus_model::{
            events::OrderPendingUpdate,
            types::{Money, Price, Quantity},
        };

        use crate::{
            execution_client::retained_replacement_updates,
            orders::{BrokerOrderObservation, BrokerOrderStatus, tests::fixture},
            provider::InstrumentFamily,
            recovery::{
                RecoveryFeeEvidence, WorkingAction,
                tests::{
                    reopen_with_limits, retain_cash_baseline, working_account, working_journal,
                    working_pair_for,
                },
            },
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("amend.jsonl");
        let account = working_account(production);
        let mut journal = working_journal(&path, production);
        let anchor = journal.production_instrument();

        if !production {
            retain_cash_baseline(&mut journal);
        }
        let family = if fund {
            InstrumentFamily::Fund
        } else {
            InstrumentFamily::Share
        };
        let mut pair = working_pair_for(&mut journal, true, true, family);
        let trader = pair.snapshots[0].1.trader_id();
        let strategy = pair.snapshots[0].1.strategy_id();
        let mut changes = Vec::new();
        let mut commands = Vec::new();

        for (request, order) in &mut pair.snapshots {
            let cmd = ModifyOrder::new(
                trader,
                Some(ClientId::from("TBANK")),
                strategy,
                order.instrument_id(),
                order.client_order_id(),
                order.venue_order_id(),
                shrink.then(|| Quantity::from(10)),
                (!shrink).then(|| Price::from("100.00")),
                None,
                UUID4::new(),
                14.into(),
                None,
                None,
            );
            let mut marker = OrderPendingUpdate::new(
                trader,
                strategy,
                cmd.instrument_id,
                cmd.client_order_id,
                Some(account),
                UUID4::new(),
                14.into(),
                14.into(),
                false,
                cmd.venue_order_id,
            );
            marker.causation_id = Some(cmd.command_id);
            order.apply(OrderEventAny::PendingUpdate(marker)).unwrap();
            changes.push((*request, cmd.command_id));
            commands.push(cmd);
        }
        drop(journal);

        let owner = reopen_with_limits(&path, production, strategy, 2, 2, 40);
        let fees = RecoveryFeeEvidence::capture(&pair.cache, account, &pair.snapshots).unwrap();
        let admit = |updates: &[(UUID4, UUID4)]| {
            fees.working_limits(
                &owner,
                account,
                trader,
                &pair.snapshots,
                &pair.instruments[..1],
                WorkingAction::Replace(updates),
            )
        };
        assert_eq!(admit(&changes).unwrap().len(), 2);
        assert!(admit(&changes[..1]).is_err());
        assert!(admit(&[changes[0], changes[0]]).is_err());
        assert!(admit(&[changes[0], (changes[1].0, UUID4::new())]).is_err());
        assert_eq!(
            owner
                .verify_cash_group_scope(commands[0].instrument_id, strategy)
                .is_ok(),
            !production
        );
        drop(owner);

        let mut journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        let (target, request) = changes[0];
        let (_, terms) = fixture();
        let revised = journal
            .order(target)
            .unwrap()
            .prepare_replacement(
                &commands[0],
                &pair.snapshots[0].1,
                &pair.instruments[0],
                &terms,
                15.into(),
                10,
            )
            .unwrap();
        journal.admit_replace(target, revised).unwrap();
        assert!(!journal.proves_not_dispatched(request));
        assert!(journal.proves_not_dispatched(changes[1].1));
        let mut old = journal.latest(target).unwrap().clone();
        old.status = BrokerOrderStatus::Cancelled;
        old.observed_at = 16.into();
        journal.observe(old).unwrap();
        journal
            .observe(BrokerOrderObservation {
                request_id: request,
                venue_order_id: "NEW".into(),
                status: BrokerOrderStatus::New,
                lots_requested: if shrink { 1 } else { 2 },
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 18.into(),
                order_date: Some(17.into()),
            })
            .unwrap();
        journal.confirm_replace(request).unwrap();
        drop(journal);

        let owner = reopen_with_limits(&path, production, strategy, 2, 2, 40);
        let journal = owner.journal();
        let updates = retained_replacement_updates(journal, request, &pair.snapshots[0].1).unwrap();
        let [OrderEventAny::Updated(update)] = updates.as_slice() else {
            panic!("expected a confirmed cash replacement")
        };
        assert_eq!(
            update.quantity,
            Quantity::from(if shrink { 10 } else { 20 })
        );
        let wallet = AccountBalance::new(
            Money::from("5000 RUB"),
            Money::from(if shrink { "3007.50 RUB" } else { "4005 RUB" }),
            Money::from(if shrink { "1992.50 RUB" } else { "995 RUB" }),
        );
        let previous = AccountBalance::new(
            Money::from("5000 RUB"),
            Money::from("4010 RUB"),
            Money::from("990 RUB"),
        );
        let sync = CashListSync::default();
        let cut = CashCut::capture(journal, wallet);
        let receive = sync.await_amendment(*update, cut.clone()).unwrap();
        assert!(sync.waiting());
        assert!(sync.await_amendment(*update, cut).is_err());
        pair.snapshots[0].0 = request;
        {
            let slot = sync.1.lock().unwrap();
            let pending = slot.as_ref().unwrap();
            assert!(!pending.applied(journal, &pair.snapshots, &wallet).unwrap());
            pair.snapshots[0].1.apply(updates[0].clone()).unwrap();
            assert!(
                !pending
                    .applied(journal, &pair.snapshots, &previous)
                    .unwrap()
            );
            assert!(pending.applied(journal, &pair.snapshots, &wallet).unwrap());
            let mut forged = pair.snapshots.clone();
            forged[0].0 = target;
            assert!(pending.applied(journal, &forged, &wallet).is_err());
        }
        drop(receive);
        assert!(!sync.waiting());
        assert!(journal.modify_undispatched(
            commands[1].client_order_id,
            commands[1].venue_order_id.unwrap(),
            changes[1].1
        ));
        let fees = RecoveryFeeEvidence::capture(&pair.cache, account, &pair.snapshots).unwrap();
        let admit = |updates: &[(UUID4, UUID4)]| {
            fees.working_limits(
                &owner,
                account,
                trader,
                &pair.snapshots,
                &pair.instruments[..1],
                WorkingAction::Replace(updates),
            )
        };
        assert!(admit(&changes).is_err());
        assert_eq!(admit(&changes[1..]).unwrap().len(), 2);
    }

    #[tokio::test]
    async fn cash_list_requires_applied_reservation_and_acceptance() {
        use nautilus_model::{
            identifiers::VenueOrderId, orders::stubs::TestOrderEventStubs, types::Money,
        };

        use crate::tbank::Environment;

        let dir = tempfile::tempdir().unwrap();
        let journal = OrderJournal::create(&dir.path().join("list.jsonl"), "account").unwrap();
        let client = ClientId::from("TBANK");
        let account = recovery::tests::working_account(false);
        let (mut cache, cmd) =
            crate::order_list::tests::cash_pair(client, InstrumentId::from("TEST.MOEX"));
        let legs = crate::order_list::list_commands(
            &cache,
            Environment::Sandbox,
            client,
            cmd.trader_id,
            cmd.instrument_id,
            &cmd,
        )
        .unwrap();
        let sync = CashListSync::default();
        let prior = &legs[0];
        let next = &legs[1];
        let wait = sync.next(prior, next, Duration::from_secs(5));
        tokio::pin!(wait);
        tokio::select! {
            biased;
            _ = &mut wait => panic!("continuation completed without cash evidence"),
            () = tokio::task::yield_now()=>{},
        }
        let balance = AccountBalance::new(
            Money::from("5000 RUB"),
            Money::from("2005 RUB"),
            Money::from("2995 RUB"),
        );
        let old = AccountBalance::new(
            Money::from("5000 RUB"),
            Money::from("0 RUB"),
            Money::from("5000 RUB"),
        );
        let cut = StdMutex::new(None);
        assert!(sync.waiting());
        assert!(sync.take_ready(&journal, &balance, &cut).unwrap().is_none());
        *cut.lock().unwrap() = Some(CashCut::capture(&journal, balance));
        assert!(sync.take_ready(&journal, &old, &cut).unwrap().is_none());
        let pending = sync.take_ready(&journal, &balance, &cut).unwrap().unwrap();
        assert!(!sync.waiting());
        assert!(pending.validate(&cache, client, account).is_err());
        let first = cache.try_order_owned(&prior.client_order_id).unwrap();
        let submitted = cache
            .update_order(&TestOrderEventStubs::submitted(&first, account))
            .unwrap();
        assert!(pending.validate(&cache, client, account).is_err());
        cache
            .update_order(&TestOrderEventStubs::accepted(
                &submitted,
                account,
                VenueOrderId::from("V1"),
            ))
            .unwrap();
        pending.validate(&cache, client, account).unwrap();
        assert!(
            pending
                .validate(&cache, ClientId::from("OTHER"), account)
                .is_err()
        );
        let _ = pending.reply.send(Err(anyhow::anyhow!("stop")));
        assert!(wait.await.is_err());
        assert!(sync.next(prior, next, Duration::ZERO).await.is_err());
        assert!(!sync.waiting());
        assert!(sync.take_ready(&journal, &balance, &cut).unwrap().is_none());
    }

    #[rstest::rstest]
    fn a_partial_fill_fee_or_cancel_invalidates_the_previously_verified_reserve() {
        use nautilus_model::types::{Currency, Money};

        let request = UUID4::new();
        let balance = AccountBalance::new(
            "100.00 RUB".parse::<Money>().unwrap(),
            "52.16 RUB".parse::<Money>().unwrap(),
            "47.84 RUB".parse::<Money>().unwrap(),
        );
        let progress = |executed_lots, actual_commission| {
            (
                request,
                Some(ActiveCashProgress {
                    executed_lots,
                    actual_commission,
                }),
            )
        };
        let cut = CashCut {
            requests: vec![request],
            pending: vec![progress(1, None)],
            balance,
        };
        let commission = ExactMoney {
            amount_nanos: 160_000_000,
            currency: Currency::RUB(),
        };
        assert!(cut.matches(&[request], &[progress(1, None)], &balance));
        assert!(!cut.matches(&[request], &[progress(2, None)], &balance));
        assert!(!cut.matches(&[request], &[progress(1, Some(commission))], &balance));
        assert!(!cut.matches(&[request], &[], &balance));
    }
    #[rstest::rstest]
    fn recovery_rotation_does_not_starve_later_unsettled_orders() {
        let cursor = Cell::new(0);
        // Index 0 stays unresolved (including a failed RPC); index 1 is already
        // verified; index 2 must still be selected to reconcile its final fees.
        assert_eq!(next_recovery_target(3, &cursor, |i| i != 1), Some(0));
        assert_eq!(next_recovery_target(3, &cursor, |i| i != 1), Some(2));
        assert_eq!(next_recovery_target(3, &cursor, |i| i != 1), Some(0));
        assert_eq!(next_recovery_target(3, &cursor, |_| false), None);
        assert_eq!(next_recovery_target(3, &cursor, |i| i == 2), Some(2));
        cursor.set(127);
        assert_eq!(next_recovery_target(2, &cursor, |_| true), Some(1));
        cursor.set(0);
        assert_eq!(next_recovery_target(130, &cursor, |i| i == 129), Some(129));
        assert_eq!(next_recovery_target(0, &cursor, |_| true), None);
        assert_eq!(cursor.get(), 0);
    }

    #[rstest::rstest]
    fn automatic_worker_lease_is_exclusive_and_released() {
        let busy = Arc::new(AtomicBool::new(false));
        let first = acquire(&busy).unwrap();
        assert!(acquire(&busy).is_none());
        drop(first);
        assert!(acquire(&busy).is_some());
    }
}

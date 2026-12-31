//! Serialize independent limits through the same admission path as single orders.

use std::{collections::VecDeque, fmt::Debug};

use nautilus_model::{
    enums::TimeInForce,
    events::{OrderFilled, OrderInitialized},
    identifiers::StrategyId,
};

use super::*;
use crate::{
    execution::SubmissionRisk,
    order_list::{
        ActiveList, ListAdmission, ListStop, check_waiting, prepare_within_budget, until_cancel,
    },
    orders::{DerivativeRelease, command_time_left, submission_time},
};

// Netting reuses the position ID after a close. Bind a waiting exit to
// the original opening order and the actual fills in that position.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct DerivativeOpening {
    init: UUID4,
    status: OrderStatus,
    reduce_only: bool,
    fills: Vec<OrderFilled>,
    additions: Vec<Self>,
}

impl DerivativeOpening {
    pub(super) fn for_reduction(
        cache: &Cache,
        entry: &OrderAny,
        requested_at: UnixNanos,
    ) -> anyhow::Result<Option<Self>> {
        if !matches!(
            cache
                .instrument(&entry.instrument_id())
                .context("missing reduction instrument")?,
            InstrumentAny::FuturesContract(_) | InstrumentAny::OptionContract(_)
        ) {
            return Ok(None);
        }
        // A netting identifier can be reused after a position is closed.
        anyhow::ensure!(
            entry.ts_last() <= requested_at,
            "derivative reduction predates its entry"
        );
        let mut opening = Self::capture(cache, entry)?;
        let target = entry.position_id().context("missing derivative position")?;
        let position = cache
            .position(&target)
            .context("missing derivative opening")?;
        let client = cache
            .client_id(&entry.client_order_id())
            .context("missing derivative route")?;
        // Inspect only this lifetime of the position. Older orders may
        // share its netting ID, and previous reductions do not add exposure.
        anyhow::ensure!(
            position.opening_order_id == entry.client_order_id()
                && entry.is_closed()
                && !entry.is_reduce_only(),
            "unsettled or changed derivative opening"
        );
        let mut seen = std::collections::HashSet::from([entry.client_order_id()]);
        for fill in &position.events {
            if fill.order_side != entry.order_side() || !seen.insert(fill.client_order_id) {
                continue;
            }
            let peer = cache.try_order_owned(&fill.client_order_id)?;
            anyhow::ensure!(
                peer.is_closed()
                    && !peer.is_reduce_only()
                    && peer.ts_last() <= requested_at
                    && peer.account_id() == entry.account_id()
                    && peer.strategy_id() == entry.strategy_id()
                    && peer.trader_id() == entry.trader_id()
                    && peer.instrument_id() == entry.instrument_id()
                    && peer.position_id() == Some(target)
                    && cache.position_id(&fill.client_order_id) == Some(&target)
                    && peer.order_side() == entry.order_side()
                    && cache.client_id(&fill.client_order_id) == Some(client),
                "unsettled, foreign or later derivative addition"
            );
            opening.additions.push(Self::capture(cache, &peer)?);
        }
        Ok(Some(opening))
    }

    pub(super) fn recovered_contract(
        cache: &Cache,
        entry: &OrderAny,
        cycle: &Position,
    ) -> anyhow::Result<Self> {
        Self::capture_position(
            cache,
            entry,
            Some(cycle),
            entry.status() == OrderStatus::PartiallyFilled,
        )
    }

    fn capture(cache: &Cache, entry: &OrderAny) -> anyhow::Result<Self> {
        Self::capture_position(cache, entry, None, false)
    }

    fn capture_position(
        cache: &Cache,
        entry: &OrderAny,
        cycle: Option<&Position>,
        partial: bool,
    ) -> anyhow::Result<Self> {
        let target = entry.position_id().context("missing derivative position")?;
        let position = cache
            .position(&target)
            .context("missing derivative opening")?;
        let mut fills = Vec::new();

        for event in entry.events_ref() {
            match event {
                OrderEventAny::Filled(fill) => {
                    let fragments = position.fill_fragments(entry.client_order_id(), fill.trade_id);
                    let [fragment] = fragments.as_slice() else {
                        anyhow::bail!("expected one derivative opening fill fragment");
                    };
                    // Settlement can attach the final fee to the position
                    // while the original order event remains immutable.
                    let mut settled = fill.clone();
                    if settled.commission.is_none() {
                        settled.commission = fragment.commission;
                    }
                    anyhow::ensure!(
                        settled.commission.is_none() == partial
                            && &settled == *fragment
                            && settled.position_id == Some(target)
                            && settled.client_order_id == entry.client_order_id()
                            && settled.instrument_id == entry.instrument_id()
                            && settled.order_side == entry.order_side()
                            && Some(settled.account_id) == entry.account_id()
                            && settled.trader_id == entry.trader_id()
                            && settled.strategy_id == entry.strategy_id(),
                        "derivative opening fill differs from position"
                    );
                    fills.push(settled);
                }
                OrderEventAny::FillVoided(_) => {
                    anyhow::bail!("corrected derivative entry requires reconciliation")
                }
                _ => {}
            }
        }
        anyhow::ensure!(!fills.is_empty(), "missing derivative opening fills");
        anyhow::ensure!(
            cycle
                .unwrap_or(&position)
                .events
                .iter()
                .filter(|fill| fill.client_order_id == entry.client_order_id())
                .eq(&fills),
            "recovered position events differ from the original contract fills"
        );
        Ok(Self {
            init: entry.init_id(),
            status: entry.status(),
            reduce_only: entry.is_reduce_only(),
            fills,
            additions: Vec::new(),
        })
    }

    pub(super) fn verify(
        &self,
        reports: &[OrderStatusReport],
        facts: &[ExecutionFillFact],
    ) -> anyhow::Result<()> {
        let first = self.fills.first().context("missing opening trade")?;
        let matches =
            |id, venue| id == Some(first.client_order_id) || venue == first.venue_order_id;
        let mut orders = reports
            .iter()
            .filter(|row| matches(row.client_order_id, row.venue_order_id));
        let report = orders.next().context("missing derivative opening report")?;
        anyhow::ensure!(
            orders.next().is_none()
                && report.order_status == self.status
                && report.reduce_only == self.reduce_only,
            "ambiguous or changed derivative opening status"
        );
        let trades: Vec<_> = facts
            .iter()
            .filter(|row| matches(row.client_order_id, row.venue_order_id))
            .cloned()
            .collect();
        let mut expected = crate::recovery::broker_fact_prefix(report, &trades)?;
        for fill in &self.fills {
            let fact = expected
                .remove(&fill.trade_id)
                .context("missing or duplicate derivative opening trade")?;
            crate::recovery::verify_active_fill(fill, fact)?;
        }
        anyhow::ensure!(expected.is_empty(), "unexpected derivative opening trade");

        for addition in &self.additions {
            addition.verify(reports, facts)?;
        }
        Ok(())
    }
}

// Keep the native command intact for cancellation, journal identity and
// synchronization. Only the broker preparation uses the resolved copy.
struct DerivativeTarget {
    command: Arc<SubmitOrder>,
    entry: Option<OrderAny>,
    opening: Option<DerivativeOpening>,
}

impl DerivativeTarget {
    fn resolve(
        cache: &Cache,
        client: ClientId,
        account: AccountId,
        cmd: &SubmitOrder,
    ) -> anyhow::Result<Self> {
        crate::order_list::check_unsubmitted(cache, client, cmd)?;
        let cached = cache.try_order_owned(&cmd.client_order_id)?;
        let mut command = cmd.clone();
        let entry = resolve_class_target(&mut command, &cached, cache, client, account, &[])?;
        let instruction = PreparedOrder::check_command(&command, cmd.instrument_id, clock())?;
        anyhow::ensure!(
            cmd.position_id.is_some()
                && (instruction == OrderInstruction::LimitIoc
                    || instruction == OrderInstruction::LimitDay
                        && entry.is_none()
                        && cached.order_side() == OrderSide::Buy),
            "expected a targeted IOC limit or DAY entry"
        );

        Ok(Self {
            command: Arc::new(command),
            opening: entry
                .as_ref()
                .map(|order| {
                    DerivativeOpening::for_reduction(cache, order, cmd.ts_init)?
                        .context("expected derivative opening")
                })
                .transpose()?,
            entry,
        })
    }
}

struct Snapshot {
    trigger: Option<Box<DerivativeRelease>>,
    opening: Option<DerivativeOpening>,
    derivative_target: Option<DerivativeTarget>,
    other: HashMap<InstrumentId, Decimal>,
    delivery_entry: Option<OrderAny>,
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
        anyhow::ensure!(
            !cache.has_orders_inflight(None, None, None, Some(&account), None),
            "unresolved class submission peer"
        );
        let mut peers = Vec::new();

        for peer in cache.orders_open_refs(None, None, None, Some(&account), None) {
            let peer_id = peer.client_order_id();
            anyhow::ensure!(
                cache.client_id(&peer_id) == Some(&client)
                    && !peer.has_pending_quantity_upsizes()
                    && peer.strategy_id() == cmd.strategy_id
                    && matches!(
                        peer.status(),
                        OrderStatus::Accepted | OrderStatus::PartiallyFilled
                    ),
                "class peer outside stable native strategy inventory"
            );
            peers.push(cache.try_order_owned(&peer_id)?);
        }
        let other = other_inventory(cache, cmd.trader_id, account, cmd.instrument_id)?;
        let positions = cache.positions(None, Some(&cmd.instrument_id), None, Some(&account), None);
        let units = positions
            .iter()
            .try_fold(Decimal::ZERO, |total, position| {
                total
                    .checked_add(position.signed_qty)
                    .context("class position overflow")
            })?;

        if matches!(
            cache.instrument(&cmd.instrument_id),
            Some(InstrumentAny::FuturesContract(_) | InstrumentAny::OptionContract(_))
        ) {
            verify_derivative_inventory(
                cache,
                (client, account),
                &positions,
                cmd.trader_id,
                cmd.instrument_id,
                cmd.strategy_id,
                cmd.client_order_id,
            )?;
        }
        let delivery_entry = if cmd.order_init.order_side == OrderSide::Sell
            && is_delivery(cache, cmd.instrument_id)
        {
            let order = cache.try_order_owned(&cmd.client_order_id)?;
            delivery_sale_entry(cache, client, account, &order, units)?
        } else {
            None
        };
        Ok(Self {
            opening: None,
            derivative_target: None,
            trigger: None,
            other,
            delivery_entry,
            peers,
            state: native
                .last_event()
                .context("missing native account state")?,
            balances: native.balances().into_values().collect(),
            units,
        })
    }

    fn bind_target(&mut self, mut target: DerivativeTarget) -> anyhow::Result<()> {
        // An explicit opening must start flat across the account. A position
        // held outside the strategy must not turn it into a cover or an add.
        if target.entry.is_none() {
            anyhow::ensure!(
                self.units.is_zero()
                    && self
                        .peers
                        .iter()
                        .all(|peer| peer.instrument_id() != target.command.instrument_id),
                "targeted entry requires a flat contract without working orders"
            );
        }
        anyhow::ensure!(
            target.command.order_init.time_in_force != TimeInForce::Ioc || self.peers.is_empty(),
            "working order during targeted IOC"
        );
        self.opening = target.opening.take();
        self.derivative_target = Some(target);
        Ok(())
    }

    fn verify_queued_opening(&self, expected: Option<&DerivativeOpening>) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.opening.as_ref() == expected,
            "queued IOC opening changed before dispatch"
        );
        Ok(())
    }

    fn verify(&self, cut: &ClassCut) -> anyhow::Result<()> {
        cut.verify_evidence(&self.state)?;
        if let Some(opening) = self.opening.as_ref() {
            opening.verify(&cut.orders, &cut.facts)?;
        }

        if let Some(entry) = &self.delivery_entry {
            verify_class_entry(entry, &cut.orders)?;
        }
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
    prior_filled: Decimal,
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
        journal: &crate::order_journal::OrderJournal,
    ) -> anyhow::Result<Snapshot> {
        let wait = command_time_left(next.ts_init, clock(), max_age)?;
        let order = journal
            .order(prior.command_id)
            .context("missing prior class submission")?;
        let observed = journal
            .latest(prior.command_id)
            .context("missing prior class observation")?;
        anyhow::ensure!(
            order.client_order_id() == prior.client_order_id
                && order.instrument() == prior.instrument_id,
            "prior class submission changed"
        );
        let prior_filled = Decimal::from(order.native_units(observed.lots_executed)?);
        let (reply, receive) = tokio::sync::oneshot::channel();
        *self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("list snapshot lock poisoned"))? = Some(PendingLeg {
            prior_filled,
            prior,
            next,
            reply,
        });
        tokio::time::timeout(wait, receive).await??
    }

    pub(super) fn answer(
        &self,
        view: &CacheView,
        client: ClientId,
        account: AccountId,
    ) -> anyhow::Result<bool> {
        let mut slot = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("list snapshot lock poisoned"))?;
        let Some(waiting) = slot.as_ref() else {
            return Ok(false);
        };

        if waiting.reply.is_closed() {
            slot.take();
            return Ok(false);
        }

        // The timer can run before the queued submission or acceptance is
        // applied. Only wait for the exact prior leg on the original route.
        let cache = view.try_borrow()?;
        let cmd = &waiting.prior;
        let immediate = matches!(
            cmd.order_init.time_in_force,
            TimeInForce::Ioc | TimeInForce::Fok
        );

        if cache.client_id(&cmd.client_order_id) == Some(&client)
            && cache.order(&cmd.client_order_id).is_some_and(|order| {
                // A terminal broker report can produce several native fill
                // events. Wait for all of them before reading the next wallet.
                // A DAY status may arrive before its confirmed trades. Do not
                // capture positions from the acceptance alone in that interval.
                if (immediate || order.filled_qty().as_decimal() < waiting.prior_filled)
                    && matches!(
                        order.status(),
                        OrderStatus::Accepted | OrderStatus::PartiallyFilled
                    )
                {
                    return order.init_event() == &cmd.order_init
                        && order.account_id() == Some(account)
                        && order.venue_order_id().is_some();
                }
                order.init_event() == &cmd.order_init
                    && order.venue_order_id().is_none()
                    && order.filled_qty().is_zero()
                    && match order.last_event() {
                        OrderEventAny::Initialized(_) => {
                            order.status() == OrderStatus::Initialized
                                && order.account_id().is_none()
                        }
                        OrderEventAny::Submitted(event) => {
                            order.status() == OrderStatus::Submitted
                                && order.account_id() == Some(account)
                                && event.causation_id == Some(cmd.order_init.event_id)
                        }
                        _ => false,
                    }
            })
        {
            return Ok(true);
        }
        let pending = slot.take().context("missing pending list leg")?;
        drop(slot);
        let result = (|| {
            let prior = cache.try_order_owned(&pending.prior.client_order_id)?;
            anyhow::ensure!(
                prior.init_event() == &pending.prior.order_init
                    && prior.account_id() == Some(account)
                    && cache.client_id(&prior.client_order_id()) == Some(&client)
                    && prior.venue_order_id().is_some()
                    && (prior.status() == OrderStatus::Filled
                        || !immediate
                            && matches!(
                                prior.status(),
                                OrderStatus::Accepted | OrderStatus::PartiallyFilled
                            )
                        || pending.next.order_init.order_list_id.is_none()
                            && prior.status() == OrderStatus::Canceled),
                "previous list leg has not reached native execution"
            );
            anyhow::ensure!(
                prior.time_in_force() != TimeInForce::Fok
                    || prior.status() != OrderStatus::Canceled
                    || prior.filled_qty().is_zero(),
                "canceled FOK has executed quantity"
            );
            let mut snapshot = Snapshot::capture(&cache, client, account, &pending.next)?;
            if pending.next.position_id.is_some() {
                snapshot.bind_target(DerivativeTarget::resolve(
                    &cache,
                    client,
                    account,
                    &pending.next,
                )?)?;
            } else {
                check_waiting(&cache, client, &pending.next)?;
            }
            Ok(snapshot)
        })();
        let _ = pending.reply.send(result);
        Ok(true)
    }
}

// A worker holds the sole command permit through the whole burst. Closing
// under the same lock as enqueue prevents losing a command when it exits.
type WaitingOrder = (
    Arc<SubmitOrder>,
    Arc<ListAdmission>,
    Option<DerivativeOpening>,
);
type WaitingOrders = Mutex<Option<VecDeque<WaitingOrder>>>;

#[derive(Debug)]
struct Registration {
    tif: TimeInForce,
    side: OrderSide,
    strategy: StrategyId,
    instrument: InstrumentId,
    init: UUID4,
    command: UUID4,
    cancellation: ActiveList,
}

impl Registration {
    fn new(cmd: &SubmitOrder) -> Self {
        Self {
            tif: cmd.order_init.time_in_force,
            side: cmd.order_init.order_side,
            strategy: cmd.strategy_id,
            instrument: cmd.instrument_id,
            init: cmd.order_init.event_id,
            command: cmd.command_id,
            cancellation: ActiveList::default(),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct SubmissionQueue {
    pub(super) receipts: Option<(ClientId, crate::order_journal::QueueWriter)>,
    waiting: RefCell<Weak<WaitingOrders>>,
    cancellations: RefCell<HashMap<ClientOrderId, Registration>>,
}

impl SubmissionQueue {
    fn start(
        &self,
        first: &Arc<SubmitOrder>,
    ) -> anyhow::Result<(Arc<WaitingOrders>, Arc<ListAdmission>)> {
        let waiting = Arc::new(Mutex::new(Some(VecDeque::new())));
        let mut cancellations = self.cancellations.borrow_mut();
        cancellations.clear();
        let active = cancellations
            .entry(first.client_order_id)
            .or_insert_with(|| Registration::new(first))
            .cancellation
            .register(std::slice::from_ref(first))?;
        if let Some((client, writer)) = &self.receipts {
            writer.retain(*client, first)?;
        }
        *self.waiting.borrow_mut() = Arc::downgrade(&waiting);
        Ok((waiting, active))
    }

    fn enqueue(&self, environment: Environment, cmd: Arc<SubmitOrder>) -> anyhow::Result<()> {
        let side = cmd.order_init.order_side;
        let tif = cmd.order_init.time_in_force;
        self.enqueue_if(cmd, None, false, |prior| {
            prior.side == side
                || environment == Environment::Sandbox
                    && prior.tif == TimeInForce::Day
                    && tif == TimeInForce::Day
        })
    }

    fn enqueue_derivative(
        &self,
        environment: Environment,
        cmd: Arc<SubmitOrder>,
        opening: Option<DerivativeOpening>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            environment == Environment::Sandbox
                && cmd.order_init.time_in_force == TimeInForce::Ioc
                && cmd.order_init.reduce_only == opening.is_some(),
            "expected sandbox derivative IOC"
        );
        self.enqueue_if(cmd, opening, false, |prior| prior.tif == TimeInForce::Ioc)
    }

    fn enqueue_derivative_day(
        &self,
        environment: Environment,
        cmd: Arc<SubmitOrder>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            environment == Environment::Sandbox
                && cmd.order_init.time_in_force == TimeInForce::Day
                && cmd.order_init.order_side == OrderSide::Buy,
            "expected sandbox derivative DAY purchase"
        );
        let instrument = cmd.instrument_id;
        self.enqueue_if(cmd, None, true, |prior| {
            // Only the combined writer can retain both instructions. The
            // queue waits for terminal IOC state before a DAY purchase.
            prior.tif == TimeInForce::Day && prior.side == OrderSide::Buy
                || prior.tif == TimeInForce::Ioc && prior.instrument != instrument
        })
    }

    fn enqueue_if(
        &self,
        cmd: Arc<SubmitOrder>,
        opening: Option<DerivativeOpening>,
        allow_same_instrument: bool,
        compatible: impl Fn(&Registration) -> bool,
    ) -> anyhow::Result<()> {
        let waiting = self
            .waiting
            .borrow()
            .upgrade()
            .context("class command lane unavailable")?;
        let mut slot = waiting
            .lock()
            .map_err(|_| anyhow::anyhow!("class submission queue lock poisoned"))?;
        let queue = slot.as_mut().context("class submission queue closed")?;
        let mut cancellations = self.cancellations.borrow_mut();
        anyhow::ensure!(
            !cancellations.contains_key(&cmd.client_order_id)
                && (!allow_same_instrument
                    || cancellations.len() < crate::automatic_recovery::MAX_PENDING_ORDERS)
                && cancellations
                    .values()
                    .all(|prior| prior.strategy == cmd.strategy_id
                        && compatible(prior)
                        && (allow_same_instrument || prior.instrument != cmd.instrument_id)
                        && prior.init != cmd.order_init.event_id
                        && prior.command != cmd.command_id),
            "duplicate class listing or incompatible submission"
        );
        let registration = Registration::new(&cmd);
        let active = registration
            .cancellation
            .register(std::slice::from_ref(&cmd))?;
        if let Some((client, writer)) = &self.receipts {
            writer.retain(*client, &cmd)?;
        }
        cancellations.insert(cmd.client_order_id, registration);
        queue.push_back((cmd, active, opening));
        Ok(())
    }

    pub(super) fn interrupt_local(
        &self,
        cache: &Cache,
        client: ClientId,
        cmd: &CancelOrder,
    ) -> anyhow::Result<bool> {
        self.cancellations
            .borrow()
            .get(&cmd.client_order_id)
            .map_or(Ok(false), |active| {
                active.cancellation.interrupt_local(cache, client, cmd)
            })
    }

    pub(super) fn interrupt_all(
        &self,
        cache: &Cache,
        client: ClientId,
        cmd: &CancelAllOrders,
    ) -> anyhow::Result<bool> {
        let mut interrupted = false;

        for active in self.cancellations.borrow().values() {
            if active.instrument == cmd.instrument_id {
                interrupted |= active.cancellation.interrupt_all(cache, client, cmd)?;
            }
        }
        Ok(interrupted)
    }
}

fn next_order(
    waiting: &WaitingOrders,
    success: bool,
) -> Result<Option<WaitingOrder>, Vec<Arc<SubmitOrder>>> {
    let mut slot = waiting
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    if success && !waiting.is_poisoned() {
        let next = slot.as_mut().and_then(VecDeque::pop_front);
        if next.is_none() {
            slot.take();
        }
        Ok(next)
    } else {
        Err(slot
            .take()
            .into_iter()
            .flatten()
            .map(|(cmd, _, _)| cmd)
            .collect())
    }
}

// Inspect the original order before the emulator consumes the trigger
// and after the outgoing limit has been verified against the cache.
pub(super) fn standalone_contract_trigger(
    cache: &Cache,
    order: &OrderAny,
    mode: DerivativeMode,
) -> bool {
    let [OrderEventAny::Initialized(original), ..] = order.events_ref() else {
        return false;
    };
    original.instrument_id == order.instrument_id()
        && original.reduce_only == cache.position_id(&order.client_order_id()).is_some()
        && contract_trigger_instruction(original, mode)
}

pub(crate) fn contract_trigger_instruction(
    original: &OrderInitialized,
    mode: DerivativeMode,
) -> bool {
    use nautilus_model::enums::OrderType;

    matches!(
        original.order_type,
        OrderType::StopLimit | OrderType::LimitIfTouched | OrderType::TrailingStopLimit
    ) && original.emulation_trigger.is_some()
        && original
            .trigger_instrument_id
            .is_none_or(|id| id == original.instrument_id)
        && match original.time_in_force {
            TimeInForce::Ioc => matches!(mode, DerivativeMode::Ioc | DerivativeMode::DayAndIoc),
            TimeInForce::Day => mode.allows_day(),
            _ => false,
        }
        && if original.reduce_only {
            original.time_in_force == TimeInForce::Ioc
        } else {
            original.order_side == OrderSide::Buy
        }
        && original.order_list_id.is_none()
        && original.contingency_type.is_none()
        && original.parent_order_id.is_none()
        && original.linked_order_ids.as_ref().is_none_or(Vec::is_empty)
        && original.exec_algorithm_id.is_none()
        && original.exec_algorithm_params.is_none()
        && original.exec_spawn_id.is_none()
        && original.display_qty.is_none()
        && !original.reconciliation
        && !original.post_only
        && !original.quote_quantity
}

// Include only the purchases proved by both the journal and the native
// account. A fresh broker cut is still required during submission.
fn check_working_day_addition(
    cache: &Cache,
    owner: &SandboxOrderClient,
    client: ClientId,
    account: AccountId,
    contracts: &[VerifiedInstrument],
    cmd: &SubmitOrder,
) -> anyhow::Result<()> {
    let journal = owner.journal();
    let risk = owner
        .derivative_risk
        .as_ref()
        .context("missing DAY profile")?;
    let (requests, units) = match owner.environment() {
        Environment::Sandbox => journal.sandbox_day_preview(cmd, risk)?,
        Environment::Production => journal.working_day_preview(cmd)?,
    };
    anyhow::ensure!(
        !requests.is_empty()
            && requests.len() == cache.orders_open_count(None, None, None, Some(&account), None)
            && !cache.has_orders_inflight(None, None, None, Some(&account), None)
            && cache
                .positions_open(None, None, None, Some(&account), None)
                .is_empty(),
        "working DAY inventory differs from journal"
    );
    let balances = cache
        .account(&account)
        .context("missing DAY account")?
        .balances();
    anyhow::ensure!(balances.len() == 1, "expected one DAY wallet");
    let balance = balances
        .get(&Currency::RUB())
        .context("missing DAY RUB balance")?;

    if owner.environment() == Environment::Production {
        journal.verify_day_wallet(&requests, *balance)?;
    } else {
        // Sandbox collateral can differ from the original quote. Dispatch
        // reprices all working orders against the latest broker wallet.
        anyhow::ensure!(
            crate::execution::money_nanos(balance.free)? > risk.min_free_rub_nanos,
            "no free sandbox DAY budget"
        );
    }

    for request in requests {
        let intent = journal.order(request).context("missing DAY purchase")?;
        let state = journal.latest(request).context("missing DAY acceptance")?;
        let id = intent.client_order_id();
        let peer = cache.try_order_owned(&id)?;
        let report = reports::order_report(account, intent, state)?;
        let submitted = intent
            .retained_event(&peer)?
            .context("missing DAY submission")?;
        // Recovery can clamp a broker timestamp to the submitted event.
        let accepted = report.ts_accepted;
        anyhow::ensure!(
            contracts.iter().any(|item| intent.matches_listing(item))
                && cache.client_id(&id) == Some(&client)
                && cache.venue_order_id(&id) == Some(&report.venue_order_id)
                && cache.client_order_id(&report.venue_order_id) == Some(&id)
                && peer
                    .ts_accepted()
                    .is_some_and(|at| at == accepted || at == accepted.max(submitted.ts_event))
                && !peer.has_pending_cancel_command()
                && crate::recovery::verify_active_fact_prefix(&peer, cmd.trader_id, &report, &[])?,
            "working DAY purchase differs from native acceptance"
        );
    }
    let quantity = cmd.order_init.quantity.as_decimal();
    anyhow::ensure!(quantity.is_integer(), "fractional DAY order");
    let working = units.get(&cmd.instrument_id).copied().unwrap_or_default();
    let projected = working
        .checked_add(i64::try_from(quantity)?)
        .context("working DAY position overflow")?;
    risk.check_position(cmd.instrument_id, u64::try_from(quantity)?, projected)
}

// An initialized strategy order has no cache route yet. Resolve the
// prospective netting target without installing an order or a receipt.
pub(super) fn check_direct_contract(
    cache: &Cache,
    order: &OrderAny,
    owner: &SandboxOrderClient,
    client: ClientId,
    account: AccountId,
    contracts: &[VerifiedInstrument],
    now: UnixNanos,
) -> anyhow::Result<()> {
    use crate::provider::DerivativeBatch;

    let journal = owner.journal();
    let risk = owner
        .derivative_risk
        .as_ref()
        .context("missing contract profile")?;
    risk.validate(journal.account(), order.strategy_id(), contracts, now)?;
    let init = order.init_event();
    risk.profile.check_day(init.ts_init)?;
    risk.profile.check_day(init.ts_event)?;
    let closing = init.reduce_only;
    let production = owner.environment() == Environment::Production;
    let id = init.instrument_id;
    let target = nautilus_common::cache::netting_position_id(id, init.strategy_id);
    let mode = owner.derivative_mode;
    let addition = !closing
        && init.time_in_force == TimeInForce::Day
        && init.order_side == OrderSide::Buy
        && (owner.allows_day_addition()
            || !production
                && mode.allows_day()
                && contracts.len() > 1
                && !journal.pending().is_empty());
    anyhow::ensure!(
        !owner.contract_triggers.requires(init.order_side)
            && init.ts_init <= now
            && init.ts_event <= now
            && init.order_list_id.is_none()
            && matches!(init.time_in_force, TimeInForce::Day | TimeInForce::Ioc)
            && (mode == DerivativeMode::Standard
                || mode == DerivativeMode::DayAndIoc
                || mode == DerivativeMode::Day && init.time_in_force == TimeInForce::Day
                || (mode == DerivativeMode::Ioc || closing && owner.allows_day_reduction())
                    && init.time_in_force == TimeInForce::Ioc)
            && (addition
                || journal.pending().is_empty()
                    && !cache.has_orders_open(None, None, None, Some(&account), None))
            && journal.contract_queue_resolved(false)?,
        "direct contract route unavailable"
    );
    journal.require_consistent_executions()?;
    let item = contracts
        .iter()
        .find(|item| item.manifest.mapping.instrument == id)
        .context("missing contract reference")?;
    item.check_contract_prices(init)?;
    anyhow::ensure!(
        cache
            .orders_for_position(&target)
            .iter()
            .all(|peer| peer.is_closed()
                || addition
                    && peer.account_id() == Some(account)
                    && journal.request_for_client(peer.client_order_id()).is_some()),
        "unresolved derivative position order"
    );
    let positions = cache.positions_open(None, Some(&id), None, Some(&account), None);
    let quantity = init.quantity.as_decimal();
    let held = match positions.as_slice() {
        [] => Decimal::ZERO,
        [position] if position.id == target => position.signed_qty,
        _ => anyhow::bail!("unexpected contract inventory"),
    };
    let instruction = OrderInstruction::from_native(init.order_type, init.time_in_force)?;
    let (_, batch) =
        DerivativeBatch::native_limits(instruction, std::slice::from_ref(init), contracts)?;
    let cmd = batch
        .standalone_command()
        .context("missing direct command")?;
    journal.check_preview_identity(cmd, None)?;

    if closing {
        let entry = class_reduction_entry(order, cache, client, account, target)?;
        DerivativeOpening::for_reduction(cache, &entry, init.ts_init)?
            .context("missing derivative position history")?;

        if production {
            anyhow::ensure!(owner.contract_reductions, "contract sales disabled");

            if journal.day_group().is_some() {
                verify_settled_group_cache(cache, journal, order.trader_id(), client, account)?;
            }
            let settled = journal.settled_contract_units(&batch, None)?;
            anyhow::ensure!(
                settled
                    .get(&id)
                    .is_some_and(|units| Decimal::from(*units) == held),
                "contract position differs from journal"
            );
        }
    } else if addition {
        return check_working_day_addition(cache, owner, client, account, contracts, cmd);
    } else if production {
        anyhow::ensure!(
            init.order_side == OrderSide::Buy
                && journal.production_instrument() == Some(id)
                && cache
                    .positions_open(None, None, None, Some(&account), None)
                    .is_empty(),
            "expected flat contract opening"
        );

        if !journal.requests().is_empty() {
            anyhow::ensure!(owner.allows_contract_reopening(), "entry limit reached");
            journal.check_flat_contract_preview(cmd)?;
        }
    } else {
        anyhow::ensure!(
            (init.order_side == OrderSide::Buy && held >= Decimal::ZERO)
                || (init.time_in_force == TimeInForce::Ioc && held <= Decimal::ZERO),
            "expected an opening order or targeted reduction"
        );
    }
    let delta = if order.is_buy() { quantity } else { -quantity };
    let projected = held
        .checked_add(delta)
        .context("contract position overflow")?;
    anyhow::ensure!(projected.is_integer(), "fractional contract remainder");
    risk.check_position(id, u64::try_from(quantity)?, i64::try_from(projected)?)
}

// A trigger must stay local when the native position has already used
// the strategy's capacity. Broker funding is checked again on dispatch.
pub(super) fn check_trigger_limits(
    cache: &Cache,
    order: &OrderAny,
    risk: &crate::production_risk::ProductionDerivativeRisk,
    client: ClientId,
    account: AccountId,
    contracts: &[crate::provider::VerifiedInstrument],
) -> anyhow::Result<()> {
    let instrument = order.instrument_id();
    let lot = contracts
        .iter()
        .find(|item| item.manifest.mapping.instrument == instrument)
        .context("missing trigger contract")?
        .manifest
        .mapping
        .lot_size;
    let quantity = order.quantity().as_decimal();
    anyhow::ensure!(quantity.is_integer(), "fractional contract trigger");
    let units = u64::try_from(quantity)?;
    anyhow::ensure!(
        lot > 0 && units.is_multiple_of(u64::from(lot)),
        "contract trigger requires whole lots"
    );
    let positions = cache.positions_open(None, Some(&instrument), None, Some(&account), None);
    let held = match positions.as_slice() {
        [] => Decimal::ZERO,
        [position] => {
            verify_derivative_inventory(
                cache,
                (client, account),
                &positions,
                order.trader_id(),
                instrument,
                order.strategy_id(),
                order.client_order_id(),
            )?;
            position.signed_qty
        }
        _ => anyhow::bail!("ambiguous derivative trigger inventory"),
    };
    let delta = if order.is_buy() { quantity } else { -quantity };
    if order.is_reduce_only() {
        let target = cache
            .position_id(&order.client_order_id())
            .context("missing trigger target")?;
        anyhow::ensure!(
            positions
                .first()
                .is_some_and(|position| position.id == *target
                    && position.is_opposite_side(order.order_side()))
                && held.abs() >= quantity,
            "invalid protective order quantity"
        );
    }
    let projected = held
        .checked_add(delta)
        .context("contract trigger position overflow")?;
    anyhow::ensure!(projected.is_integer(), "fractional contract remainder");
    let projected = i64::try_from(projected)?;
    anyhow::ensure!(
        projected.unsigned_abs().is_multiple_of(u64::from(lot)),
        "contract remainder requires whole lots"
    );
    risk.check_position(instrument, units, projected)
}

// Check the original stop before consuming the trigger. In particular a
// delayed release must not cover a new position under a reused netting ID.
pub(super) fn protective_opening(
    cache: &Cache,
    order: &OrderAny,
    client: ClientId,
    account: AccountId,
) -> anyhow::Result<DerivativeOpening> {
    let target =
        nautilus_common::cache::netting_position_id(order.instrument_id(), order.strategy_id());
    let id = order.client_order_id();
    let Some(OrderEventAny::Initialized(original)) = order.events_ref().first() else {
        anyhow::bail!("missing protective order initialization");
    };
    anyhow::ensure!(
        original.reduce_only
            && original.emulation_trigger.is_some()
            && cache.position_id(&id) == Some(&target)
            && cache
                .orders_for_position(&target)
                .iter()
                .all(|peer| { peer.client_order_id() == id || peer.is_closed() }),
        "protective order requires an exclusive netting target"
    );
    let positions = cache.positions_open(
        None,
        Some(&order.instrument_id()),
        None,
        Some(&account),
        None,
    );
    verify_derivative_inventory(
        cache,
        (client, account),
        &positions,
        order.trader_id(),
        order.instrument_id(),
        order.strategy_id(),
        id,
    )?;
    let entry = class_reduction_entry(order, cache, client, account, target)?;
    DerivativeOpening::for_reduction(cache, &entry, original.ts_init)?
        .context("missing protective derivative entry")
}

impl ClassExecutionClient {
    fn resolve_standalone(
        &self,
        cache: &Cache,
        cmd: &mut SubmitOrder,
        mode: DerivativeMode,
        snapshot: &mut Snapshot,
    ) -> anyhow::Result<(Option<UUID4>, Option<OrderAny>, UnixNanos)> {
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
            cache,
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
        // Production reduction pricing needs the original target and reduce-only flag.
        if release.is_some()
            && cmd.order_init.reduce_only
            && self.contract_triggers.requires(OrderSide::Sell)
        {
            anyhow::ensure!(
                snapshot.peers.is_empty()
                    && cmd.order_init.reduce_only
                    && cmd.position_id == cache.position_id(&cmd.client_order_id).copied()
                    && standalone_contract_trigger(cache, &order, mode),
                "expected an exclusive protective contract release"
            );
            crate::bracket::verify_netting_route(
                cmd,
                &order,
                cache,
                self.id,
                self.account,
                cmd.position_id
                    .context("missing protective contract target")?,
                |_| false,
            )?;
            snapshot.opening = Some(protective_opening(cache, &order, self.id, self.account)?);
            snapshot.trigger = Some(DerivativeRelease::capture(&order)?);
            return Ok((release, None, submission_time(cmd, &order, release)?));
        }
        let entry =
            resolve_class_target(cmd, &order, cache, self.id, self.account, &snapshot.peers)?;
        anyhow::ensure!(
            snapshot.peers.is_empty() || (entry.is_none() && release.is_none()),
            "linked class order requires exclusive admission"
        );

        anyhow::ensure!(
            !self.scope.multiple_contracts()
                || release.is_none()
                || standalone_contract_trigger(cache, &order, mode)
                    && matches!(
                        PreparedOrder::check_command(cmd, cmd.instrument_id, clock())?,
                        OrderInstruction::LimitIoc | OrderInstruction::LimitDay
                    ),
            "expected a standalone derivative IOC exit or IOC or DAY purchase release"
        );

        if release.is_some() && self.scope.is_derivative() {
            snapshot.trigger = Some(DerivativeRelease::capture(&order)?);
        }

        if let Some(entry) = &entry {
            snapshot.opening = if release.is_some() && self.scope.is_derivative() {
                Some(protective_opening(cache, &order, self.id, self.account)?)
            } else {
                DerivativeOpening::for_reduction(cache, entry, cmd.ts_init)?
            };
        }
        Ok((release, entry, submission_time(cmd, &order, release)?))
    }

    pub(super) fn list_commands(&self, cmd: &SubmitOrderList) -> anyhow::Result<Vec<SubmitOrder>> {
        let cache = self.cache.try_borrow()?;
        crate::order_list::list_commands(
            &cache,
            self.client.environment(),
            self.id,
            self.trader,
            self.scope
                .listing(cmd.instrument_id)?
                .manifest
                .mapping
                .instrument,
            cmd,
        )
    }

    pub(super) fn submit_commands(
        &self,
        mut commands: Vec<SubmitOrder>,
        list: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!self.submission_disabled(), "class recovery is read-only");
        anyhow::ensure!(
            !self.delivery_enabled || !list && commands.len() == 1,
            "production delivery lists disabled"
        );

        let mode = match self.derivative_mode {
            DerivativeMode::Day
                if self.contract_reductions
                    && commands
                        .first()
                        .is_some_and(|cmd| cmd.order_init.reduce_only) =>
            {
                DerivativeMode::Ioc
            }
            DerivativeMode::DayAndIoc => {
                match commands.first().map(|cmd| cmd.order_init.time_in_force) {
                    Some(TimeInForce::Day) => DerivativeMode::Day,
                    Some(TimeInForce::Ioc) => DerivativeMode::Ioc,
                    _ => anyhow::bail!("expected sandbox derivative DAY or IOC"),
                }
            }
            other => other,
        };

        if mode == DerivativeMode::Ioc {
            use nautilus_model::enums::OrderType;
            anyhow::ensure!(
                !list
                    && commands.len() == 1
                    && commands[0].order_init.order_type == OrderType::Limit
                    && commands[0].order_init.time_in_force == TimeInForce::Ioc
                    && commands[0].order_init.order_list_id.is_none(),
                "multiple contracts require a standalone IOC limit"
            );
        }

        if mode == DerivativeMode::Day {
            anyhow::ensure!(
                (list || commands.len() == 1)
                    && commands.iter().all(|cmd| {
                        cmd.order_init.order_side == OrderSide::Buy
                            && cmd.order_init.time_in_force == TimeInForce::Day
                            && cmd.order_init.order_list_id.is_some() == list
                            && (!list || cmd.position_id.is_none() && !cmd.order_init.reduce_only)
                    }),
                "multiple contracts require independent DAY purchases"
            );
        }
        let command = reserve_command(&self.commands);
        anyhow::ensure!(
            self.admission.state() == ClassAdmission::Ready,
            "class command lane unavailable"
        );
        let cmd = commands.first_mut().context("empty class submission")?;
        anyhow::ensure!(
            cmd.trader_id == self.trader
                && self.scope.listing(cmd.instrument_id).is_ok()
                && cmd.client_id.is_none_or(|id| id == self.id),
            "class command scope mismatch"
        );
        let cache = self.cache.try_borrow()?;
        self.interrupted_releases
            .try_borrow()?
            .require_clear(&cache, self.account)?;
        let production_contract = self.observes_production_derivative();
        let closing = production_contract && cmd.order_init.reduce_only;
        if production_contract {
            anyhow::ensure!(
                !list
                    && self
                        .derivative_cancel_profile
                        .as_ref()
                        .is_some_and(|profile| profile.strategy_id == cmd.strategy_id)
                    && (self.scope.instrument() == cmd.instrument_id
                        || self.derivative_mode == DerivativeMode::Day
                            && self.local_contracts.active())
                    && matches!(mode, DerivativeMode::Day | DerivativeMode::Ioc),
                "expected one production contract order"
            );

            if self.contract_triggers.requires(cmd.order_init.order_side) {
                let order = cache.try_order_owned(&cmd.client_order_id)?;
                let owner = self.owner()?.try_lock()?;
                anyhow::ensure!(
                    self.contract_triggers.requires(order.order_side())
                        && closing == order.is_reduce_only()
                        && closing == cmd.position_id.is_some()
                        && closing == self.local_contracts.active()
                        && owner.contract_triggers == self.contract_triggers
                        && owner.journal().requests().is_empty() != closing
                        && owner.journal().pending().is_empty()
                        && owner.journal().production_scope().len() == 1
                        && owner.journal().contract_queue_resolved(false)?
                        && order.status() == OrderStatus::Released
                        && standalone_contract_trigger(&cache, &order, mode)
                        && (closing && self.contract_reductions
                            || !closing
                                && cache
                                    .positions_open(None, None, None, Some(&self.account), None)
                                    .is_empty()),
                    "expected an isolated contract release"
                );
            } else if closing {
                anyhow::ensure!(
                    self.local_contracts.active() && self.contract_reductions,
                    "contract sales disabled"
                );
                crate::provider::DerivativeBatch::reduction(cmd, self.scope.instruments())?;
                crate::order_list::check_unsubmitted(&cache, self.id, cmd)?;
            } else {
                if self.local_contracts.active() {
                    let owner = self.owner()?.try_lock()?;
                    if owner.allows_day_addition() {
                        check_working_day_addition(
                            &cache,
                            &owner,
                            self.id,
                            self.account,
                            self.scope.instruments(),
                            cmd,
                        )?;
                    } else {
                        anyhow::ensure!(
                            owner.allows_contract_reopening(),
                            "contract entry limit reached"
                        );
                        owner.journal().check_flat_contract_preview(cmd)?;
                    }
                }
                check_waiting(&cache, self.id, cmd)?;
                crate::provider::DerivativeBatch::purchase(cmd, self.scope.instruments())?;
            }
        }
        let selected = self.scope.select(cmd.instrument_id)?;
        // Released exits retain their original trigger history and require
        // exclusive admission. They must never enter the independent queue.
        let derivative_target = if matches!(mode, DerivativeMode::Ioc | DerivativeMode::Day)
            && (cmd.position_id.is_some() || cmd.order_init.reduce_only)
            && cache.try_order(&cmd.client_order_id)?.status() != OrderStatus::Released
        {
            Some(DerivativeTarget::resolve(
                &cache,
                self.id,
                self.account,
                cmd,
            )?)
        } else {
            None
        };
        // Production orders need an exclusive DirectAdmission before repricing.
        let independent = !production_contract
            && (derivative_target.is_some()
                || !list
                    && !self.scope.listings.is_empty()
                    && cmd.position_id.is_none()
                    && cmd.order_init.order_list_id.is_none()
                    && matches!(cmd.order_init.order_side, OrderSide::Buy | OrderSide::Sell)
                    && cmd.order_init.exec_algorithm_id.is_none()
                    && cmd.order_init.trigger_instrument_id.is_none()
                    && check_waiting(&cache, self.id, cmd).is_ok());

        if command.is_err() && independent {
            command_time_left(cmd.ts_init, clock(), self.scope.max_age_ns)?;
            let cmd = Arc::new(cmd.clone());
            let mut submissions = self.submissions.borrow_mut();

            if mode == DerivativeMode::Ioc {
                self.submission_queue.enqueue_derivative(
                    self.client.environment(),
                    Arc::clone(&cmd),
                    derivative_target.and_then(|target| target.opening),
                )?;
            } else if mode == DerivativeMode::Day {
                self.submission_queue
                    .enqueue_derivative_day(self.client.environment(), Arc::clone(&cmd))?;
            } else {
                self.submission_queue
                    .enqueue(self.client.environment(), Arc::clone(&cmd))?;
            }
            submissions.push(Arc::downgrade(&cmd));
            return Ok(());
        }
        let command = command?;
        let original = (!list && !independent).then(|| Arc::new(cmd.clone()));
        let mut snapshot = Snapshot::capture(&cache, self.id, self.account, cmd)?;
        anyhow::ensure!(
            mode != DerivativeMode::Ioc || snapshot.peers.is_empty(),
            "working order during derivative IOC"
        );
        let (release_id, entry, command_at) = if list {
            (None, None, cmd.ts_init)
        } else if let Some(target) = derivative_target {
            snapshot.bind_target(target)?;
            (None, None, cmd.ts_init)
        } else {
            self.resolve_standalone(&cache, cmd, mode, &mut snapshot)?
        };

        if self.contract_triggers.requires(cmd.order_init.order_side) {
            anyhow::ensure!(
                release_id.is_some() && snapshot.trigger.is_some(),
                "missing contract trigger"
            );
            cmd.ts_init = command_at;
            if closing {
                crate::provider::DerivativeBatch::reduction(cmd, self.scope.instruments())?;
            } else {
                crate::provider::DerivativeBatch::purchase(cmd, self.scope.instruments())?;
            }
        }

        if mode == DerivativeMode::Day {
            anyhow::ensure!(
                production_contract || independent || list || release_id.is_some(),
                "DAY requires an independent unlinked purchase"
            );
        }

        let bond_accrued = if selected.verified.manifest.family == InstrumentFamily::Bond {
            Some(self.with_bond_terms(
                cmd.instrument_id,
                cmd.trader_id,
                cmd.client_id,
                |issue, _| {
                    issue.require_bond_window(command_at, clock())?;
                    issue.bond_accrued()
                },
            )?)
        } else {
            None
        };
        let sender = try_get_exec_event_sender().context("missing execution sender")?;

        if closing {
            anyhow::ensure!(
                snapshot.opening.is_some() && snapshot.units > Decimal::ZERO,
                "expected a local long position"
            );
            let owner = self.owner()?.try_lock()?;
            let journal = owner.journal();
            if journal.day_group().is_some() {
                verify_settled_group_cache(&cache, journal, cmd.trader_id, self.id, self.account)?;
            }
            journal.retain_admission(
                &cache,
                self.id,
                original.as_deref().unwrap_or(cmd),
                &selected.verified,
            )?;
        } else if snapshot.trigger.is_some()
            && let Some(released) = &original
            && released.order_init.order_list_id.is_none()
            && released.order_init.contingency_type.is_none()
            && released.order_init.parent_order_id.is_none()
            && released.order_init.exec_algorithm_id.is_none()
        {
            self.admission_writer
                .retain_release(&cache, self.id, released, &selected.verified)?;
        } else if !list && !independent && release_id.is_none() {
            self.admission_writer
                .retain_admission(&cache, self.id, cmd, &selected.verified)?;
        }

        if list {
            self.admission_writer.retain_list_admission(
                &cache,
                self.id,
                &commands,
                &selected.verified,
            )?;
        }
        drop(cache);
        let commands: Vec<_> = commands.into_iter().map(Arc::new).collect();
        let command = Arc::new(command);
        // An accepted DAY order may need cancellation while the worker is
        // still handling the next purchase. Only cancellations share this
        // permit. The owner lock serializes broker requests and journal reads.
        if list || self.derivative_mode.allows_day() {
            self.cancellations.share_list(&command);
        }
        let (waiting, active) = if independent {
            let (waiting, active) = self.submission_queue.start(&commands[0])?;
            (Some(waiting), Some(active))
        } else {
            let active = if list {
                Some(self.active_list.register(&commands)?)
            } else if let Some(original) = original.filter(|_| release_id.is_none()) {
                Some(self.active_list.register(&[original])?)
            } else {
                None
            };
            (None, active)
        };
        let mut batch = Batch {
            release_id,
            active,
            list,
            derivative_debit: Decimal::ZERO,
            command_age: crate::order_list::submission_age(
                list,
                self.scope.max_age_ns,
                self.list_age_ns,
            ),
            command_at,
            client: self.client.clone(),
            scope: selected,
            admission: Arc::clone(&self.admission),
            account: self.account,
            id: self.id,
            bond_accrued,
            bond_reference: Arc::clone(&self.bond_reference),
            sender,
            sync: self.list_sync.clone(),
        };
        let owner = Arc::clone(self.owner()?);
        *self.submissions.borrow_mut() = commands.iter().map(Arc::downgrade).collect();

        self.tasks.spawn(async move {
            let _command = command;
            let mut owner = owner.lock().await;

            if let Some(waiting) = waiting {
                batch
                    .run_queue(&mut owner, waiting, Arc::clone(&commands[0]), snapshot)
                    .await;
            } else {
                Box::pin(batch.run(&mut owner, commands, snapshot, entry)).await;
            }
        })?;
        Ok(())
    }
}

impl ClassBudget {
    // Each fresh cut already reflects settled trades. Keep the gross limit
    // separate so a canceled remainder cannot fund a larger queued request.
    fn queue_debit(&self, previous: Decimal, limit_nanos: i128) -> anyhow::Result<Decimal> {
        let cap = Decimal::try_from_i128_with_scale(limit_nanos, 9)?;
        previous
            .checked_add(self.debit)
            .filter(|value| {
                previous >= Decimal::ZERO
                    && self.debit >= Decimal::ZERO
                    && self.tail_debit >= Decimal::ZERO
                    && value
                        .checked_add(self.tail_debit)
                        .is_some_and(|total| total <= cap)
            })
            .context("queued derivative debit exceeds profile")
    }
}

struct Batch {
    release_id: Option<UUID4>,
    list: bool,
    active: Option<Arc<ListAdmission>>,
    derivative_debit: Decimal,
    command_age: u64,
    command_at: UnixNanos,
    client: TBankClient,
    scope: ClassScope,
    admission: Arc<ClassGate>,
    account: AccountId,
    id: ClientId,
    bond_accrued: Option<Decimal>,
    bond_reference: Arc<RwLock<VerifiedInstrument>>,
    sender: EventSender<ExecutionEvent>,
    sync: ListSync,
}

impl Batch {
    fn deny_before_dispatch(
        &self,
        owner: &mut SandboxOrderClient,
        commands: &[Arc<SubmitOrder>],
        reason: ListStop,
    ) {
        if owner.environment() == Environment::Production && self.scope.is_derivative() {
            let [cmd] = commands else {
                self.admission
                    .transition(ClassAdmission::Ready, ClassAdmission::Halted);
                return;
            };

            if let Err(e) = owner.deny_contract_purchase(cmd) {
                self.admission
                    .transition(ClassAdmission::Ready, ClassAdmission::Halted);
                log::warn!("T-Bank contract recovery required before denial: {e:#}");
                return;
            }
        }
        self.deny(commands, reason);
    }

    fn deny(&self, commands: &[Arc<SubmitOrder>], reason: ListStop) {
        for cmd in commands {
            let at = clock();
            let mut event = if self.list || matches!(reason, ListStop::Interrupted) {
                reason.denial(cmd, at)
            } else {
                OrderDenied::new(
                    cmd.trader_id,
                    cmd.strategy_id,
                    cmd.instrument_id,
                    cmd.client_order_id,
                    "T-Bank class admission refused".into(),
                    UUID4::new(),
                    at,
                    at,
                    None,
                )
            };

            if self.scope.is_derivative() && self.release_id.is_some() {
                event.causation_id = self.release_id;
            } else if self.client.environment() == Environment::Production
                && self.scope.is_derivative()
            {
                event.causation_id = Some(cmd.order_init.event_id);
            }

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

    async fn run_queued_leg(
        &mut self,
        owner: &mut SandboxOrderClient,
        native: &Arc<SubmitOrder>,
        mut snapshot: Snapshot,
    ) -> bool {
        let (cmd, entry) = match snapshot.derivative_target.as_mut() {
            Some(target) => (Arc::clone(&target.command), target.entry.take()),
            None => (Arc::clone(native), None),
        };
        Box::pin(self.run(owner, vec![cmd], snapshot, entry)).await
    }

    async fn run_queue(
        &mut self,
        owner: &mut SandboxOrderClient,
        waiting: Arc<WaitingOrders>,
        mut prior: Arc<SubmitOrder>,
        snapshot: Snapshot,
    ) {
        let mut success = self.run_queued_leg(owner, &prior, snapshot).await;

        loop {
            let (next, active, opening) = match next_order(&waiting, success) {
                Ok(Some(item)) => item,
                Ok(None) => return,
                Err(tail) => {
                    self.deny(&tail, ListStop::Recovery);
                    return;
                }
            };
            self.active = Some(active);
            self.command_at = next.ts_init;
            let refresh = async {
                self.scope = self.scope.select(next.instrument_id)?;
                let snapshot = self
                    .sync
                    .snapshot(prior, Arc::clone(&next), self.command_age, owner.journal())
                    .await?;
                snapshot.verify_queued_opening(opening.as_ref())?;
                Ok(snapshot)
            };
            success = match until_cancel(self.active.as_deref(), refresh).await {
                Ok(snapshot) => self.run_queued_leg(owner, &next, snapshot).await,
                Err(e) => {
                    log::warn!("T-Bank class submission queue stopped before dispatch: {e:#}");
                    self.deny(
                        std::slice::from_ref(&next),
                        ListStop::classify(&e, ListStop::Sync),
                    );
                    false
                }
            };
            prior = next;
        }
    }

    async fn run(
        &mut self,
        owner: &mut SandboxOrderClient,
        commands: Vec<Arc<SubmitOrder>>,
        mut snapshot: Snapshot,
        entry: Option<OrderAny>,
    ) -> bool {
        let release_id = self.release_id;
        // A lifecycle poll can own the journal during submit_commands.
        // Resolve the short limit after acquiring the same lock as admission.
        if self.scope.multiple_contracts() {
            let Some(risk) = &owner.derivative_risk else {
                self.deny_before_dispatch(owner, &commands, ListStop::Admission);
                return false;
            };
            self.scope.max_short_lots = risk.short_lots(&self.scope.verified);
        }

        for (index, cmd) in commands.iter().enumerate() {
            if index != 0 {
                let next = self.sync.snapshot(
                    Arc::clone(&commands[index - 1]),
                    Arc::clone(cmd),
                    self.command_age,
                    owner.journal(),
                );

                match until_cancel(self.active.as_deref(), next).await {
                    Ok(next) => snapshot = next,
                    Err(e) => {
                        log::warn!("T-Bank list stopped before dispatch: {e:#}");
                        self.deny_before_dispatch(
                            owner,
                            &commands[index..],
                            ListStop::classify(&e, ListStop::Sync),
                        );
                        return false;
                    }
                }
            }

            let active = self.active.clone();
            let prepared = prepare_within_budget(
                (self.list
                    || self.scope.multiple_contracts()
                    || owner.environment() == Environment::Production
                        && self.scope.is_derivative())
                .then_some(self.command_at),
                clock(),
                self.command_age,
                Box::pin(self.prepare_leg(
                    owner,
                    &commands[index..],
                    &snapshot,
                    release_id,
                    entry.as_ref(),
                )),
            );
            let prepared = crate::order_list::admit(active.as_deref(), cmd, prepared).await;
            let (mut order, inventory, purchase, funding, slot) = match prepared {
                Ok(order) => order,
                Err(e) => {
                    log::warn!("T-Bank class admission withheld: {e:#}");
                    self.deny_before_dispatch(
                        owner,
                        &commands[index..],
                        ListStop::classify(&e, ListStop::Admission),
                    );
                    return false;
                }
            };
            order.derivative_release = snapshot.trigger.take();
            let request = order.request_id();
            let submitted = match order
                .direct_submission()
                .or_else(|| order.release_submission())
            {
                Some(event) => event,
                None => order.initial_submission_event(cmd, self.account, release_id, clock()),
            };

            if index == 0 {
                crate::order_list::retain_tail(&mut order, &commands[1..]);
            }

            let evidence = funding.or_else(|| {
                inventory.as_deref().map(|snapshot| {
                    SubmissionRisk::Cash(crate::execution::CashSubmissionRisk {
                        strategy: cmd.strategy_id,
                        snapshot,
                        purchase: purchase.as_ref(),
                        list: None,
                    })
                })
            });

            if let Err(e) = owner
                .submit_after_admission(order, self.scope.max_age_ns, Some(slot), evidence, || {
                    send(
                        &self.sender,
                        ExecutionEvent::Order(OrderEventAny::Submitted(submitted)),
                    )
                })
                .await
            {
                if e.is::<crate::production_risk::AdmissionDenied>() {
                    self.deny_before_dispatch(
                        owner,
                        &commands[index..],
                        ListStop::classify(&e, ListStop::Admission),
                    );
                    return false;
                }
                log::warn!("T-Bank class submission needs recovery: {e:#}");
            }

            if owner.journal().is_production_contract(request) {
                // Both a reply and an ambiguous send need the full broker cut.
                // Only the node lifecycle can compare that cut with the cache
                // and publish a reservation, partial execution or settlement.
                self.admission
                    .transition(ClassAdmission::Ready, ClassAdmission::Recovering(request));
                return false;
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
                self.deny(&commands[index + 1..], ListStop::Recovery);
                return false;
            }
        }
        true
    }

    async fn prepare_leg(
        &mut self,
        owner: &mut SandboxOrderClient,
        remaining: &[Arc<SubmitOrder>],
        snapshot: &Snapshot,
        release_id: Option<UUID4>,
        entry: Option<&OrderAny>,
    ) -> anyhow::Result<(
        PreparedOrder,
        Option<Box<crate::accounts::AccountObservation>>,
        Option<crate::production_risk::PurchaseBudget>,
        Option<SubmissionRisk<'static>>,
        crate::execution::DispatchSlot,
    )> {
        anyhow::ensure!(
            self.admission.state() == ClassAdmission::Ready,
            "class command lane closed"
        );
        command_time_left(self.command_at, clock(), self.command_age)?;

        if owner.environment() == Environment::Production && self.scope.is_derivative() {
            let [cmd] = remaining else {
                anyhow::bail!("production contracts require one standalone order");
            };
            anyhow::ensure!(
                !self.list
                    && (owner.contract_triggers.requires(cmd.order_init.order_side))
                        == release_id.is_some()
                    && release_id
                        == snapshot
                            .trigger
                            .as_ref()
                            .map(|trigger| trigger.release.event_id)
                    && entry.is_none()
                    && (snapshot.peers.is_empty() || owner.allows_day_addition())
                    && owner.account_id()? == self.account
                    && cmd.ts_init == self.command_at,
                "unexpected contract order scope"
            );
            let risk = owner
                .derivative_risk
                .as_ref()
                .context("missing production contract profile")?;
            let batch = if cmd.order_init.reduce_only {
                anyhow::ensure!(
                    owner.contract_reductions
                        && snapshot.units > Decimal::ZERO
                        && snapshot.opening.is_some(),
                    "contract sale requires a settled local long"
                );
                crate::provider::DerivativeBatch::reduction(cmd, self.scope.instruments())?
            } else {
                anyhow::ensure!(
                    snapshot.units.is_zero(),
                    "contract purchase requires a flat account"
                );
                crate::provider::DerivativeBatch::purchase(cmd, self.scope.instruments())?
            };
            let pricing = derivative::price_contracts(
                &mut self.scope,
                owner,
                cmd.strategy_id,
                &batch,
                risk,
                Some(self.id),
                snapshot.trigger.as_deref(),
            )
            .await?;
            let (order, evidence) = pricing.priced.context("contract order unavailable")?;
            snapshot.verify(&pricing.cut)?;
            verify_other_inventory(&self.scope, &pricing.cut, &snapshot.other)?;

            if owner.allows_day_addition() {
                verify_class_peers(
                    owner.journal(),
                    cmd.trader_id,
                    &order,
                    &snapshot.peers,
                    &[],
                    (&pricing.cut.orders, &pricing.cut.facts),
                    snapshot.units,
                    Some(&self.scope),
                )?;
            }
            let reserve = || {
                owner.reserve_dispatch(
                    &order,
                    self.scope.max_age_ns,
                    Some(&self.scope.book),
                    Some((self.command_at, self.command_age)),
                )
            };

            if owner.allows_day_addition() {
                // A pacing wait can outlast an earlier acceptance. Release
                // the lane for the fresh account reads, then acquire a new
                // permit before checking the final command and quote ages.
                drop(reserve().await?);
                let (requests, _) = owner.journal().working_day_orders(cmd)?;
                let current = self
                    .scope
                    .working_day_snapshot(&self.client, owner, &requests)
                    .await?;
                pricing
                    .cut
                    .verify_day_refresh(&current, clock(), self.scope.max_age_ns)?;
                snapshot.verify(&current)?;
                verify_other_inventory(&self.scope, &current, &snapshot.other)?;
            }
            let slot = reserve().await?;
            let now = clock();
            pricing.cut.require_fresh(now, self.scope.max_age_ns)?;
            self.scope.verified.require_derivative_window(now)?;
            owner
                .journal()
                .check_contract_command(self.id, cmd, &self.scope.verified)?;
            anyhow::ensure!(
                self.admission.state() == ClassAdmission::Ready,
                "contract command lane closed"
            );
            return Ok((order, None, None, Some(evidence), slot));
        }
        let cut = self
            .scope
            .reconcile(&self.client, owner, self.account, ClassRefresh::Current)
            .await?;
        snapshot.verify(&cut)?;
        verify_other_inventory(&self.scope, &cut, &snapshot.other)?;

        if let Some(entry) = entry {
            verify_class_entry(entry, &cut.orders)?;
        }
        anyhow::ensure!(
            release_id.is_none()
                || !self.scope.multiple_contracts()
                || cut.units >= Decimal::ZERO
                || entry.is_some(),
            "a released short cover requires a verified reduction"
        );
        let (mut order, verified, purchase, funding) = prepare(
            &self.client,
            owner,
            &self.scope,
            remaining,
            &cut,
            &snapshot.peers,
            release_id.is_some(),
        )
        .await?;

        let mut funding = funding;

        if self.scope.multiple_contracts() {
            let risk = owner
                .derivative_risk
                .as_ref()
                .context("missing derivative profile")?;
            let (budget, proof) = funding.as_mut().context("missing derivative funding")?;
            self.derivative_debit =
                budget.queue_debit(self.derivative_debit, risk.max_batch_debit_rub_nanos)?;
            proof.queue_debit = self.derivative_debit;
        }

        if verified.manifest.family == InstrumentFamily::Bond {
            bond::confirm_price(
                &self.client,
                &order,
                &verified,
                &self.scope,
                self.bond_accrued
                    .context("missing admitted bond interest")?,
                self.command_at,
            )
            .await?;
        }
        let slot = owner
            .reserve_dispatch(
                &order,
                self.scope.max_age_ns,
                Some(&self.scope.book),
                Some((self.command_at, self.command_age)),
            )
            .await?;
        let now = clock();
        cut.require_fresh(now, self.scope.max_age_ns)?;
        verified.require_derivative_window(now)?;
        if verified.manifest.family == InstrumentFamily::Bond {
            verified.require_bond_window(self.command_at, now)?;
        }
        command_time_left(self.command_at, now, self.command_age)?;
        anyhow::ensure!(
            self.admission.state() == ClassAdmission::Ready,
            "class command lane closed before dispatch"
        );
        retain_bond_reference(&self.bond_reference, &verified)?;

        if let Some(entry) = entry {
            order.reduction = Some((
                entry.strategy_id(),
                entry
                    .position_id()
                    .context("missing class reduction target")?,
            ));
        }
        Ok((
            order,
            cut.production_inventory,
            purchase,
            funding.map(|(_, proof)| SubmissionRisk::Derivative(proof)),
            slot,
        ))
    }
}

#[cfg(test)]
mod tests {
    use nautilus_common::{actor::DataActor, clock::VirtualClock};
    use nautilus_model::{
        enums::{OrderType, TimeInForce},
        identifiers::OrderListId,
        instruments::Bond,
        orders::{OrderList, OrderTestBuilder, stubs::TestOrderEventStubs},
        types::{Money, Price, Quantity},
    };
    use nautilus_trading::{StrategyCore, nautilus_strategy};

    use super::*;
    use crate::{
        execution_client::TBankReconciliationConfig, order_journal::OrderJournal,
        order_list::undispatched_members,
    };

    fn delivery_order(
        cache: &mut Cache,
        symbol: &str,
        tif: TimeInForce,
        side: OrderSide,
    ) -> Arc<SubmitOrder> {
        named_order(cache, symbol, symbol, tif, side)
    }

    fn named_order(
        cache: &mut Cache,
        symbol: &str,
        id: &str,
        tif: TimeInForce,
        side: OrderSide,
    ) -> Arc<SubmitOrder> {
        let client = ClientId::from("TBANK");
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(InstrumentId::from(symbol))
            .client_order_id(ClientOrderId::from(id))
            .side(side)
            .time_in_force(tif)
            .quantity(Quantity::from(1))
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
        cache.add_order(order, None, Some(client), true).unwrap();
        Arc::new(cmd)
    }

    fn ioc_position(
        cache: &mut Cache,
        instrument: &InstrumentAny,
        client: ClientId,
        account: AccountId,
        side: OrderSide,
    ) -> PositionId {
        use nautilus_model::identifiers::TradeId;

        let id = instrument.id();
        cache.add_instrument(instrument.clone()).unwrap();
        let mut entry = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .client_order_id(ClientOrderId::from(format!("ENTRY-{id}").as_str()))
            .side(if side == OrderSide::Buy {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            })
            .time_in_force(TimeInForce::Ioc)
            .quantity(Quantity::from(2))
            .price(Price::from("100.00"))
            .build();
        let target = nautilus_common::cache::netting_position_id(id, entry.strategy_id());
        cache
            .add_order(entry.clone(), Some(target), Some(client), false)
            .unwrap();
        let submitted = TestOrderEventStubs::submitted(&entry, account);
        cache.update_order(&submitted).unwrap();
        entry.apply(submitted).unwrap();
        let venue = VenueOrderId::from(format!("V-{id}").as_str());
        let accepted = TestOrderEventStubs::accepted(&entry, account, venue);
        cache.update_order(&accepted).unwrap();
        entry.apply(accepted).unwrap();
        let fill = TestOrderEventStubs::filled(
            &entry,
            instrument,
            Some(TradeId::from("T1")),
            Some(target),
            Some(Price::from("100.00")),
            Some(Quantity::from(2)),
            None,
            Some(Money::from("0.01 RUB")),
            Some(14.into()),
            Some(account),
        );
        cache.update_order(&fill).unwrap();
        let position = if matches!(instrument, InstrumentAny::Bond(_)) {
            Position::from_reported_bond_fill(instrument, fill.into()).unwrap()
        } else {
            Position::new(instrument, fill.into())
        };
        cache.add_position(&position, OmsType::Netting).unwrap();
        target
    }

    fn ioc_exit(
        cache: &mut Cache,
        instrument: &InstrumentAny,
        client: ClientId,
        account: AccountId,
        side: OrderSide,
        quantity: u64,
    ) -> Arc<SubmitOrder> {
        let id = instrument.id();
        let target = ioc_position(cache, instrument, client, account, side);
        let exit = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .client_order_id(ClientOrderId::from(format!("EXIT-{id}").as_str()))
            .side(side)
            .time_in_force(TimeInForce::Ioc)
            .quantity(Quantity::from(quantity))
            .price(Price::from("100.00"))
            .reduce_only(true)
            .build();
        let cmd = SubmitOrder::from_order(
            &exit,
            exit.trader_id(),
            Some(client),
            Some(target),
            UUID4::new(),
            clock(),
        );
        cache
            .add_order(exit, Some(target), Some(client), false)
            .unwrap();
        Arc::new(cmd)
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn production_derivative_purchase_denies_expired_command_before_rpc(
        #[values(
            ContractTriggers::None,
            ContractTriggers::Purchase,
            ContractTriggers::Both
        )]
        triggers: ContractTriggers,
        #[values(false, true)] future: bool,
        #[values(TimeInForce::Day, TimeInForce::Ioc)] tif: TimeInForce,
    ) {
        use nautilus_common::factories::ExecutionClientFactory;

        use crate::{
            execution_client::{TBankProductionExecutionConfig, TBankProductionExecutionFactory},
            production_risk::{ProductionDerivativeRisk, tests::setup},
        };
        let triggered = triggers.requires(OrderSide::Buy);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("purchase.jsonl");
        let account = Environment::Production.account_id("account").unwrap();
        let (mut item, terms, journal) = crate::execution::tests::purchase_opening(future, &path);
        let anchor = Some(terms.instrument);
        drop(journal);
        let at = clock();
        item.observed_at = at;
        item.source = serde_json::json!({"instrument":{
            "firstTradeDate":"1970-01-01T00:00:00Z",
            "lastTradeDate":"2098-01-01T00:00:00Z",
            "expirationDate":"2099-01-01T00:00:00Z",
        }});
        let client = ClientId::from("TBANK");
        let id = terms.instrument;
        let config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "fixture".into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![item.clone()],
            },
            instrument: id,
            terms: vec![terms],
            max_age_ns: 30_000_000_000,
            additional_instruments: vec![],
        };
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .side(OrderSide::Buy)
            .time_in_force(tif)
            .quantity(Quantity::from(10))
            .price(Price::from("1.25"))
            .ts_init(12.into())
            .build();
        let held = OrderAny::try_from(
            crate::orders::DerivativeRelease::capture(&crate::execution::tests::released_purchase(
                &native,
                12.into(),
            ))
            .unwrap()
            .original,
        )
        .unwrap();
        let native = if triggered {
            crate::execution::tests::released_purchase(&native, 12.into())
        } else {
            native
        };
        let mut cmd = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            12.into(),
        );
        let cause = if triggered {
            cmd.order_init = crate::orders::DerivativeRelease::capture(&native)
                .unwrap()
                .limit;
            cmd.ts_init = 1.into();
            crate::orders::validate_local_release(&cmd, &native).unwrap()
        } else {
            cmd.order_init.event_id
        };
        let (mut profile, _, _) = setup();
        profile.strategy_id = cmd.strategy_id;
        let seconds = at.as_u64() / 1_000_000_000;
        profile.day_start_secs = seconds - (seconds + 10_800) % 86_400;
        profile.opening_equity_rub_nanos = 100_000_000_000;
        profile.max_daily_loss_rub_nanos = 1_000_000_000;
        let risk = ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 30_000_000_000,
            min_free_rub_nanos: 50_000_000_000,
        };

        let mut cache = Cache::default();
        let total = Money::from("100 RUB");
        let state = AccountState::new(
            account,
            if future {
                AccountType::Margin
            } else {
                AccountType::Cash
            },
            vec![AccountBalance::new_checked(total, Money::zero(Currency::RUB()), total).unwrap()],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(Currency::RUB()),
        );
        cache.add_account(AccountAny::from(state)).unwrap();
        cache.add_order(native, None, Some(client), false).unwrap();
        let cache = CacheView::new(Rc::new(RefCell::new(cache)));
        let node_clock = Rc::new(RefCell::new(VirtualClock::new()));
        let policy = if triggers == ContractTriggers::Both {
            config
                .clone()
                .with_derivative_trigger_long_only(risk.clone())
        } else if triggered {
            config
                .clone()
                .with_derivative_trigger_purchase(risk.clone())
        } else {
            config.clone().with_derivative_purchase(risk.clone())
        }
        .unwrap();
        let create = || {
            TBankProductionExecutionFactory.create(
                cmd.trader_id,
                "TBANK",
                policy.as_ref(),
                cache.clone(),
                node_clock.clone(),
            )
        };
        let configured = create().unwrap();
        assert!(configured.requires_netting_reduction_target());
        drop(configured);
        let adapter = ClassExecutionClient::new(
            client,
            cmd.trader_id,
            cache.clone(),
            node_clock,
            ClassMode::ProductionDerivative(&config),
        )
        .unwrap();
        let mut adapter = if triggers == ContractTriggers::Both {
            adapter.with_contract_trigger_long_only(risk)
        } else if triggered {
            adapter.with_contract_trigger_purchase(risk)
        } else {
            adapter.with_contract_purchase(risk)
        }
        .unwrap();
        assert!(
            adapter
                .admission
                .transition(ClassAdmission::Offline, ClassAdmission::Ready)
        );
        let check = adapter.order_release_check().unwrap();
        assert_eq!(check(&cache.try_borrow().unwrap(), &held), triggered);
        let direct = |quantity: u64, ts| {
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(id)
                .client_order_id(ClientOrderId::from("FRESH"))
                .side(OrderSide::Buy)
                .time_in_force(tif)
                .quantity(Quantity::from(quantity))
                .price(Price::from("1.25"))
                .ts_init(ts)
                .build()
        };
        let original = std::fs::read(&path).unwrap();
        assert_eq!(
            check(&cache.try_borrow().unwrap(), &direct(10, at)),
            !triggered
        );
        assert!(!check(&cache.try_borrow().unwrap(), &direct(30, at)));
        assert!(!check(&cache.try_borrow().unwrap(), &direct(11, at)));
        assert!(!check(&cache.try_borrow().unwrap(), &direct(10, 1.into())));
        {
            let _guard = adapter.owner().unwrap().lock().await;
            assert!(!check(&cache.try_borrow().unwrap(), &direct(10, at)));
        }
        assert_eq!(std::fs::read(&path).unwrap(), original);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        nautilus_common::live::runner::set_exec_event_sender(tx);
        let before = std::fs::read(&path).unwrap();
        let mut wrong = cmd.clone();
        wrong.strategy_id = StrategyId::from("OTHER-001");
        wrong.order_init.strategy_id = wrong.strategy_id;
        assert!(adapter.submit_order(wrong).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        adapter.submit_order(cmd.clone()).unwrap();
        let event = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let ExecutionEvent::Order(OrderEventAny::Denied(denied)) = event else {
            panic!("expected native denial before dispatch");
        };
        assert_eq!(denied.causation_id, Some(cause));
        assert_eq!(denied.client_order_id, cmd.client_order_id);
        {
            let owner = adapter.owner().unwrap().lock().await;
            assert!(owner.journal().contract_queue_resolved(false).unwrap());
            assert!(owner.journal().requests().is_empty());
        }
        let fenced = std::fs::read(&path).unwrap();
        assert!(fenced.starts_with(&before) && fenced.len() > before.len());
        assert!(adapter.submit_order(cmd.clone()).is_err());
        assert!(rx.try_recv().is_err());
        // Publishing the denial can precede the worker dropping its journal handle.
        adapter.disconnect().await.unwrap();
        drop(adapter);
        let journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        assert!(journal.contract_queue_resolved(false).unwrap());
        assert!(journal.check_contract_command(client, &cmd, &item).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), fenced);
    }

    #[rstest::rstest]
    #[case(OrderSide::Buy)]
    #[case(OrderSide::Sell)]
    fn queued_ioc_exit_is_bound_to_the_initial_position_events(#[case] side: OrderSide) {
        use crate::class_execution::tests::replay_future;

        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        let instrument = InstrumentAny::FuturesContract(replay_future(config.terms[0].instrument));
        let cmd = ioc_exit(
            &mut cache.borrow_mut(),
            &instrument,
            client,
            account,
            side,
            1,
        );
        let resolve =
            |cache: &Cache| DerivativeTarget::resolve(cache, client, account, &cmd).unwrap();
        let initial = resolve(&cache.borrow()).opening.unwrap();
        let mut snapshot = Snapshot::capture(&cache.borrow(), client, account, &cmd).unwrap();
        snapshot.bind_target(resolve(&cache.borrow())).unwrap();
        snapshot.verify_queued_opening(Some(&initial)).unwrap();
        assert!(snapshot.verify_queued_opening(None).is_err());

        // Restore the same netting ID and broker timestamp from a different
        // opening event. The timestamp guard and aggregate quantity still pass.
        let mut restored = Cache::default();
        let other = ioc_exit(&mut restored, &instrument, client, account, side, 1);
        assert_eq!(other.position_id, cmd.position_id);
        let replacement = DerivativeTarget::resolve(&restored, client, account, &other).unwrap();
        let new = replacement.opening.as_ref().unwrap();
        assert_eq!(
            initial.fills[0].client_order_id,
            new.fills[0].client_order_id
        );
        assert_eq!(initial.fills[0].ts_event, new.fills[0].ts_event);
        assert_eq!(initial.fills[0].last_qty, new.fills[0].last_qty);
        assert_ne!(initial.init, new.init);
        snapshot.bind_target(replacement).unwrap();
        assert!(snapshot.verify_queued_opening(Some(&initial)).is_err());
    }

    #[rstest::rstest]
    #[case(OrderSide::Buy)]
    #[case(OrderSide::Sell)]
    fn derivative_exit_verifies_each_opening_trade_against_broker(#[case] side: OrderSide) {
        use nautilus_model::{enums::LiquiditySide, identifiers::TradeId};

        use crate::class_execution::tests::replay_future;

        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        let id = config.terms[0].instrument;
        let instrument = InstrumentAny::FuturesContract(replay_future(id));
        let cmd = ioc_exit(
            &mut cache.borrow_mut(),
            &instrument,
            client,
            account,
            side,
            1,
        );
        let target = DerivativeTarget::resolve(&cache.borrow(), client, account, &cmd).unwrap();
        let opening = target.opening.unwrap();
        let fill = &opening.fills[0];
        let report = OrderStatusReport::new(
            account,
            id,
            Some(fill.client_order_id),
            fill.venue_order_id,
            Some(fill.order_side),
            OrderType::Limit,
            TimeInForce::Ioc,
            OrderStatus::Filled,
            fill.last_qty,
            fill.last_qty,
            10.into(),
            fill.ts_event,
            20.into(),
            None,
        );
        let fact = ExecutionFillFact {
            account_id: account,
            instrument_id: id,
            venue_order_id: fill.venue_order_id,
            trade_id: fill.trade_id,
            order_side: fill.order_side,
            last_qty: fill.last_qty,
            last_px: fill.last_px,
            commission: FillCommission::Final(fill.commission.unwrap()),
            liquidity_side: LiquiditySide::NoLiquiditySide,
            client_order_id: Some(fill.client_order_id),
            venue_position_id: None,
            ts_event: fill.ts_event,
            ts_init: 20.into(),
        };
        let reports = std::slice::from_ref(&report);
        let facts = std::slice::from_ref(&fact);
        opening.verify(reports, facts).unwrap();
        assert!(opening.verify(reports, &[]).is_err());
        assert!(
            opening
                .verify(&[report.clone(), report.clone()], facts)
                .is_err()
        );
        assert!(
            opening
                .verify(reports, &[fact.clone(), fact.clone()])
                .is_err()
        );

        for change in [
            "trade",
            "price",
            "commission",
            "unknown",
            "time",
            "venue",
            "client",
        ] {
            let mut changed = fact.clone();
            match change {
                "trade" => changed.trade_id = TradeId::from("OTHER"),
                "price" => changed.last_px = Price::from("100.01"),
                "commission" => changed.commission = FillCommission::Final(Money::from("0.02 RUB")),
                "unknown" => changed.commission = FillCommission::Unknown,
                "time" => changed.ts_event = 15.into(),
                "venue" => changed.venue_order_id = VenueOrderId::from("OTHER"),
                "client" => changed.client_order_id = None,
                _ => unreachable!(),
            }
            assert!(opening.verify(reports, &[changed]).is_err(), "{change}");
        }
    }

    fn opening_evidence(opening: &DerivativeOpening) -> (OrderStatusReport, ExecutionFillFact) {
        use nautilus_model::enums::LiquiditySide;

        let id = opening.fills[0].instrument_id;
        let account = opening.fills[0].account_id;
        let fill = &opening.fills[0];
        let entry = OrderStatusReport::new(
            account,
            id,
            Some(fill.client_order_id),
            fill.venue_order_id,
            Some(fill.order_side),
            OrderType::Limit,
            TimeInForce::Ioc,
            OrderStatus::Filled,
            fill.last_qty,
            fill.last_qty,
            10.into(),
            fill.ts_event,
            20.into(),
            None,
        )
        .with_price(fill.last_px);
        let fact = ExecutionFillFact {
            account_id: account,
            instrument_id: id,
            venue_order_id: fill.venue_order_id,
            trade_id: fill.trade_id,
            order_side: fill.order_side,
            last_qty: fill.last_qty,
            last_px: fill.last_px,
            commission: FillCommission::Final(fill.commission.unwrap()),
            liquidity_side: LiquiditySide::NoLiquiditySide,
            client_order_id: Some(fill.client_order_id),
            venue_position_id: None,
            ts_event: fill.ts_event,
            ts_init: 20.into(),
        };
        (entry, fact)
    }

    fn restored_exit(
        cache: &mut Cache,
        cmd: &SubmitOrder,
        account: AccountId,
        name: &str,
        at: u64,
        size: u64,
    ) -> OrderStatusReport {
        let target = cmd.position_id.unwrap();
        let client = cmd.client_id.unwrap();
        let id = cmd.instrument_id;
        let side = cmd.order_init.order_side;
        let venue = VenueOrderId::from(name);
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .client_order_id(ClientOrderId::from(name))
            .side(side)
            .time_in_force(TimeInForce::Day)
            .quantity(Quantity::from(size))
            .price(Price::from("100.00"))
            .ts_init(at.into())
            .reduce_only(true)
            .build();
        order
            .apply(TestOrderEventStubs::submitted(&order, account))
            .unwrap();
        order
            .apply(TestOrderEventStubs::accepted(&order, account, venue))
            .unwrap();
        cache
            .add_order(order.clone(), Some(target), Some(client), false)
            .unwrap();
        OrderStatusReport::new(
            account,
            id,
            Some(order.client_order_id()),
            venue,
            Some(side),
            OrderType::Limit,
            TimeInForce::Day,
            OrderStatus::Accepted,
            order.quantity(),
            Quantity::from(0),
            22.into(),
            22.into(),
            23.into(),
            None,
        )
        .with_price(order.price().unwrap())
        .with_reduce_only(true)
    }

    #[rstest::rstest]
    #[case::short_future(OrderSide::Buy, false)]
    #[case::long_future(OrderSide::Sell, false)]
    #[case::long_option(OrderSide::Sell, true)]
    fn restored_derivative_exits_share_only_the_remaining_position(
        #[case] side: OrderSide,
        #[case] option: bool,
    ) {
        use nautilus_model::identifiers::TradeId;

        use crate::class_execution::tests::{replay_future, replay_option};

        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        let id = config.terms[0].instrument;
        let instrument = if option {
            InstrumentAny::OptionContract(replay_option(id))
        } else {
            InstrumentAny::FuturesContract(replay_future(id))
        };
        let mut cache = cache.borrow_mut();
        let cmd = ioc_exit(&mut cache, &instrument, client, account, side, 1);
        let target = cmd.position_id.unwrap();
        let opening = DerivativeTarget::resolve(&cache, client, account, &cmd)
            .unwrap()
            .opening
            .unwrap();
        let (entry, fact) = opening_evidence(&opening);
        let mut add_exit =
            |name, at, size| restored_exit(&mut cache, &cmd, account, name, at, size);
        let mut first = add_exit("FIRST", 20, 2);
        let mut second = add_exit("SECOND", 21, 1);
        let stale = add_exit("STALE", 13, 1);
        let verify = |cache: &Cache, exits: &[OrderStatusReport], facts: &[ExecutionFillFact]| {
            let mut reports = vec![entry.clone()];
            reports.extend_from_slice(exits);
            verify_derivative_exits(cache, client, account, &reports, facts)
        };
        let facts = std::slice::from_ref(&fact);
        verify(&cache, std::slice::from_ref(&first), facts).unwrap();
        assert!(verify(&cache, std::slice::from_ref(&stale), facts).is_err());
        let mut late = stale;
        late.order_status = OrderStatus::Canceled;
        verify(&cache, std::slice::from_ref(&late), &[]).unwrap();
        late.order_status = OrderStatus::Filled;
        late.filled_qty = late.quantity;
        assert!(verify(&cache, &[late], facts).is_err());

        let mut partial = first.clone();
        partial.order_status = OrderStatus::Canceled;
        partial.filled_qty = Quantity::from(1);
        verify(&cache, &[partial.clone(), second.clone()], facts).unwrap();
        assert!(verify(&cache, std::slice::from_ref(&partial), &[]).is_err());
        let mut full = partial.clone();
        full.order_status = OrderStatus::Filled;
        full.filled_qty = full.quantity;
        verify(&cache, std::slice::from_ref(&full), facts).unwrap();
        assert!(verify(&cache, &[full.clone(), second.clone()], facts).is_err());
        assert!(verify(&cache, std::slice::from_ref(&first), &[]).is_err());
        assert!(verify(&cache, &[first.clone(), second.clone()], facts).is_err());

        let order = cache
            .try_order_owned(&first.client_order_id.unwrap())
            .unwrap();
        let event = TestOrderEventStubs::filled(
            &order,
            &instrument,
            Some(TradeId::from("CLOSE")),
            Some(target),
            order.price(),
            Some(Quantity::from(1)),
            None,
            Some(Money::from("0.01 RUB")),
            Some(24.into()),
            Some(account),
        );
        cache.update_order(&event).unwrap();
        let mut position = cache.position(&target).unwrap().clone();
        position.apply(&event.into());
        cache.update_position(&position).unwrap();
        verify(&cache, &[partial], &[]).unwrap();
        verify(&cache, &[full], facts).unwrap();
        assert!(verify(&cache, std::slice::from_ref(&first), facts).is_err());
        first.order_status = OrderStatus::PartiallyFilled;
        first.filled_qty = Quantity::from(1);
        assert!(verify(&cache, &[first.clone(), second.clone()], facts).is_err());
        second.order_status = OrderStatus::Canceled;
        verify(&cache, &[first, second], facts).unwrap();
    }

    #[rstest::rstest]
    #[case(OrderSide::Buy, false)]
    #[case(OrderSide::Sell, false)]
    #[case(OrderSide::Sell, true)]
    fn derivative_exit_requires_all_additions(#[case] side: OrderSide, #[case] option: bool) {
        use nautilus_model::identifiers::TradeId;

        use crate::class_execution::tests::{replay_future, replay_option};
        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        let id = config.terms[0].instrument;
        let instrument = if option {
            InstrumentAny::OptionContract(replay_option(id))
        } else {
            InstrumentAny::FuturesContract(replay_future(id))
        };
        let mut cache = cache.borrow_mut();
        let cmd = ioc_exit(&mut cache, &instrument, client, account, side, 1);
        let target = cmd.position_id.unwrap();
        let before = DerivativeTarget::resolve(&cache, client, account, &cmd)
            .unwrap()
            .opening
            .unwrap();
        let mut addition = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .client_order_id(ClientOrderId::from("SECOND"))
            .side(before.fills[0].order_side)
            .time_in_force(TimeInForce::Ioc)
            .quantity(Quantity::from(1))
            .price(Price::from("100.00"))
            .build();
        cache
            .add_order(addition.clone(), Some(target), Some(client), false)
            .unwrap();
        let submitted = TestOrderEventStubs::submitted(&addition, account);
        cache.update_order(&submitted).unwrap();
        addition.apply(submitted).unwrap();
        let accepted =
            TestOrderEventStubs::accepted(&addition, account, VenueOrderId::from("SECOND-VENUE"));
        cache.update_order(&accepted).unwrap();
        addition.apply(accepted).unwrap();
        let fill = TestOrderEventStubs::filled(
            &addition,
            &instrument,
            Some(TradeId::from("T2")),
            Some(target),
            addition.price(),
            Some(Quantity::from(1)),
            None,
            Some(Money::from("0.02 RUB")),
            Some(16.into()),
            Some(account),
        );
        cache.update_order(&fill).unwrap();
        let mut position = cache.position(&target).unwrap().clone();
        position.apply(&fill.into());
        cache.update_position(&position).unwrap();
        let entry = cache.try_order_owned(&position.opening_order_id).unwrap();
        assert!(DerivativeOpening::for_reduction(&cache, &entry, 15.into()).is_err());
        let after = DerivativeTarget::resolve(&cache, client, account, &cmd)
            .unwrap()
            .opening
            .unwrap();
        assert_ne!(before, after);
        let (first, original) = opening_evidence(&before);
        let (second, extra) = opening_evidence(&after.additions[0]);
        let mut reports = [first, second];
        let mut facts = [original, extra];
        after.verify(&reports, &facts).unwrap();
        reports[1].reduce_only = true;
        assert!(after.verify(&reports, &facts).is_err());
        reports[1].reduce_only = false;
        assert!(after.verify(&reports[..1], &facts).is_err());
        assert!(after.verify(&reports, &facts[..1]).is_err());
        let mut snapshot = Snapshot::capture(&cache, client, account, &cmd).unwrap();
        snapshot
            .bind_target(DerivativeTarget::resolve(&cache, client, account, &cmd).unwrap())
            .unwrap();
        snapshot.verify_queued_opening(Some(&after)).unwrap();
        assert!(snapshot.verify_queued_opening(Some(&before)).is_err());

        // Restore a working exit that needs both purchases. A second exit
        // cannot reserve an additional unit from the same netting position.
        let full = restored_exit(&mut cache, &cmd, account, "FULL", 20, 3);
        let excess = restored_exit(&mut cache, &cmd, account, "EXCESS", 21, 1);
        let restore = |reports: &[OrderStatusReport], facts: &[ExecutionFillFact]| {
            verify_derivative_exits(&cache, client, account, reports, facts)
        };
        let mut broker = reports.to_vec();
        broker.push(full);
        restore(&broker, &facts).unwrap();
        assert!(restore(&broker, &facts[..1]).is_err());
        broker.push(excess);
        assert!(restore(&broker, &facts).is_err());
        facts[1].commission = FillCommission::Unknown;
        assert!(after.verify(&reports, &facts).is_err());
        assert!(restore(&broker[..3], &facts).is_err());
    }

    #[rstest::rstest]
    fn standalone_derivative_reduction_rejects_reopened_position(
        #[values(false, true)] option: bool,
    ) {
        use crate::class_execution::tests::{replay_future, replay_option};

        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let id = config.terms[0].instrument;
        let instrument = if option {
            InstrumentAny::OptionContract(replay_option(id))
        } else {
            InstrumentAny::FuturesContract(replay_future(id))
        };
        let mut cache = cache.borrow_mut();
        let cmd = ioc_exit(
            &mut cache,
            &instrument,
            adapter.id,
            adapter.account,
            OrderSide::Sell,
            1,
        );
        let exit = cache.try_order_owned(&cmd.client_order_id).unwrap();
        let entry = class_reduction_entry(
            &exit,
            &cache,
            adapter.id,
            adapter.account,
            cmd.position_id.unwrap(),
        )
        .unwrap();
        assert!(DerivativeOpening::for_reduction(&cache, &entry, 13.into()).is_err());
        let opening = DerivativeOpening::for_reduction(&cache, &entry, 14.into())
            .unwrap()
            .unwrap();
        let queued = DerivativeTarget::resolve(&cache, adapter.id, adapter.account, &cmd).unwrap();
        assert_eq!(Some(opening), queued.opening);
    }

    #[rstest::rstest]
    fn derivative_opening_replays_only_in_its_original_cycle(#[values(false, true)] option: bool) {
        use nautilus_model::identifiers::TradeId;

        use crate::class_execution::tests::{replay_future, replay_option};

        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let id = config.terms[0].instrument;
        let instrument = if option {
            InstrumentAny::OptionContract(replay_option(id))
        } else {
            InstrumentAny::FuturesContract(replay_future(id))
        };
        let mut cache = cache.borrow_mut();
        let cmd = ioc_exit(
            &mut cache,
            &instrument,
            adapter.id,
            adapter.account,
            OrderSide::Sell,
            2,
        );
        let target = cmd.position_id.unwrap();
        let mut position = cache.position(&target).unwrap().clone();
        let entry = cache.try_order_owned(&position.opening_order_id).unwrap();
        let original = DerivativeOpening::capture(&cache, &entry).unwrap();
        let mut fill_order = |mut order: OrderAny, trade: &str, time: u64| {
            order
                .apply(TestOrderEventStubs::submitted(&order, adapter.account))
                .unwrap();
            order
                .apply(TestOrderEventStubs::accepted(
                    &order,
                    adapter.account,
                    VenueOrderId::from(trade),
                ))
                .unwrap();
            let fill = TestOrderEventStubs::filled(
                &order,
                &instrument,
                Some(TradeId::from(trade)),
                Some(target),
                order.price(),
                Some(order.quantity()),
                None,
                Some(Money::from("0.01 RUB")),
                Some(time.into()),
                Some(adapter.account),
            );
            order.apply(fill.clone()).unwrap();
            position.apply(&fill.into());
            order
        };
        let close = fill_order(
            cache.try_order_owned(&cmd.client_order_id).unwrap(),
            "CLOSE",
            24,
        );
        let next = fill_order(
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(id)
                .client_order_id(ClientOrderId::from("REOPEN"))
                .side(OrderSide::Buy)
                .quantity(Quantity::from(1))
                .price(Price::from("100.00"))
                .build(),
            "NEXT",
            34,
        );
        cache
            .replace_position(&position, OmsType::Netting, false, false)
            .unwrap();
        assert!(DerivativeOpening::for_reduction(&cache, &entry, 35.into()).is_err());
        let mut cycles = ContractCycles::new(&position).unwrap();
        assert!(cycles.record(&cache, &position, &next).is_err());
        assert_eq!(cycles.record(&cache, &position, &entry).unwrap(), original);
        assert!(cycles.verify_current(&position).is_err());
        cycles.record(&cache, &position, &close).unwrap();
        assert!(cycles.verify_current(&position).is_err());
        assert!(cycles.record(&cache, &position, &entry).is_err());
        cycles.record(&cache, &position, &next).unwrap();
        cycles.verify_current(&position).unwrap();
        let mut corrupted = ContractCycles::new(&position).unwrap();
        corrupted.closed[0].events[0].commission = None;
        assert!(corrupted.record(&cache, &position, &entry).is_err());
    }

    #[rstest::rstest]
    fn derivative_opening_requires_final_fee_on_the_original_position_fill(
        #[values(false, true)] option: bool,
    ) {
        use crate::class_execution::tests::{replay_future, replay_option};

        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let id = config.terms[0].instrument;
        let instrument = if option {
            InstrumentAny::OptionContract(replay_option(id))
        } else {
            InstrumentAny::FuturesContract(replay_future(id))
        };
        let mut cache = cache.borrow_mut();
        let cmd = ioc_exit(
            &mut cache,
            &instrument,
            adapter.id,
            adapter.account,
            OrderSide::Sell,
            1,
        );
        let target = DerivativeTarget::resolve(&cache, adapter.id, adapter.account, &cmd).unwrap();
        let original = target.opening.unwrap();
        let mut events = target.entry.unwrap().events_ref().to_vec();
        let Some(OrderEventAny::Filled(fill)) = events.last_mut() else {
            panic!("expected opening fill");
        };
        let fee = fill.commission.take().unwrap();
        let mut position = Position::new(&instrument, fill.clone());
        let client = fill.client_order_id;
        let trade = fill.trade_id;
        let pending = OrderAny::from_events(events).unwrap();
        cache
            .replace_position(&position, OmsType::Netting, false, false)
            .unwrap();
        assert!(DerivativeOpening::capture(&cache, &pending).is_err());
        position
            .finalize_execution_commission(client, trade, fee)
            .unwrap();
        cache
            .replace_position(&position, OmsType::Netting, false, false)
            .unwrap();
        assert_eq!(
            DerivativeOpening::capture(&cache, &pending).unwrap(),
            original
        );
        let mut changed = pending.events_ref().to_vec();
        let Some(OrderEventAny::Filled(fill)) = changed.last_mut() else {
            panic!("expected pending opening fill");
        };
        fill.event_id = UUID4::new();
        let unrelated = OrderAny::from_events(changed).unwrap();
        assert!(DerivativeOpening::capture(&cache, &unrelated).is_err());
    }

    #[rstest::rstest]
    #[case::option_exit(true, OrderSide::Sell, OrderSide::Sell)]
    #[case::option_add(true, OrderSide::Sell, OrderSide::Buy)]
    #[case::future_add(false, OrderSide::Sell, OrderSide::Buy)]
    #[case::future_cover(false, OrderSide::Buy, OrderSide::Buy)]
    fn derivative_snapshot_requires_owned_inventory(
        #[case] option: bool,
        #[case] exit_side: OrderSide,
        #[case] side: OrderSide,
        #[values(false, true)] foreign_entry: bool,
        #[values(false, true)] foreign_account: bool,
    ) {
        use crate::class_execution::tests::{replay_future, replay_option};

        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        let id = config.terms[0].instrument;
        let instrument = if option {
            InstrumentAny::OptionContract(replay_option(id))
        } else {
            InstrumentAny::FuturesContract(replay_future(id))
        };
        let mut cache = cache.borrow_mut();
        let opening_client = if foreign_entry {
            ClientId::from("OTHER")
        } else {
            client
        };
        ioc_exit(
            &mut cache,
            &instrument,
            opening_client,
            if foreign_account {
                AccountId::from("TBANK_SANDBOX-other")
            } else {
                account
            },
            exit_side,
            1,
        );
        let mut cmd = named_order(
            &mut cache,
            &id.to_string(),
            "UNTARGETED",
            TimeInForce::Ioc,
            side,
        );

        if foreign_entry || foreign_account {
            assert!(Snapshot::capture(&cache, client, account, &cmd).is_err());
            return;
        }
        let strategy = cmd.strategy_id;
        assert!(Snapshot::capture(&cache, client, account, &cmd).is_ok());
        assert!(Snapshot::capture(&cache, ClientId::from("OTHER"), account, &cmd).is_err());
        Arc::make_mut(&mut cmd).strategy_id = StrategyId::from("FOREIGN-001");
        assert!(Snapshot::capture(&cache, client, account, &cmd).is_err());
        Arc::make_mut(&mut cmd).strategy_id = strategy;
        cache.set_strategy_oms_type(strategy, OmsType::Hedging);
        assert!(Snapshot::capture(&cache, client, account, &cmd).is_err());
    }

    #[rstest::rstest]
    #[case(OrderSide::Buy)]
    #[case(OrderSide::Sell)]
    fn contract_queue_ioc_exit_keeps_netting_target_across_restart(#[case] side: OrderSide) {
        use crate::class_execution::tests::replay_future;

        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        drop(adapter);
        let id = config.terms[0].instrument;
        let cmd = ioc_exit(
            &mut cache.borrow_mut(),
            &InstrumentAny::FuturesContract(replay_future(id)),
            client,
            account,
            side,
            1,
        );
        let cache = cache.borrow();
        let exit = DerivativeTarget::resolve(&cache, client, account, &cmd).unwrap();
        assert_eq!(exit.entry.as_ref().unwrap().position_id(), cmd.position_id);
        assert!(cmd.order_init.reduce_only && !exit.command.order_init.reduce_only);
        assert!(exit.command.position_id.is_none());
        let path = &config.reconciliation.journal_path;
        let listings = &config.reconciliation.instruments;
        let journal = OrderJournal::reopen(path, "account").unwrap();
        let writer = journal
            .queue_writer(QueueKind::DerivativeIoc, listings)
            .unwrap();
        let mut wrong = cmd.as_ref().clone();
        wrong.ts_init = 1.into();
        assert!(DerivativeTarget::resolve(&cache, client, account, &wrong).is_err());
        wrong.ts_init = cmd.ts_init;
        wrong.position_id = Some(PositionId::from("FOREIGN"));
        assert!(DerivativeTarget::resolve(&cache, client, account, &wrong).is_err());
        assert!(writer.retain(client, &wrong).is_err());
        wrong.position_id = None;
        assert!(writer.retain(client, &wrong).is_err());
        writer.retain(client, &cmd).unwrap();
        drop(journal);

        let mut journal = OrderJournal::reopen(path, "account").unwrap();
        let receipts = journal.undispatched_queue().unwrap();
        assert_eq!(receipts.len(), 1);
        receipts[0]
            .verify_native(&cache, client, cmd.trader_id, listings)
            .unwrap();
        let mut intent = PreparedOrder::prepare(
            "account",
            cmd.command_id,
            cmd.client_order_id,
            &listings[0],
            &config.terms[0],
            side,
            OrderInstruction::LimitIoc,
            Decimal::ONE,
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        intent.initial_submission_event(&exit.command, account, None, 12.into());
        if side == OrderSide::Buy {
            intent.short_strategy = Some(cmd.strategy_id);
        }
        assert!(journal.admit_submit(intent.clone()).is_err());
        intent.reduction = Some((cmd.strategy_id, cmd.position_id.unwrap()));
        journal.admit_submit(intent).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(path, "account").unwrap();
        assert!(journal.undispatched_queue().unwrap().is_empty());
        verify_class_reductions(&cache, &journal, cmd.trader_id, client, account).unwrap();
    }

    #[rstest::rstest]
    #[case::canceled(false, false, 0)]
    #[case::partial(false, false, 1)]
    #[case::covered(false, false, 2)]
    #[case::oversized(true, false, 0)]
    #[case::expired(false, true, 0)]
    #[tokio::test]
    async fn contract_queue_ioc_exit_refreshes_option_after_futures_cover(
        #[case] oversized: bool,
        #[case] expired: bool,
        #[case] covered: u64,
    ) {
        use crate::class_execution::tests::{replay_future, replay_option};

        let (_dir, adapter, cache, _, mut config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        drop(adapter);
        let future = config.terms[0].instrument;
        let id = InstrumentId::from("OPT.MOEX");
        let (mut option, mut dated) = crate::orders::tests::fixture();
        option.manifest.family = InstrumentFamily::Option;
        option.manifest.mapping.instrument = id;
        option.manifest.mapping.lot_size = 1;
        option.manifest.mapping.uid = "option".into();
        option.manifest.position_uid = "option-position".into();
        option.terms_id = "premium".into();
        dated.money.lot_size = Decimal::ONE;
        dated.instrument = id;
        dated.id = option.terms_id.clone();
        config.reconciliation.instruments.push(option);
        config.terms.push(dated);
        config.max_age_ns = 30_000_000_000;
        let prior = ioc_exit(
            &mut cache.borrow_mut(),
            &InstrumentAny::FuturesContract(replay_future(future)),
            client,
            account,
            OrderSide::Buy,
            2,
        );
        let next = ioc_exit(
            &mut cache.borrow_mut(),
            &InstrumentAny::OptionContract(replay_option(id)),
            client,
            account,
            OrderSide::Sell,
            if oversized { 3 } else { 2 },
        );
        let (mut profile, _, _) = crate::production_risk::tests::setup();
        profile.strategy_id = prior.strategy_id;
        profile.limits.insert(id, profile.limits[&future].clone());
        let risk = crate::production_risk::ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::from([(future, 10)]),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 0,
        };
        let adapter = ClassExecutionClient::new(
            client,
            prior.trader_id,
            CacheView::new(Rc::clone(&cache)),
            Rc::new(RefCell::new(VirtualClock::new())),
            ClassMode::Sandbox(&config),
        )
        .unwrap()
        .with_order_policy(None, Some(risk), DerivativeMode::Ioc, true, None)
        .unwrap();
        assert!(
            adapter
                .admission
                .transition(ClassAdmission::Offline, ClassAdmission::Ready)
        );
        let _command = reserve_command(&adapter.commands).unwrap();
        let (waiting, _active) = adapter.submission_queue.start(&prior).unwrap();
        let result = adapter.submit_order(next.as_ref().clone());
        if oversized {
            assert!(result.is_err());
            assert!(next_order(&waiting, true).unwrap().is_none());
            return;
        }
        result.unwrap();
        let (next, _permit, opening) = next_order(&waiting, true).unwrap().unwrap();
        let mut first = cache
            .borrow()
            .try_order_owned(&prior.client_order_id)
            .unwrap();
        let venue = VenueOrderId::from("IOC-FIRST");
        let submitted = TestOrderEventStubs::submitted(&first, account);
        first.apply(submitted.clone()).unwrap();
        cache.borrow_mut().update_order(&submitted).unwrap();
        let accepted = TestOrderEventStubs::accepted(&first, account, venue);
        first.apply(accepted.clone()).unwrap();
        cache.borrow_mut().update_order(&accepted).unwrap();
        let position = prior.position_id.unwrap();
        let (reply, mut receiver) = tokio::sync::oneshot::channel();
        *adapter.list_sync.0.lock().unwrap() = Some(PendingLeg {
            prior_filled: Decimal::ZERO,
            prior,
            next: Arc::clone(&next),
            reply,
        });
        assert!(
            adapter
                .list_sync
                .answer(&adapter.cache, client, account)
                .unwrap()
        );
        assert!(matches!(
            receiver.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));

        if expired {
            use nautilus_model::{data::InstrumentClose, enums::InstrumentCloseType};

            let close = InstrumentClose::new(
                id,
                Price::from("0.00"),
                InstrumentCloseType::ContractExpired,
                1010.into(),
                1020.into(),
            );
            cache
                .borrow_mut()
                .update_position_from_instrument_close(next.position_id.unwrap(), close)
                .unwrap();
        }

        if covered > 0 {
            use nautilus_model::identifiers::TradeId;

            let fill = TestOrderEventStubs::filled(
                &first,
                &InstrumentAny::FuturesContract(replay_future(future)),
                Some(TradeId::from("COVER")),
                Some(position),
                Some(Price::from("100.00")),
                Some(Quantity::from(covered)),
                None,
                Some(Money::from("0.01 RUB")),
                Some(25.into()),
                Some(account),
            );
            first.apply(fill.clone()).unwrap();
            cache.borrow_mut().update_order(&fill).unwrap();
            cache
                .borrow_mut()
                .update_position_from_fill(position, &fill.into())
                .unwrap();
        }

        if covered == 1 {
            assert!(
                adapter
                    .list_sync
                    .answer(&adapter.cache, client, account)
                    .unwrap()
            );
            assert!(matches!(
                receiver.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ));
        }

        if covered < 2 {
            let canceled = TestOrderEventStubs::canceled(&first, account, Some(venue));
            cache.borrow_mut().update_order(&canceled).unwrap();
        }
        assert!(
            adapter
                .list_sync
                .answer(&adapter.cache, client, account)
                .unwrap()
        );
        let result = receiver.try_recv().unwrap();
        if expired {
            assert!(result.is_err());
            assert!(
                adapter
                    .owner()
                    .unwrap()
                    .try_lock()
                    .unwrap()
                    .journal()
                    .requests()
                    .is_empty()
            );
            return;
        }
        let snapshot = result.unwrap();
        assert!(opening.is_some());
        snapshot.verify_queued_opening(opening.as_ref()).unwrap();
        assert_eq!(snapshot.units, Decimal::TWO);
        assert_eq!(
            snapshot.other[&future],
            Decimal::from(covered) - Decimal::TWO
        );
        let exit = snapshot.derivative_target.unwrap();
        assert_eq!(exit.entry.as_ref().unwrap().position_id(), next.position_id);
        assert_eq!(exit.command.command_id, next.command_id);
        assert!(!exit.command.order_init.reduce_only);
        assert!(next.order_init.reduce_only);
        let mut intent = PreparedOrder::prepare(
            "account",
            next.command_id,
            next.client_order_id,
            &config.reconciliation.instruments[1],
            &config.terms[1],
            OrderSide::Sell,
            OrderInstruction::LimitIoc,
            Decimal::TWO,
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        intent.reduction = Some((next.strategy_id, next.position_id.unwrap()));
        intent.initial_submission_event(&exit.command, account, None, 12.into());
        let scope = adapter.scope.clone();
        drop(_command);
        drop(adapter);
        let path = &config.reconciliation.journal_path;
        let mut journal = OrderJournal::reopen(path, "account").unwrap();
        journal.admit_submit(intent).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(path, "account").unwrap();
        scope.check_contract_pending(&journal).unwrap();
        assert_eq!(journal.pending(), vec![next.command_id]);
        verify_class_reductions(&cache.borrow(), &journal, next.trader_id, client, account)
            .unwrap();
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn derivative_day_queue_routes_same_contract_cancels_by_identity(
        #[values(false, true)] all: bool,
    ) {
        let mut cache = Cache::default();
        let [first, second, third, other] = ["A", "B", "C", "D"].map(|id| {
            let symbol = if id == "D" { "OPT.MOEX" } else { "FUT.MOEX" };
            named_order(&mut cache, symbol, id, TimeInForce::Day, OrderSide::Buy)
        });
        let client = ClientId::from("TBANK");
        let queue = SubmissionQueue::default();
        let (waiting, active) = queue.start(&first).unwrap();
        crate::order_list::admit(Some(&active), &first, async { Ok(()) })
            .await
            .unwrap();

        for cmd in [&second, &third, &other] {
            queue
                .enqueue_derivative_day(Environment::Sandbox, Arc::clone(cmd))
                .unwrap();
        }
        let cancel = |cmd: &SubmitOrder| {
            CancelOrder::new(
                cmd.trader_id,
                Some(client),
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                None,
                UUID4::new(),
                12.into(),
                None,
                None,
                None,
            )
        };
        assert!(
            !queue
                .interrupt_local(&cache, client, &cancel(&first))
                .unwrap()
        );

        if all {
            let cancel_all = |side| {
                CancelAllOrders::new(
                    first.trader_id,
                    Some(client),
                    first.strategy_id,
                    first.instrument_id,
                    Some(side),
                    UUID4::new(),
                    12.into(),
                    None,
                    None,
                    None,
                )
            };
            assert!(
                !queue
                    .interrupt_all(&cache, client, &cancel_all(OrderSide::Sell))
                    .unwrap()
            );
            assert!(
                queue
                    .interrupt_all(&cache, client, &cancel_all(OrderSide::Buy))
                    .unwrap()
            );
        } else {
            assert!(
                queue
                    .interrupt_local(&cache, client, &cancel(&second))
                    .unwrap()
            );
        }

        for (expected, stopped) in [(second, true), (third, all), (other, false)] {
            let (cmd, permit, _) = next_order(&waiting, true).unwrap().unwrap();
            assert!(Arc::ptr_eq(&cmd, &expected));
            let dispatch = crate::order_list::admit(Some(&permit), &cmd, async { Ok(()) }).await;
            assert_eq!(dispatch.is_err(), stopped);
        }
    }

    #[rstest::rstest]
    fn derivative_day_queue_retains_distinct_receipts_and_rejects_reuse() {
        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let owner = adapter.owner().unwrap().try_lock().unwrap();
        let journal = owner.journal();
        let writer = journal
            .queue_writer(QueueKind::DerivativeDay, &config.reconciliation.instruments)
            .unwrap();
        let queue = SubmissionQueue {
            receipts: Some((adapter.id, writer)),
            ..SubmissionQueue::default()
        };
        let symbol = config.terms[0].instrument.to_string();
        let [first, second] = ["DAY-A", "DAY-B"].map(|id| {
            named_order(
                &mut cache.borrow_mut(),
                &symbol,
                id,
                TimeInForce::Day,
                OrderSide::Buy,
            )
        });
        let (waiting, _active) = queue.start(&first).unwrap();
        assert!(
            queue
                .enqueue(Environment::Sandbox, Arc::clone(&second))
                .is_err()
        );
        assert!(
            queue
                .enqueue_derivative_day(Environment::Production, Arc::clone(&second))
                .is_err()
        );

        for index in 0..5 {
            let mut invalid = second.as_ref().clone();
            match index {
                0 => invalid.command_id = first.command_id,
                1 => invalid.order_init.event_id = first.order_init.event_id,
                2 => invalid.order_init.order_side = OrderSide::Sell,
                3 => invalid.order_init.time_in_force = TimeInForce::Ioc,
                _ => invalid.strategy_id = StrategyId::from("OTHER-001"),
            }
            assert!(
                queue
                    .enqueue_derivative_day(Environment::Sandbox, Arc::new(invalid))
                    .is_err()
            );
        }
        assert_eq!(journal.undispatched_queue().unwrap().len(), 1);
        queue
            .enqueue_derivative_day(Environment::Sandbox, Arc::clone(&second))
            .unwrap();
        assert!(
            queue
                .enqueue_derivative_day(Environment::Sandbox, Arc::clone(&second))
                .is_err()
        );
        let receipts = journal.undispatched_queue().unwrap();
        assert_eq!(receipts.len(), 2);

        for cmd in [&first, &second] {
            assert!(
                receipts
                    .iter()
                    .any(|receipt| receipt.init == cmd.order_init.event_id)
            );
        }
        let tail = next_order(&waiting, false).unwrap_err();
        assert_eq!(tail.len(), 1);
        assert!(Arc::ptr_eq(&tail[0], &second));
    }

    #[rstest::rstest]
    fn contract_queue_requires_distinct_sandbox_ioc_and_stops_on_uncertainty(
        #[values(TimeInForce::Day, TimeInForce::Ioc, TimeInForce::Fok)] first_tif: TimeInForce,
        #[values(TimeInForce::Day, TimeInForce::Ioc, TimeInForce::Fok)] next_tif: TimeInForce,
    ) {
        let mut cache = Cache::default();
        let first = delivery_order(&mut cache, "FUT.MOEX", first_tif, OrderSide::Sell);
        let next = delivery_order(&mut cache, "OPT.MOEX", next_tif, OrderSide::Buy);
        let queue = SubmissionQueue::default();
        let (waiting, _active) = queue.start(&first).unwrap();
        assert!(
            queue
                .enqueue_derivative(Environment::Production, Arc::clone(&next), None)
                .is_err()
        );
        assert!(
            queue
                .enqueue_derivative(Environment::Sandbox, Arc::clone(&first), None)
                .is_err()
        );
        let mut foreign = next.as_ref().clone();
        foreign.strategy_id = StrategyId::from("OTHER-001");
        assert!(
            queue
                .enqueue_derivative(Environment::Sandbox, Arc::new(foreign), None)
                .is_err()
        );
        let allowed = first_tif == TimeInForce::Ioc && next_tif == TimeInForce::Ioc;
        assert_eq!(
            queue
                .enqueue_derivative(Environment::Sandbox, Arc::clone(&next), None)
                .is_ok(),
            allowed
        );
        let tail = next_order(&waiting, false).unwrap_err();
        assert_eq!(tail.len(), usize::from(allowed));
        if allowed {
            assert!(Arc::ptr_eq(&tail[0], &next));
        }
        assert!(
            queue
                .enqueue_derivative(Environment::Sandbox, next, None)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn contract_queue_caps_gross_debits_even_after_cancellation() {
        let budget = ClassBudget {
            tail_debit: Decimal::ZERO,
            lots: 1,
            remaining: Decimal::from(200),
            debit: Decimal::new(1_000_000_001, 9),
        };
        let limit = 2_000_000_002;
        let spent = budget.queue_debit(Decimal::ZERO, limit).unwrap();
        assert_eq!(
            budget.queue_debit(spent, limit).unwrap(),
            Decimal::new(2_000_000_002, 9)
        );
        assert!(budget.queue_debit(spent, limit - 1).is_err());
        assert!(budget.queue_debit(Decimal::MAX, limit).is_err());
        let head = ClassBudget {
            tail_debit: spent,
            ..budget
        };
        assert_eq!(head.queue_debit(Decimal::ZERO, limit).unwrap(), spent);
        assert!(head.queue_debit(Decimal::new(1, 9), limit).is_err());
        assert!(head.queue_debit(Decimal::ZERO, limit - 1).is_err());
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn standalone_admission_survives_busy_lifecycle_read_and_reopen(
        #[values(false, true)] bond: bool,
    ) {
        let (_dir, adapter, cache, _, config) =
            fixture(bond, OrderSide::Buy, Money::from("4000 RUB"));
        let cmd = delivery_order(
            &mut cache.borrow_mut(),
            &config.terms[0].instrument.to_string(),
            TimeInForce::Day,
            OrderSide::Buy,
        );
        let client = adapter.id;
        let item = &config.reconciliation.instruments[0];
        let owner = adapter.owner().unwrap().lock().await;
        assert!(adapter.owner().unwrap().try_lock().is_err());
        let writer = owner.journal().admission_writer();
        adapter
            .admission_writer
            .retain_admission(&cache.borrow(), client, &cmd, item)
            .unwrap();
        assert!(
            writer
                .retain_admission(&cache.borrow(), client, &cmd, item)
                .is_err()
        );
        assert!(owner.journal().pending().is_empty());
        drop(owner);
        drop(adapter);
        assert!(
            writer
                .retain_admission(&cache.borrow(), client, &cmd, item)
                .is_err()
        );
        let reopened =
            OrderJournal::reopen(&config.reconciliation.journal_path, "account").unwrap();
        let receipts = reopened.undispatched_queue().unwrap();
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].id, cmd.client_order_id);
        assert!(reopened.pending().is_empty());
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn standalone_cancel_survives_restart_before_denial_publication(
        #[values(false, true)] all: bool,
        #[values(false, true)] bond: bool,
    ) {
        use nautilus_execution::engine::ExecutionEngine;

        let (_dir, mut adapter, cache, _, config) =
            fixture(bond, OrderSide::Buy, Money::from("4000 RUB"));
        adapter.connected = true;
        let client = adapter.id;
        let cmd = delivery_order(
            &mut cache.borrow_mut(),
            &config.terms[0].instrument.to_string(),
            TimeInForce::Day,
            OrderSide::Buy,
        );
        let path = &config.reconciliation.journal_path;
        {
            // Hold the real journal lock just as the submission worker does.
            let owner = adapter.owner().unwrap().lock().await;
            owner
                .journal()
                .retain_admission(
                    &cache.borrow(),
                    client,
                    &cmd,
                    &config.reconciliation.instruments[0],
                )
                .unwrap();
            let active = adapter
                .active_list
                .register(std::slice::from_ref(&cmd))
                .unwrap();
            let cancel = async {
                if all {
                    adapter.cancel_all_orders(CancelAllOrders::new(
                        cmd.trader_id,
                        Some(client),
                        cmd.strategy_id,
                        cmd.instrument_id,
                        Some(OrderSide::Buy),
                        UUID4::new(),
                        12.into(),
                        None,
                        None,
                        None,
                    ))
                } else {
                    adapter.cancel_order(CancelOrder::new(
                        cmd.trader_id,
                        Some(client),
                        cmd.strategy_id,
                        cmd.instrument_id,
                        cmd.client_order_id,
                        None,
                        UUID4::new(),
                        12.into(),
                        None,
                        None,
                        None,
                    ))
                }
            };
            let prepare = crate::order_list::admit(
                Some(&active),
                &cmd,
                std::future::pending::<anyhow::Result<()>>(),
            );
            let (result, canceled) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(biased; prepare, cancel)
            })
            .await
            .unwrap();
            canceled.unwrap();
            assert!(matches!(
                ListStop::classify(&result.unwrap_err(), ListStop::Admission),
                ListStop::Interrupted
            ));
            assert!(owner.journal().requests().is_empty());
        }
        let bytes = std::fs::read(path).unwrap();
        drop(adapter);

        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let adapter = ClassExecutionClient::new(
            client,
            cmd.trader_id,
            CacheView::new(cache.clone()),
            clock.clone(),
            ClassMode::Sandbox(&config),
        )
        .unwrap();
        let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
        engine.register_client(Box::new(adapter)).unwrap();

        for _ in 0..2 {
            engine.recover_retained_order_terminal(client, &[]).unwrap();
            let order = cache
                .borrow()
                .try_order_owned(&cmd.client_order_id)
                .unwrap();
            assert_eq!(order.status(), OrderStatus::Denied);
            assert_eq!(order.events_ref().len(), 2);
            let OrderEventAny::Denied(denial) = order.events_ref()[1] else {
                panic!("expected terminal denial");
            };
            assert_eq!(denial.causation_id, Some(cmd.order_init.event_id));
            assert_eq!(std::fs::read(path).unwrap(), bytes);
        }
    }

    #[rstest::rstest]
    fn contract_queue_recovers_only_matching_native_initialization(
        #[values(false, true)] matching: bool,
        #[values(TimeInForce::Day, TimeInForce::Ioc)] tif: TimeInForce,
    ) {
        use nautilus_execution::engine::ExecutionEngine;

        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let mut cmd = delivery_order(
            &mut cache.borrow_mut(),
            &config.terms[0].instrument.to_string(),
            tif,
            OrderSide::Buy,
        );

        if !matching {
            Arc::make_mut(&mut cmd).order_init.event_id = UUID4::new();
        }
        let writer = adapter
            .owner()
            .unwrap()
            .try_lock()
            .unwrap()
            .journal()
            .queue_writer(
                if tif == TimeInForce::Day {
                    QueueKind::DerivativeDay
                } else {
                    QueueKind::DerivativeIoc
                },
                &config.reconciliation.instruments,
            )
            .unwrap();
        writer.retain(client, &cmd).unwrap();
        assert!(writer.retain(client, &cmd).is_err());
        drop(adapter);
        assert!(writer.retain(client, &cmd).is_err());

        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let adapter = ClassExecutionClient::new(
            client,
            cmd.trader_id,
            CacheView::new(cache.clone()),
            clock.clone(),
            ClassMode::Sandbox(&config),
        )
        .unwrap();
        let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
        engine.register_client(Box::new(adapter)).unwrap();

        for _ in 0..2 {
            let result = engine.recover_retained_order_terminal(client, &[]);
            assert_eq!(result.is_ok(), matching, "{result:?}");
            let cache = cache.borrow();
            let order = cache.try_order_owned(&cmd.client_order_id).unwrap();
            assert_eq!(
                cache
                    .try_order_owned(&ClientOrderId::from("first"))
                    .unwrap()
                    .status(),
                OrderStatus::Initialized
            );

            if matching {
                assert_eq!(order.status(), OrderStatus::Denied);
                assert_eq!(order.events_ref().len(), 2);
                let OrderEventAny::Denied(event) = order.events_ref()[1] else {
                    panic!("expected local denial");
                };
                assert_eq!(event.causation_id, Some(cmd.order_init.event_id));
            } else {
                assert_eq!(order.status(), OrderStatus::Initialized);
                assert_eq!(order.events_ref().len(), 1);
            }
        }
    }

    #[rstest::rstest]
    fn queued_limit_rechecks_native_terms_after_restart(
        #[values(
            InstrumentFamily::Future,
            InstrumentFamily::Option,
            InstrumentFamily::Currency
        )]
        family: InstrumentFamily,
        #[values(
            "original",
            "price",
            "side",
            "quantity",
            "lot",
            "family",
            "uid",
            "position",
            "terms",
            "tick",
            "precision"
        )]
        change: &str,
    ) {
        let (_dir, adapter, cache, _, mut config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        drop(adapter);
        let path = &config.reconciliation.journal_path;
        let listings = &mut config.reconciliation.instruments;
        listings[0].manifest.family = family;
        let kind = if family == InstrumentFamily::Currency {
            QueueKind::SandboxDelivery
        } else {
            QueueKind::DerivativeIoc
        };
        let mut cmd = delivery_order(
            &mut cache.borrow_mut(),
            &config.terms[0].instrument.to_string(),
            TimeInForce::Ioc,
            OrderSide::Buy,
        );
        let journal = OrderJournal::reopen(path, "account").unwrap();
        let writer = journal.queue_writer(kind, listings).unwrap();
        let init = &mut Arc::make_mut(&mut cmd).order_init;
        match change {
            "price" => init.price = Some(Price::from("100.01")),
            "quantity" => init.quantity = Quantity::from(2),
            "side" => init.order_side = OrderSide::Sell,
            _ => {}
        }
        writer.retain(client, &cmd).unwrap();
        drop(journal);

        match change {
            "lot" => listings[0].manifest.mapping.lot_size = 2,
            "uid" => listings[0].manifest.mapping.uid.push('2'),
            "position" => listings[0].manifest.position_uid.push('2'),
            "terms" => listings[0].terms_id.push('2'),
            "tick" => listings[0].min_price_increment *= Decimal::TWO,
            "precision" => listings[0].manifest.mapping.price_precision += 1,
            _ => {}
        }

        if change == "family" {
            listings[0].manifest.family = if family == InstrumentFamily::Future {
                InstrumentFamily::Option
            } else {
                InstrumentFamily::Future
            };
        }

        let journal = OrderJournal::reopen(path, "account").unwrap();
        let receipts = journal.undispatched_queue().unwrap();
        assert_eq!(receipts.len(), 1);
        let result = receipts[0].verify_native(&cache.borrow(), client, cmd.trader_id, listings);
        assert_eq!(result.is_ok(), change == "original", "{result:?}");
        let batch =
            journal.verify_recovery_batch(&cache.borrow(), client, cmd.trader_id, listings, &[]);
        assert_eq!(batch.is_ok(), change == "original", "{batch:?}");
        assert!(journal.requests().is_empty());
    }

    #[rstest::rstest]
    fn queued_limit_rejects_changed_dispatch_terms(
        #[values(
            "price", "quantity", "side", "lot", "contract", "uid", "position", "terms", "tick"
        )]
        change: &str,
    ) {
        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        drop(adapter);
        let path = &config.reconciliation.journal_path;
        let cmd = delivery_order(
            &mut cache.borrow_mut(),
            &config.terms[0].instrument.to_string(),
            TimeInForce::Ioc,
            OrderSide::Buy,
        );
        let listings = &config.reconciliation.instruments;
        let mut journal = OrderJournal::reopen(path, "account").unwrap();
        let writer = journal
            .queue_writer(QueueKind::DerivativeIoc, listings)
            .unwrap();
        let mut original = cmd.as_ref().clone();
        let mut listing = listings[0].clone();
        let mut terms = config.terms[0].clone();

        match change {
            "price" => original.order_init.price = Some(Price::from("100.01")),
            "quantity" => original.order_init.quantity = Quantity::from(2),
            "side" => original.order_init.order_side = OrderSide::Sell,
            "uid" => listing.manifest.mapping.uid.push('2'),
            "position" => listing.manifest.position_uid.push('2'),
            "terms" => {
                listing.terms_id.push('2');
                terms.id.clone_from(&listing.terms_id);
            }
            "tick" => {
                listing.min_price_increment *= Decimal::TWO;
                terms.money.price_increment = listing.min_price_increment;
            }
            "contract" => {
                listing.manifest.family = InstrumentFamily::Option;
                terms.money.quotation = QuoteConvention::CurrencyPerUnit;
            }
            "lot" => {
                original.order_init.quantity = Quantity::from(2);
                listing.manifest.mapping.lot_size = 2;
                terms.money.lot_size = Decimal::from(2);
            }
            _ => unreachable!(),
        }
        writer.retain(client, &original).unwrap();
        let mut intent = PreparedOrder::prepare(
            "account",
            cmd.command_id,
            cmd.client_order_id,
            &listing,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitIoc,
            if change == "lot" {
                Decimal::from(2)
            } else {
                Decimal::ONE
            },
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        intent.initial_submission_event(&cmd, account, None, 12.into());
        let e = journal.admit_submit(intent).unwrap_err();
        assert!(
            e.to_string()
                .contains("submission changed admitted order terms")
        );
        assert!(journal.requests().is_empty());
        assert_eq!(journal.undispatched_queue().unwrap().len(), 1);
    }

    #[rstest::rstest]
    fn queued_limit_preserves_signed_futures_prices_only(
        #[values(
            InstrumentFamily::Future,
            InstrumentFamily::Option,
            InstrumentFamily::Currency
        )]
        family: InstrumentFamily,
        #[values("-1.00", "0.00")] price: &str,
    ) {
        let (_dir, adapter, cache, _, mut config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        drop(adapter);
        let path = &config.reconciliation.journal_path;
        let listings = &mut config.reconciliation.instruments;
        listings[0].manifest.family = family;
        let kind = if family == InstrumentFamily::Currency {
            QueueKind::SandboxDelivery
        } else {
            QueueKind::DerivativeIoc
        };
        let mut cmd = delivery_order(
            &mut cache.borrow_mut(),
            &config.terms[0].instrument.to_string(),
            TimeInForce::Ioc,
            OrderSide::Buy,
        );
        let price = Price::from(price);
        Arc::make_mut(&mut cmd).order_init.price = Some(price);
        let mut journal = OrderJournal::reopen(path, "account").unwrap();
        let writer = journal.queue_writer(kind, listings).unwrap();
        let result = writer.retain(client, &cmd);

        if family != InstrumentFamily::Future {
            assert!(result.is_err());
            assert!(journal.undispatched_queue().unwrap().is_empty());
            return;
        }
        result.unwrap();
        let mut intent = PreparedOrder::prepare(
            "account",
            cmd.command_id,
            cmd.client_order_id,
            &listings[0],
            &config.terms[0],
            OrderSide::Buy,
            OrderInstruction::LimitIoc,
            Decimal::ONE,
            Some(price.as_decimal()),
            11.into(),
            5,
        )
        .unwrap();
        intent.initial_submission_event(&cmd, account, None, 12.into());
        journal.admit_submit(intent).unwrap();
        drop(journal);
        let reopened = OrderJournal::reopen(path, "account").unwrap();
        assert_eq!(
            reopened.order(cmd.command_id).unwrap().native_price(),
            Some(price.as_decimal())
        );
    }

    #[rstest::rstest]
    fn queued_limit_rejects_invalid_lots_before_reserving_command() {
        let (_dir, adapter, cache, _, mut config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        drop(adapter);
        let path = &config.reconciliation.journal_path;
        let listings = &mut config.reconciliation.instruments;
        listings[0].manifest.mapping.lot_size = 2;
        let mut cmd = delivery_order(
            &mut cache.borrow_mut(),
            &config.terms[0].instrument.to_string(),
            TimeInForce::Ioc,
            OrderSide::Buy,
        );
        let journal = OrderJournal::reopen(path, "account").unwrap();
        let writer = journal
            .queue_writer(QueueKind::DerivativeIoc, listings)
            .unwrap();
        assert!(writer.retain(client, &cmd).is_err());
        assert!(journal.undispatched_queue().unwrap().is_empty());
        Arc::make_mut(&mut cmd).order_init.quantity = Quantity::from(2);
        writer.retain(client, &cmd).unwrap();
        assert_eq!(journal.undispatched_queue().unwrap().len(), 1);
    }

    fn set_netting_target(cache: &mut Cache, cmd: &mut SubmitOrder) {
        let target =
            nautilus_common::cache::netting_position_id(cmd.instrument_id, cmd.strategy_id);
        cache
            .add_position_id(
                &target,
                &cmd.instrument_id.venue,
                &cmd.client_order_id,
                &cmd.strategy_id,
            )
            .unwrap();
        cmd.position_id = Some(target);
    }

    #[rstest::rstest]
    #[case::long(TimeInForce::Ioc, OrderSide::Buy)]
    #[case::short(TimeInForce::Ioc, OrderSide::Sell)]
    #[case::day(TimeInForce::Day, OrderSide::Buy)]
    fn contract_queue_explicit_entry(#[case] tif: TimeInForce, #[case] side: OrderSide) {
        use crate::class_execution::tests::replay_future;

        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        drop(adapter);
        let id = config.terms[0].instrument;
        let mut cache = cache.borrow_mut();
        cache
            .add_instrument(InstrumentAny::FuturesContract(replay_future(id)))
            .unwrap();
        let mut cmd = delivery_order(&mut cache, &id.to_string(), tif, side)
            .as_ref()
            .clone();
        set_netting_target(&mut cache, &mut cmd);
        let resolve = || DerivativeTarget::resolve(&cache, client, account, &cmd).unwrap();
        let mut snapshot = Snapshot::capture(&cache, client, account, &cmd).unwrap();
        snapshot.units = Decimal::NEGATIVE_ONE;
        assert!(snapshot.bind_target(resolve()).is_err());
        snapshot.units = Decimal::ONE;
        assert!(snapshot.bind_target(resolve()).is_err());
        snapshot.units = Decimal::ZERO;
        snapshot
            .peers
            .push(cache.try_order_owned(&cmd.client_order_id).unwrap());
        assert!(snapshot.bind_target(resolve()).is_err());
        snapshot.peers.clear();
        snapshot.bind_target(resolve()).unwrap();
        let target = snapshot.derivative_target.unwrap();
        assert!(target.entry.is_none());
        assert!(target.command.position_id.is_none());
        assert_eq!(target.command.order_init, cmd.order_init);

        let path = &config.reconciliation.journal_path;
        let listings = &config.reconciliation.instruments;
        let journal = OrderJournal::reopen(path, "account").unwrap();
        let (kind, instruction) = if tif == TimeInForce::Day {
            (QueueKind::DerivativeDay, OrderInstruction::LimitDay)
        } else {
            (QueueKind::DerivativeIoc, OrderInstruction::LimitIoc)
        };
        let writer = journal.queue_writer(kind, listings).unwrap();
        let mut wrong = cmd.clone();
        wrong.position_id = Some(PositionId::from("FOREIGN"));
        assert!(DerivativeTarget::resolve(&cache, client, account, &wrong).is_err());
        assert!(writer.retain(client, &wrong).is_err());
        writer.retain(client, &cmd).unwrap();
        drop(journal);

        let mut journal = OrderJournal::reopen(path, "account").unwrap();
        let receipts = journal.undispatched_queue().unwrap();
        assert_eq!(receipts.len(), 1);
        receipts[0]
            .verify_native(&cache, client, cmd.trader_id, listings)
            .unwrap();
        let mut intent = PreparedOrder::prepare(
            "account",
            cmd.command_id,
            cmd.client_order_id,
            &listings[0],
            &config.terms[0],
            side,
            instruction,
            Decimal::ONE,
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();

        if side == OrderSide::Sell {
            intent.short_strategy = Some(cmd.strategy_id);
        }
        intent.initial_submission_event(&target.command, account, None, 12.into());
        journal.admit_submit(intent).unwrap();
        drop(journal);

        let journal = OrderJournal::reopen(path, "account").unwrap();
        assert_eq!(journal.pending(), vec![cmd.command_id]);
        assert!(journal.undispatched_queue().unwrap().is_empty());
        verify_class_reductions(&cache, &journal, cmd.trader_id, client, account).unwrap();
        cache.set_strategy_oms_type(cmd.strategy_id, OmsType::Hedging);
        assert!(verify_class_reductions(&cache, &journal, cmd.trader_id, client, account).is_err());
    }

    #[rstest::rstest]
    fn contract_queue_submit_requires_original_receipt_and_survives_restart() {
        let (_dir, adapter, cache, _, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        drop(adapter);
        let path = &config.reconciliation.journal_path;
        let cmd = delivery_order(
            &mut cache.borrow_mut(),
            &config.terms[0].instrument.to_string(),
            TimeInForce::Ioc,
            OrderSide::Buy,
        );
        let mut journal = OrderJournal::reopen(path, "account").unwrap();
        let writer = journal
            .queue_writer(QueueKind::DerivativeIoc, &config.reconciliation.instruments)
            .unwrap();
        writer.retain(client, &cmd).unwrap();
        let mut other = cmd.as_ref().clone();
        other.client_order_id = ClientOrderId::from("other");
        other.order_init.event_id = UUID4::new();
        assert!(writer.retain(client, &other).is_err());
        let mut intent = PreparedOrder::prepare(
            "account",
            cmd.command_id,
            cmd.client_order_id,
            &config.reconciliation.instruments[0],
            &config.terms[0],
            OrderSide::Buy,
            OrderInstruction::LimitIoc,
            Decimal::ONE,
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        let mut wrong = cmd.as_ref().clone();
        wrong.order_init.event_id = UUID4::new();
        intent.initial_submission_event(&wrong, account, None, 12.into());
        assert!(journal.admit_submit(intent.clone()).is_err());
        assert!(journal.requests().is_empty());
        assert_eq!(journal.undispatched_queue().unwrap().len(), 1);
        intent.initial_submission_event(&cmd, account, None, 12.into());
        journal.admit_submit(intent).unwrap();
        drop(journal);

        let journal = OrderJournal::reopen(path, "account").unwrap();
        assert!(journal.undispatched_queue().unwrap().is_empty());
        assert_eq!(journal.pending(), vec![cmd.command_id]);
        assert!(
            journal
                .queue_writer(QueueKind::DerivativeIoc, &config.reconciliation.instruments)
                .unwrap()
                .retain(client, &cmd)
                .is_err()
        );
    }

    fn add_option_contract(config: &mut TBankSandboxExecutionConfig) -> InstrumentId {
        let (mut option, mut dated) = crate::orders::tests::fixture();
        let id = InstrumentId::from("OPT.MOEX");
        option.manifest.family = InstrumentFamily::Option;
        option.manifest.mapping.instrument = id;
        // The queued order below is for one contract.
        option.manifest.mapping.lot_size = 1;
        dated.money.lot_size = Decimal::ONE;
        option.manifest.mapping.uid = "option".into();
        option.manifest.position_uid = "option-position".into();
        option.terms_id = "option-terms".into();
        dated.instrument = id;
        dated.id = option.terms_id.clone();
        config.reconciliation.instruments.push(option);
        config.terms.push(dated);
        config.max_age_ns = 30_000_000_000;
        id
    }

    #[rstest::rstest]
    #[case(DerivativeMode::Day, OrderSide::Buy)]
    #[case(DerivativeMode::DayAndIoc, OrderSide::Buy)]
    #[case(DerivativeMode::Day, OrderSide::Sell)]
    #[case(DerivativeMode::Ioc, OrderSide::Buy)]
    #[tokio::test]
    async fn contract_day_list_retains_all_members_before_dispatch(
        #[case] mode: DerivativeMode,
        #[case] side: OrderSide,
    ) {
        let (_dir, adapter, cache, cmd, mut config) = fixture(false, side, Money::from("4000 RUB"));
        let client = adapter.id;
        drop(adapter);
        let option = add_option_contract(&mut config);
        let (mut profile, _, _) = crate::production_risk::tests::setup();
        profile.strategy_id = cmd.strategy_id;
        profile
            .limits
            .insert(option, profile.limits[&cmd.instrument_id].clone());
        let risk = crate::production_risk::ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 0,
        };
        let list_age = mode.allows_day().then_some(60_000_000_000);
        let adapter = ClassExecutionClient::new(
            client,
            cmd.trader_id,
            CacheView::new(Rc::clone(&cache)),
            Rc::new(RefCell::new(VirtualClock::new())),
            ClassMode::Sandbox(&config),
        )
        .unwrap()
        .with_order_policy(None, Some(risk), mode, true, list_age)
        .unwrap();
        assert_eq!(adapter.list_age_ns, list_age);
        assert_eq!(adapter.scope.max_age_ns, 30_000_000_000);
        assert!(
            adapter
                .admission
                .transition(ClassAdmission::Offline, ClassAdmission::Ready)
        );
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        nautilus_common::live::runner::set_exec_event_sender(tx);
        let owner = adapter.owner().unwrap().lock().await;
        let result = adapter.submit_order_list(cmd.clone());
        assert!(owner.journal().pending().is_empty());
        if side == OrderSide::Sell || mode == DerivativeMode::Ioc {
            assert!(result.is_err());
            assert!(!owner.journal().has_pending_list_members().unwrap());
            return;
        }
        result.unwrap();
        assert!(adapter.submit_order_list(cmd.clone()).is_err());
        let groups = owner
            .journal()
            .undispatched_lists(
                &cache.borrow(),
                client,
                cmd.trader_id,
                &config.reconciliation.instruments,
            )
            .unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].id, cmd.order_list.id);
        assert!(
            groups[0].members.iter().copied().eq(cmd
                .order_inits
                .iter()
                .map(|init| (init.client_order_id, init.event_id)))
        );
        adapter.tasks.abort();
    }

    #[rstest::rstest]
    #[case::ioc(TimeInForce::Ioc, TimeInForce::Ioc, DerivativeMode::Ioc)]
    #[case::day(TimeInForce::Day, TimeInForce::Day, DerivativeMode::Day)]
    #[case::both_ioc(TimeInForce::Ioc, TimeInForce::Ioc, DerivativeMode::DayAndIoc)]
    #[case::both_day(TimeInForce::Day, TimeInForce::Day, DerivativeMode::DayAndIoc)]
    #[case::ioc_then_day(TimeInForce::Ioc, TimeInForce::Day, DerivativeMode::DayAndIoc)]
    #[case::day_then_ioc(TimeInForce::Day, TimeInForce::Ioc, DerivativeMode::DayAndIoc)]
    #[tokio::test]
    async fn contract_queue_waits_for_terminal_ioc_or_working_day(
        #[values(false, true)] cancel_waiting: bool,
        #[values(false, true)] explicit: bool,
        #[case] tif: TimeInForce,
        #[case] next_tif: TimeInForce,
        #[case] mode: DerivativeMode,
    ) {
        let (_dir, adapter, cache, _, mut config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        drop(adapter);
        let id = add_option_contract(&mut config);
        let first_id = config.terms[0].instrument;
        let first_side = if tif == TimeInForce::Ioc {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        };
        let prior = delivery_order(
            &mut cache.borrow_mut(),
            first_id.to_string().as_str(),
            tif,
            first_side,
        );
        let mut next = delivery_order(
            &mut cache.borrow_mut(),
            "OPT.MOEX",
            next_tif,
            OrderSide::Buy,
        )
        .as_ref()
        .clone();

        if explicit {
            set_netting_target(&mut cache.borrow_mut(), &mut next);
        }
        next.ts_init = clock();
        let (mut profile, _, _) = crate::production_risk::tests::setup();
        profile.strategy_id = prior.strategy_id;
        profile.limits.insert(id, profile.limits[&first_id].clone());
        let risk = crate::production_risk::ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::from([(first_id, 10)]),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 0,
        };
        let adapter = ClassExecutionClient::new(
            client,
            prior.trader_id,
            CacheView::new(Rc::clone(&cache)),
            Rc::new(RefCell::new(VirtualClock::new())),
            ClassMode::Sandbox(&config),
        )
        .unwrap()
        .with_order_policy(None, Some(risk), mode, true, None)
        .unwrap();
        assert!(
            adapter
                .admission
                .transition(ClassAdmission::Offline, ClassAdmission::Ready)
        );
        let _command = reserve_command(&adapter.commands).unwrap();
        let (waiting, _active) = adapter.submission_queue.start(&prior).unwrap();
        let mut old = next.clone();
        old.ts_init = 1.into();
        assert!(adapter.submit_order(old).is_err());
        // A broker task may hold the owner across an await. Both queue
        // receipts must still be durable before submit_order returns.
        let owner = adapter.owner().unwrap().try_lock().unwrap();
        if tif == TimeInForce::Day && next_tif == TimeInForce::Ioc {
            assert!(adapter.submit_order(next).is_err());
            assert_eq!(owner.journal().undispatched_queue().unwrap().len(), 1);
            assert!(next_order(&waiting, true).unwrap().is_none());
            return;
        }
        adapter.submit_order(next.clone()).unwrap();
        assert!(adapter.submit_order(next).is_err());
        let receipts = owner.journal().undispatched_queue().unwrap();
        assert_eq!(receipts.len(), 2);
        assert!(
            receipts
                .iter()
                .any(|row| row.init == prior.order_init.event_id)
        );
        drop(owner);
        let (next, permit, _) = next_order(&waiting, true).unwrap().unwrap();

        if cancel_waiting {
            let cancel = CancelOrder::new(
                next.trader_id,
                Some(client),
                next.strategy_id,
                id,
                next.client_order_id,
                None,
                UUID4::new(),
                clock(),
                None,
                None,
                None,
            );
            assert!(
                adapter
                    .submission_queue
                    .interrupt_local(&cache.borrow(), client, &cancel)
                    .unwrap()
            );
            assert!(
                crate::order_list::admit(Some(&permit), &next, async { Ok(()) })
                    .await
                    .is_err()
            );
        } else {
            let mut first = cache
                .borrow()
                .try_order_owned(&prior.client_order_id)
                .unwrap();
            let venue = VenueOrderId::from("FIRST");
            let submitted = TestOrderEventStubs::submitted(&first, account);
            first.apply(submitted.clone()).unwrap();
            cache.borrow_mut().update_order(&submitted).unwrap();
            let accepted = TestOrderEventStubs::accepted(&first, account, venue);
            first.apply(accepted.clone()).unwrap();
            cache.borrow_mut().update_order(&accepted).unwrap();
            let (reply, mut receiver) = tokio::sync::oneshot::channel();
            *adapter.list_sync.0.lock().unwrap() = Some(PendingLeg {
                prior_filled: Decimal::ZERO,
                prior,
                next: Arc::clone(&next),
                reply,
            });
            assert!(
                adapter
                    .list_sync
                    .answer(&adapter.cache, client, account)
                    .unwrap()
            );

            if tif == TimeInForce::Ioc {
                assert!(matches!(
                    receiver.try_recv(),
                    Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                ));
                let canceled = TestOrderEventStubs::canceled(&first, account, Some(venue));
                cache.borrow_mut().update_order(&canceled).unwrap();
                assert!(
                    adapter
                        .list_sync
                        .answer(&adapter.cache, client, account)
                        .unwrap()
                );
            }
            let snapshot = receiver.try_recv().unwrap().unwrap();
            assert_eq!(snapshot.derivative_target.is_some(), explicit);
            if tif == TimeInForce::Ioc {
                assert!(snapshot.peers.is_empty());
            } else {
                assert_eq!(snapshot.peers.len(), 1);
                assert_eq!(snapshot.peers[0].client_order_id(), first.client_order_id());
            }
            assert_eq!(snapshot.units, Decimal::ZERO);
            crate::order_list::admit(Some(&permit), &next, async { Ok(()) })
                .await
                .unwrap();
        }
        assert!(
            adapter
                .owner()
                .unwrap()
                .try_lock()
                .unwrap()
                .journal()
                .requests()
                .is_empty()
        );

        if cancel_waiting {
            let trader = adapter.trader;
            drop(adapter);
            let reopened =
                OrderJournal::reopen(&config.reconciliation.journal_path, "account").unwrap();
            let pending = reopened.undispatched_queue().unwrap();
            assert_eq!(pending.len(), 2);
            for receipt in pending {
                receipt
                    .verify_native(
                        &cache.borrow(),
                        client,
                        trader,
                        &config.reconciliation.instruments,
                    )
                    .unwrap();
            }
            assert!(reopened.pending().is_empty());
        }
    }

    #[rstest::rstest]
    #[case(false, TimeInForce::Day)]
    #[case(false, TimeInForce::Ioc)]
    #[case(false, TimeInForce::Fok)]
    #[case(true, TimeInForce::Ioc)]
    #[case(true, TimeInForce::Fok)]
    fn delivery_queue_restart_with_read_only_client(
        #[case] production: bool,
        #[case] tif: TimeInForce,
    ) {
        use nautilus_execution::engine::ExecutionEngine;

        use crate::{
            class_execution::tests::delivery_listing,
            execution_client::{DeliveryPolicy, TBankProductionExecutionConfig},
            production_risk::{CashExposureLimits, ProductionAdmissionRisk},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("delivery.jsonl");
        let (gold, gold_terms) = delivery_listing("GLDRUB_TOM-CETS.MOEX", "xau", 1);
        let (yuan, yuan_terms) = delivery_listing("CNYRUB_TOM-CETS.MOEX", "cny", 1);
        let first = gold_terms.instrument;
        let second = yuan_terms.instrument;
        let sandbox = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".to_owned().into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![gold, yuan],
            },
            terms: vec![gold_terms, yuan_terms],
            max_age_ns: 100,
        };
        let live = TBankProductionExecutionConfig {
            reconciliation: sandbox.reconciliation.clone(),
            terms: sandbox.terms.clone(),
            max_age_ns: 100,
            instrument: first,
            additional_instruments: vec![second],
        };

        if production {
            live.create_journal().unwrap();
        } else {
            drop(OrderJournal::create(&path, "account").unwrap());
        }
        let cache = Rc::new(RefCell::new(Cache::default()));
        let client = ClientId::from("TBANK");
        let prior = delivery_order(
            &mut cache.borrow_mut(),
            &first.to_string(),
            tif,
            OrderSide::Buy,
        );
        let next = delivery_order(
            &mut cache.borrow_mut(),
            &second.to_string(),
            tif,
            OrderSide::Buy,
        );
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let open = || {
            ClassExecutionClient::new(
                client,
                prior.trader_id,
                CacheView::new(cache.clone()),
                clock.clone(),
                if production {
                    ClassMode::ProductionDelivery(&live)
                } else {
                    ClassMode::Sandbox(&sandbox)
                },
            )
            .unwrap()
        };
        let mut adapter = open();
        let environment = adapter.client.environment();

        if production {
            let (mut profile, _, _) = crate::production_risk::tests::setup();
            profile.strategy_id = prior.strategy_id;
            profile.broker_account = "account".into();
            let limit = profile.limits.into_values().next().unwrap();
            profile.limits = [(first, limit.clone()), (second, limit)].into();
            let risk = ProductionAdmissionRisk {
                max_order_value_rub_nanos: None,
                profile,
                exposure: Some(CashExposureLimits {
                    max_purchase_rub_nanos: 100,
                    max_gross_exposure_rub_nanos: 200,
                }),
                allow_order_lists: false,
                allow_mixed_cash_lists: false,
                allow_immediate_limits: true,
                max_working_orders: 1,
                max_working_orders_per_instrument: 1,
            };
            let policy = DeliveryPolicy {
                fok: tif == TimeInForce::Fok,
                ioc: tif == TimeInForce::Ioc,
            };
            adapter = adapter.with_delivery_policy(Some(risk), policy).unwrap();
        }
        let queue = &adapter.submission_queue;
        let (waiting, _active) = queue.start(&prior).unwrap();

        if production {
            for other in [TimeInForce::Day, TimeInForce::Ioc, TimeInForce::Fok] {
                if other != tif {
                    let mut wrong = next.as_ref().clone();
                    wrong.order_init.time_in_force = other;
                    assert!(queue.enqueue(environment, Arc::new(wrong)).is_err());
                }
            }
        }
        queue.enqueue(environment, next.clone()).unwrap();
        assert_eq!(waiting.lock().unwrap().as_ref().unwrap().len(), 1);
        drop(adapter);

        let reopened = open();
        if production {
            assert!(reopened.submission_disabled());
        }
        let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
        engine.register_client(Box::new(reopened)).unwrap();
        for _ in 0..2 {
            engine.recover_retained_order_terminal(client, &[]).unwrap();

            for cmd in [&prior, &next] {
                let order = cache
                    .borrow()
                    .try_order_owned(&cmd.client_order_id)
                    .unwrap();
                assert_eq!(order.status(), OrderStatus::Denied);
                assert_eq!(order.events_ref().len(), 2);
                assert_eq!(order.time_in_force(), tif);
            }
        }
    }

    #[rstest::rstest]
    fn immediate_delivery_queue_waits_for_terminal_cache_event(
        #[values(TimeInForce::Fok, TimeInForce::Ioc)] tif: TimeInForce,
        #[values(false, true)] filled: bool,
        #[values(false, true)] split: bool,
    ) {
        use nautilus_model::identifiers::TradeId;

        use crate::class_execution::tests::delivery_listing;

        let (_dir, adapter, cache, _, _) = fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        let (gold, terms) = delivery_listing("GLDRUB_TOM-CETS.MOEX", "xau", 1);
        let book = TermsBook::new(vec![terms]).unwrap();
        let instrument = live_instruments::definition(&gold, &book, None)
            .unwrap()
            .instrument;
        cache
            .borrow_mut()
            .add_instrument(instrument.clone())
            .unwrap();
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(gold.manifest.mapping.instrument)
            .client_order_id(ClientOrderId::from("GLD"))
            .side(OrderSide::Buy)
            .time_in_force(tif)
            .quantity(Quantity::from(if split { 2 } else { 1 }))
            .price(Price::from("100.00"))
            .build();
        let prior = Arc::new(SubmitOrder::from_order(
            &order,
            order.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            11.into(),
        ));
        cache
            .borrow_mut()
            .add_order(order, None, Some(client), true)
            .unwrap();
        let next = delivery_order(
            &mut cache.borrow_mut(),
            "CNYRUB_TOM-CETS.MOEX",
            tif,
            OrderSide::Buy,
        );
        let mut first = cache
            .borrow()
            .try_order_owned(&prior.client_order_id)
            .unwrap();
        let venue = VenueOrderId::from("FIRST");
        let submitted = TestOrderEventStubs::submitted(&first, account);
        first.apply(submitted.clone()).unwrap();
        cache.borrow_mut().update_order(&submitted).unwrap();
        let accepted = TestOrderEventStubs::accepted(&first, account, venue);
        first.apply(accepted.clone()).unwrap();
        cache.borrow_mut().update_order(&accepted).unwrap();
        let (reply, mut receiver) = tokio::sync::oneshot::channel();
        *adapter.list_sync.0.lock().unwrap() = Some(PendingLeg {
            prior_filled: Decimal::ZERO,
            prior,
            next,
            reply,
        });
        let answer = || {
            adapter
                .list_sync
                .answer(&adapter.cache, client, account)
                .unwrap()
        };
        assert!(answer());
        assert!(matches!(
            receiver.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        let fill = |order: &OrderAny, trade: &str| {
            TestOrderEventStubs::filled(
                order,
                &instrument,
                Some(TradeId::from(trade)),
                None,
                Some(Price::from("100.00")),
                Some(Quantity::from(1)),
                None,
                Some("0.01 RUB".parse().unwrap()),
                Some(14.into()),
                Some(account),
            )
        };

        if split {
            let partial = fill(&first, "PARTIAL");
            first.apply(partial.clone()).unwrap();
            cache.borrow_mut().update_order(&partial).unwrap();
            assert!(answer());
            assert!(matches!(
                receiver.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ));
        }
        let terminal = if filled {
            fill(&first, "FINAL")
        } else {
            TestOrderEventStubs::canceled(&first, account, Some(venue))
        };
        cache.borrow_mut().update_order(&terminal).unwrap();
        assert!(answer());
        assert!(!answer());
        let snapshot = receiver.try_recv().unwrap();

        if split && !filled && tif == TimeInForce::Fok {
            assert_eq!(
                snapshot.err().unwrap().to_string(),
                "canceled FOK has executed quantity"
            );
        } else {
            assert!(snapshot.unwrap().peers.is_empty());
        }
    }

    #[rstest::rstest]
    fn delivery_queue_closes_on_failed_predecessor_and_rejects_late_arrivals(
        #[values(true, false)] success: bool,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    ) {
        let mut cache = Cache::default();
        let first = delivery_order(&mut cache, "GLD.MOEX", TimeInForce::Day, side);
        let second = delivery_order(&mut cache, "CNY.MOEX", TimeInForce::Day, side);
        let third = delivery_order(&mut cache, "KZT.MOEX", TimeInForce::Day, side);
        let queue = SubmissionQueue::default();
        let (waiting, _active) = queue.start(&first).unwrap();
        assert!(
            queue
                .enqueue(Environment::Production, Arc::clone(&first))
                .is_err()
        );
        let mut wrong = second.as_ref().clone();
        wrong.order_init.order_side = if side == OrderSide::Buy {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        };
        assert!(
            queue
                .enqueue(Environment::Production, Arc::new(wrong))
                .is_err()
        );
        let mut wrong = second.as_ref().clone();
        wrong.strategy_id = StrategyId::from("OTHER-001");
        assert!(
            queue
                .enqueue(Environment::Production, Arc::new(wrong))
                .is_err()
        );
        let mut wrong = second.as_ref().clone();
        wrong.command_id = first.command_id;
        assert!(
            queue
                .enqueue(Environment::Production, Arc::new(wrong))
                .is_err()
        );
        queue
            .enqueue(Environment::Production, Arc::clone(&second))
            .unwrap();
        queue
            .enqueue(Environment::Production, Arc::clone(&third))
            .unwrap();

        if success {
            for cmd in [&second, &third] {
                let (next, _, _) = next_order(&waiting, true).unwrap().unwrap();
                assert!(Arc::ptr_eq(&next, cmd));
            }
            assert!(next_order(&waiting, true).unwrap().is_none());
        } else {
            let denied = next_order(&waiting, false).unwrap_err();
            assert_eq!(denied.len(), 2);
            assert!(Arc::ptr_eq(&denied[0], &second));
            assert!(Arc::ptr_eq(&denied[1], &third));
        }
        let late = delivery_order(&mut cache, "SLV.MOEX", TimeInForce::Day, side);
        assert!(queue.enqueue(Environment::Production, late).is_err());
    }

    #[rstest::rstest]
    fn delivery_queue_allows_opposite_sides_only_for_distinct_sandbox_day_orders(
        #[values(TimeInForce::Day, TimeInForce::Ioc, TimeInForce::Fok)] first_tif: TimeInForce,
        #[values(TimeInForce::Day, TimeInForce::Ioc, TimeInForce::Fok)] next_tif: TimeInForce,
    ) {
        let mut cache = Cache::default();
        let first = delivery_order(&mut cache, "GLD.MOEX", first_tif, OrderSide::Sell);
        let second = delivery_order(&mut cache, "CNY.MOEX", next_tif, OrderSide::Buy);
        let queue = SubmissionQueue::default();
        let (waiting, _active) = queue.start(&first).unwrap();
        assert!(
            queue
                .enqueue(Environment::Sandbox, Arc::clone(&first))
                .is_err()
        );
        assert!(
            queue
                .enqueue(Environment::Production, Arc::clone(&second))
                .is_err()
        );
        let allowed = first_tif == TimeInForce::Day && next_tif == TimeInForce::Day;
        assert_eq!(queue.enqueue(Environment::Sandbox, second).is_ok(), allowed);
        assert_eq!(next_order(&waiting, true).unwrap().is_some(), allowed);
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn delivery_queue_cancel_cannot_cross_dispatch_boundary(
        #[values(TimeInForce::Day, TimeInForce::Ioc, TimeInForce::Fok)] tif: TimeInForce,
        #[values(false, true)] admitted: bool,
    ) {
        let mut cache = Cache::default();
        let first = delivery_order(&mut cache, "GLD.MOEX", tif, OrderSide::Buy);
        let second = delivery_order(&mut cache, "CNY.MOEX", tif, OrderSide::Buy);
        let client = ClientId::from("TBANK");
        let queue = SubmissionQueue::default();
        let (waiting, _active) = queue.start(&first).unwrap();
        queue
            .enqueue(Environment::Production, Arc::clone(&second))
            .unwrap();
        let (cmd, permit, _) = next_order(&waiting, true).unwrap().unwrap();
        let cancel = CancelOrder::new(
            cmd.trader_id,
            Some(client),
            cmd.strategy_id,
            cmd.instrument_id,
            cmd.client_order_id,
            None,
            UUID4::new(),
            12.into(),
            None,
            None,
            None,
        );
        let dispatch = || crate::order_list::admit(Some(&permit), &cmd, async { Ok(()) });
        if admitted {
            dispatch().await.unwrap();
        }
        assert_eq!(
            queue.interrupt_local(&cache, client, &cancel).unwrap(),
            !admitted
        );
        assert!(dispatch().await.is_err());
    }

    #[rstest::rstest]
    fn sandbox_strategy_registers_derivative_reduction_target(#[values(false, true)] bond: bool) {
        use nautilus_execution::engine::ExecutionEngine;

        let (_dir, adapter, cache, _, _config) =
            fixture(bond, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
        engine.register_client(Box::new(adapter)).unwrap();
        assert_eq!(
            cache.borrow().requires_netting_reduction_target(client),
            !bond
        );
        engine.deregister_client(client).unwrap();
        assert!(!cache.borrow().requires_netting_reduction_target(client));
    }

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
            verified.source["instrument"]["placementDate"] =
                serde_json::json!("1970-01-01T00:00:00.000000001Z");
            verified.source["instrument"]["maturityDate"] =
                serde_json::json!("2099-01-01T00:00:00Z");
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
            ClassMode::Sandbox(&config),
        )
        .unwrap();
        (dir, adapter, cache, cmd, config)
    }

    #[rstest::rstest]
    #[case::before_placement("placementDate", "2098-01-01T00:00:00Z")]
    #[case::after_maturity("maturityDate", "1970-01-02T00:00:00Z")]
    fn bond_list_risk_requires_live_issue(#[case] field: &str, #[case] date: &str) {
        let (_dir, adapter, _cache, cmd, _) =
            fixture(true, OrderSide::Buy, Money::from("4010 RUB"));
        adapter.reported_bond_list_economics(&cmd).unwrap();
        adapter.bond_reference.write().unwrap().source["instrument"][field] =
            serde_json::json!(date);
        let error = adapter.reported_bond_list_economics(&cmd).unwrap_err();
        assert!(error.to_string().contains("outside dated bond lifetime"));
    }

    #[rstest::rstest]
    fn trigger_units_include_existing_position_and_verified_lots(
        #[values(false, true)] option: bool,
        #[values(false, true)] single: bool,
        #[values(false, true)] foreign_account: bool,
    ) {
        use nautilus_model::enums::TriggerType;

        let (_dir, first, cache, _, mut config) =
            fixture(false, OrderSide::Buy, Money::from("5000 RUB"));
        let client = first.id;
        let account = first.account;
        drop(first);
        let id = if option {
            add_option_contract(&mut config)
        } else {
            config.terms[0].instrument
        };

        if !option && !single {
            add_option_contract(&mut config);
        }

        if single {
            config.terms.retain(|row| row.instrument == id);
            config
                .reconciliation
                .instruments
                .retain(|row| row.manifest.mapping.instrument == id);
        }
        let item = config
            .reconciliation
            .instruments
            .iter_mut()
            .find(|row| row.manifest.mapping.instrument == id)
            .unwrap();
        let now = clock();
        item.observed_at = now;
        item.manifest.mapping.lot_size = 2;
        config
            .terms
            .iter_mut()
            .find(|row| row.instrument == id)
            .unwrap()
            .money
            .lot_size = Decimal::from(2);
        item.source = serde_json::json!({"instrument":{
            "firstTradeDate":"1970-01-01T00:00:00Z",
            "lastTradeDate":"2098-01-01T00:00:00Z",
            "expirationDate":"2099-01-01T00:00:00Z",
        }});
        let instrument = if option {
            InstrumentAny::OptionContract(crate::class_execution::tests::replay_option(id))
        } else {
            InstrumentAny::FuturesContract(crate::class_execution::tests::replay_future(id))
        };
        ioc_position(
            &mut cache.borrow_mut(),
            &instrument,
            client,
            if foreign_account {
                AccountId::from("TBANK_SANDBOX-other")
            } else {
                account
            },
            OrderSide::Sell,
        );
        let stop = |units: u64| {
            OrderTestBuilder::new(OrderType::StopLimit)
                .instrument_id(id)
                .side(OrderSide::Buy)
                .time_in_force(TimeInForce::Day)
                .client_order_id(ClientOrderId::from("ADD"))
                .trigger_price(Price::from("100.00"))
                .price(Price::from("100.25"))
                .emulation_trigger(TriggerType::BidAsk)
                .quantity(Quantity::from(units))
                .build()
        };
        let order = stop(18);
        cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client), false)
            .unwrap();
        let (mut profile, _, _) = crate::production_risk::tests::setup();
        profile.strategy_id = order.strategy_id();
        let seconds = now.as_u64() / 1_000_000_000;
        profile.day_start_secs = seconds - (seconds + 10_800) % 86_400;
        let limit = profile.limits.values().next().unwrap().clone();
        profile.limits = HashMap::from([(id, limit)]);
        let risk = crate::production_risk::ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 0,
        };
        let mode = if single {
            DerivativeMode::Standard
        } else {
            DerivativeMode::Day
        };
        let adapter = ClassExecutionClient::new(
            client,
            order.trader_id(),
            CacheView::new(cache.clone()),
            Rc::new(RefCell::new(VirtualClock::new())),
            ClassMode::Sandbox(&config),
        )
        .unwrap()
        .with_order_policy(None, Some(risk), mode, true, None)
        .unwrap();
        assert!(
            adapter
                .admission
                .transition(ClassAdmission::Offline, ClassAdmission::Ready)
        );
        let check = adapter.order_release_check().unwrap();
        let cache = cache.borrow();
        assert_eq!(check(&cache, &order), !foreign_account);
        assert!(!check(&cache, &stop(20)));
        assert!(!check(&cache, &stop(1)));
    }

    #[rstest::rstest]
    #[case(DerivativeMode::Ioc, TimeInForce::Ioc)]
    #[case(DerivativeMode::DayAndIoc, TimeInForce::Ioc)]
    #[case(DerivativeMode::Day, TimeInForce::Day)]
    #[case(DerivativeMode::DayAndIoc, TimeInForce::Day)]
    #[tokio::test]
    async fn contract_stop_uses_selected_window_and_profile(
        #[case] mode: DerivativeMode,
        #[case] tif: TimeInForce,
        #[values(false, true)] future: bool,
        #[values(
            OrderType::StopLimit,
            OrderType::LimitIfTouched,
            OrderType::TrailingStopLimit
        )]
        kind: OrderType,
    ) {
        use nautilus_common::{
            messages::execution::TradingCommand,
            msgbus::{self, MessagingSwitchboard, stubs::get_typed_into_message_saving_handler},
        };
        use nautilus_execution::order_emulator::emulator::OrderEmulator;
        use nautilus_model::{
            data::QuoteTick,
            enums::{TrailingOffsetType, TriggerType},
        };
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};

        let (dir, first, cache, _, mut config) =
            fixture(false, OrderSide::Buy, Money::from("5000 RUB"));
        let client = first.id;
        let account = first.account;
        drop(first);
        let total = Money::from("50000 RUB");
        cache.borrow_mut().add_client_account(client, account);
        cache
            .borrow_mut()
            .update_account_state(&AccountState::new(
                account,
                AccountType::Margin,
                vec![
                    AccountBalance::new_checked(total, Money::zero(Currency::RUB()), total)
                        .unwrap(),
                ],
                vec![],
                true,
                UUID4::new(),
                2.into(),
                2.into(),
                Some(Currency::RUB()),
            ))
            .unwrap();
        let option_id = add_option_contract(&mut config);
        let index = usize::from(!future);
        let id = config.terms[index].instrument;
        let at = clock();
        let target = &mut config.reconciliation.instruments[index];
        target.observed_at = at;
        target.source = serde_json::json!({"instrument":{
            "firstTradeDate":"1970-01-01T00:00:00Z",
            "lastTradeDate":"2098-01-01T00:00:00Z",
            "expirationDate":"2099-01-01T00:00:00Z",
        }});
        let instrument = if future {
            InstrumentAny::FuturesContract(crate::class_execution::tests::replay_future(id))
        } else {
            InstrumentAny::OptionContract(crate::class_execution::tests::replay_option(id))
        };
        cache.borrow_mut().add_instrument(instrument).unwrap();
        let trailing = kind == OrderType::TrailingStopLimit;
        let stop = |side, tif, qty: u64| {
            let mut builder = OrderTestBuilder::new(kind);
            if trailing {
                builder
                    .trigger_price(Price::from("101.00"))
                    .price(Price::from("101.25"))
                    .trigger_type(TriggerType::BidAsk)
                    .trailing_offset(Decimal::ONE)
                    .trailing_offset_type(TrailingOffsetType::Price)
                    .limit_offset(Decimal::new(125, 2));
            } else {
                let price = if side == OrderSide::Sell {
                    Price::from("99.75")
                } else {
                    Price::from("100.25")
                };
                builder.trigger_price(Price::from("100.00")).price(price);
            }

            builder
                .instrument_id(id)
                .side(side)
                .time_in_force(tif)
                .quantity(Quantity::from(qty))
                .emulation_trigger(TriggerType::BidAsk)
                .build()
        };
        let order = stop(OrderSide::Buy, tif, 2);
        let (mut profile, _, _) = crate::production_risk::tests::setup();
        profile.strategy_id = order.strategy_id();
        let seconds = at.as_u64() / 1_000_000_000;
        profile.day_start_secs = seconds - (seconds + 10_800) % 86_400;
        profile.limits.insert(
            option_id,
            profile.limits[&config.terms[0].instrument].clone(),
        );
        let policy = crate::production_risk::ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 10,
        };
        let mut adapter = ClassExecutionClient::new(
            client,
            order.trader_id(),
            CacheView::new(cache.clone()),
            Rc::new(RefCell::new(VirtualClock::new())),
            ClassMode::Sandbox(&config),
        )
        .unwrap()
        .with_order_policy(None, Some(policy.clone()), mode, true, None)
        .unwrap();
        assert!(
            adapter
                .admission
                .transition(ClassAdmission::Offline, ClassAdmission::Ready)
        );
        let check = adapter.order_release_check().unwrap();
        assert!(check(&cache.borrow(), &order));
        for other in [
            stop(OrderSide::Sell, tif, 1),
            stop(OrderSide::Buy, TimeInForce::Gtc, 1),
            stop(OrderSide::Buy, tif, 21),
        ] {
            assert!(!check(&cache.borrow(), &other));
        }
        let day = stop(OrderSide::Buy, TimeInForce::Day, 1);
        assert_eq!(check(&cache.borrow(), &day), mode.allows_day());
        let ioc = stop(OrderSide::Buy, TimeInForce::Ioc, 1);
        assert_eq!(check(&cache.borrow(), &ioc), mode != DerivativeMode::Day);
        let original = Arc::clone(&adapter.scope.listings);
        Arc::make_mut(&mut adapter.scope.listings)[index].source["instrument"]["lastTradeDate"] =
            serde_json::json!("1971-01-01T00:00:00Z");
        assert!(!adapter.order_release_check().unwrap()(
            &cache.borrow(),
            &order
        ));
        adapter.scope.listings = original;
        let cmd = SubmitOrder::from_order(
            &order,
            order.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            11.into(),
        );
        cache
            .borrow_mut()
            .set_order_release_check(client, Some(check));
        cache
            .borrow_mut()
            .add_order(order, None, Some(client), false)
            .unwrap();
        let mut time = VirtualClock::new();
        time.advance_time(12.into(), true);
        let time: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(time));
        let portfolio = Portfolio::new(time.clone(), cache.clone(), None);
        let risk = Rc::new(RefCell::new(RiskEngine::new(
            RiskEngineConfig::default(),
            portfolio,
            time.clone(),
            cache.clone(),
        )));
        RiskEngine::register_msgbus_handlers(&risk);
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        let mut emulator = OrderEmulator::new(time, cache.clone());
        emulator.handle_submit_order(&cmd);

        if trailing {
            let lower = QuoteTick::new(
                id,
                Price::from("98.99"),
                Price::from("99.00"),
                Quantity::from(2),
                Quantity::from(2),
                11.into(),
                11.into(),
            );
            cache.borrow_mut().add_quote(lower).unwrap();
            emulator.on_quote_tick(lower);
            let cache = cache.borrow();
            let held = cache.order(&cmd.client_order_id).unwrap();
            assert_eq!(held.status(), OrderStatus::Emulated);
            assert_eq!(held.trigger_price(), Some(Price::from("100.00")));
            assert_eq!(held.price(), Some(Price::from("100.25")));
        }
        let tick = QuoteTick::new(
            id,
            Price::from("99.99"),
            Price::from("100.00"),
            Quantity::from(2),
            Quantity::from(2),
            12.into(),
            12.into(),
        );
        cache.borrow_mut().add_quote(tick).unwrap();
        let busy = reserve_command(&adapter.commands).unwrap();
        emulator.on_quote_tick(tick);
        drop(busy);
        let owner = adapter.owner().unwrap();
        owner
            .try_lock()
            .unwrap()
            .derivative_risk
            .as_mut()
            .unwrap()
            .profile
            .limits
            .remove(&id);
        emulator.on_quote_tick(tick);
        assert!(execution.get_messages().is_empty());
        assert_eq!(
            cache.borrow().order(&cmd.client_order_id).unwrap().status(),
            OrderStatus::Emulated
        );
        let mut foreign = policy.clone();
        foreign.profile.strategy_id = StrategyId::from("OTHER-001");
        owner.try_lock().unwrap().derivative_risk = Some(foreign);
        emulator.on_quote_tick(tick);
        assert!(execution.get_messages().is_empty());
        // A valid order size can exceed the remaining position capacity.
        // Keep the original stop live until a later quote can release it.
        let mut constrained = policy.clone();
        constrained
            .profile
            .limits
            .get_mut(&id)
            .unwrap()
            .max_position_units = 1;
        owner.try_lock().unwrap().derivative_risk = Some(constrained);
        emulator.on_quote_tick(tick);
        assert!(execution.get_messages().is_empty());
        assert_eq!(
            cache.borrow().order(&cmd.client_order_id).unwrap().status(),
            OrderStatus::Emulated
        );
        owner.try_lock().unwrap().derivative_risk = Some(policy.clone());
        cache
            .borrow_mut()
            .add_client_account(client, AccountId::from("TBANK_SANDBOX-other"));
        emulator.on_quote_tick(tick);
        assert!(execution.get_messages().is_empty());
        assert_eq!(
            cache.borrow().order(&cmd.client_order_id).unwrap().status(),
            OrderStatus::Emulated
        );
        cache.borrow_mut().add_client_account(client, account);
        emulator.on_quote_tick(tick);
        emulator.on_quote_tick(tick);
        let commands = execution.get_messages();
        let [TradingCommand::SubmitOrder(released)] = commands.as_slice() else {
            panic!(
                "expected exactly one contract limit after risk admission, received {:?}",
                cache
                    .borrow()
                    .order(&cmd.client_order_id)
                    .unwrap()
                    .last_event()
            );
        };
        assert_eq!(released.order_init.price, Some(Price::from("100.25")));
        let snapshot = Snapshot::capture(&cache.borrow(), client, account, released).unwrap();
        assert!(snapshot.peers.is_empty());
        assert!(check_waiting(&cache.borrow(), client, released).is_err());
        // Save the durable state while the worker is unable to start pricing.
        // On this run the old virtual release also exercises local expiry.
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        nautilus_common::live::runner::set_exec_event_sender(tx);
        {
            let owner = adapter.owner().unwrap().lock().await;
            adapter.submit_order(released.clone()).unwrap();
            assert!(owner.journal().requests().is_empty());
            assert_eq!(owner.journal().undispatched_queue().unwrap().len(), 1);
            std::fs::copy(
                &config.reconciliation.journal_path,
                dir.path().join("interrupted-release.jsonl"),
            )
            .unwrap();
        }
        let event = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let ExecutionEvent::Order(OrderEventAny::Denied(denied)) = event else {
            panic!("expected expired release denial");
        };
        let cached = cache
            .borrow()
            .try_order_owned(&released.client_order_id)
            .unwrap();
        let OrderEventAny::Released(release) = cached.last_event() else {
            panic!("expected original release");
        };
        assert_eq!(denied.causation_id, Some(release.event_id));
        check_contract_stop_recovery(dir.path(), &config, &adapter, &cache, released, &policy);
    }

    #[rstest::rstest]
    #[case::cover(OrderSide::Buy, false)]
    #[case::future(OrderSide::Sell, false)]
    #[case::option(OrderSide::Sell, true)]
    fn protective_ioc_keeps_trigger_and_target_through_recovery(
        #[case] side: OrderSide,
        #[case] option: bool,
        #[values(
            OrderType::StopLimit,
            OrderType::LimitIfTouched,
            OrderType::TrailingStopLimit
        )]
        kind: OrderType,
        #[values(false, true)] filled: bool,
    ) {
        use nautilus_common::{
            messages::execution::TradingCommand,
            msgbus::{self, MessagingSwitchboard, stubs::get_typed_into_message_saving_handler},
        };
        use nautilus_execution::{
            engine::ExecutionEngine, order_emulator::emulator::OrderEmulator,
        };
        use nautilus_model::{
            data::QuoteTick,
            enums::{TrailingOffsetType, TriggerType},
            financial::ExactMoney,
        };
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};

        use crate::{
            class_execution::tests::{replay_future, replay_option},
            orders::{BrokerFillStage, BrokerOrderObservation, BrokerOrderStatus},
        };

        let (dir, first, cache, _, mut config) =
            fixture(false, OrderSide::Buy, Money::from("5000 RUB"));
        let client = first.id;
        let account = first.account;
        drop(first);
        let future = config.terms[0].instrument;
        let opt = add_option_contract(&mut config);
        let index = usize::from(option);
        let id = config.terms[index].instrument;
        let instrument = if option {
            InstrumentAny::OptionContract(replay_option(id))
        } else {
            InstrumentAny::FuturesContract(replay_future(id))
        };
        let now = clock();
        let item = &mut config.reconciliation.instruments[index];
        item.observed_at = now;
        item.source = serde_json::json!({"instrument":{
            "firstTradeDate":"1970-01-01T00:00:00Z",
            "lastTradeDate":"2098-01-01T00:00:00Z",
            "expirationDate":"2099-01-01T00:00:00Z",
        }});
        let target = ioc_position(&mut cache.borrow_mut(), &instrument, client, account, side);
        cache.borrow_mut().add_client_account(client, account);
        let stop = |quantity: u64, ts: u64, tif| {
            let mut builder = OrderTestBuilder::new(kind);
            if kind == OrderType::TrailingStopLimit {
                builder
                    .trigger_type(TriggerType::BidAsk)
                    .trailing_offset(Decimal::ONE)
                    .trailing_offset_type(TrailingOffsetType::Price)
                    .limit_offset(Decimal::ONE);
            }
            builder
                .instrument_id(id)
                .client_order_id(ClientOrderId::from("PROTECT"))
                .side(side)
                .time_in_force(tif)
                .price(Price::from("100.00"))
                .trigger_price(Price::from("100.00"))
                .quantity(Quantity::from(quantity))
                .emulation_trigger(TriggerType::BidAsk)
                .reduce_only(true)
                .ts_init(ts.into())
                .build()
        };
        let order = stop(1, 15, TimeInForce::Ioc);
        let (mut profile, _, _) = crate::production_risk::tests::setup();
        profile.strategy_id = order.strategy_id();
        let seconds = now.as_u64() / 1_000_000_000;
        profile.day_start_secs = seconds - (seconds + 10_800) % 86_400;
        profile.limits.insert(opt, profile.limits[&future].clone());
        let policy = crate::production_risk::ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::from([(future, 10)]),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 0,
        };
        let mut time = VirtualClock::new();
        time.advance_time(16.into(), true);
        let time: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(time));
        let adapter = ClassExecutionClient::new(
            client,
            order.trader_id(),
            CacheView::new(cache.clone()),
            time.clone(),
            ClassMode::Sandbox(&config),
        )
        .unwrap()
        .with_order_policy(
            None,
            Some(policy.clone()),
            DerivativeMode::DayAndIoc,
            true,
            None,
        )
        .unwrap();
        assert!(
            adapter
                .admission
                .transition(ClassAdmission::Offline, ClassAdmission::Ready)
        );
        let check = adapter.order_release_check().unwrap();
        assert!(!check(&cache.borrow(), &order));
        let direct = |quantity: u64, tif| {
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(id)
                .client_order_id(ClientOrderId::from("DIRECT-EXIT"))
                .side(side)
                .time_in_force(tif)
                .price(Price::from("100.00"))
                .quantity(Quantity::from(quantity))
                .reduce_only(true)
                .ts_init(now)
                .build()
        };
        assert!(check(&cache.borrow(), &direct(1, TimeInForce::Ioc)));
        assert!(check(&cache.borrow(), &direct(2, TimeInForce::Ioc)));
        assert!(!check(&cache.borrow(), &direct(3, TimeInForce::Ioc)));
        assert!(!check(&cache.borrow(), &direct(1, TimeInForce::Day)));
        let cmd = SubmitOrder::from_order(
            &order,
            order.trader_id(),
            Some(client),
            Some(target),
            UUID4::new(),
            15.into(),
        );
        cache
            .borrow_mut()
            .add_order(order.clone(), Some(target), Some(client), false)
            .unwrap();
        assert!(check(&cache.borrow(), &order));
        assert!(!check(&cache.borrow(), &stop(3, 15, TimeInForce::Ioc)));
        assert!(!check(&cache.borrow(), &stop(1, 13, TimeInForce::Ioc)));
        assert!(!check(&cache.borrow(), &stop(1, 15, TimeInForce::Day)));
        cache
            .borrow_mut()
            .set_order_release_check(client, Some(check));
        let portfolio = Portfolio::new(time.clone(), cache.clone(), None);
        let risk = Rc::new(RefCell::new(RiskEngine::new(
            RiskEngineConfig::default(),
            portfolio,
            time.clone(),
            cache.clone(),
        )));
        RiskEngine::register_msgbus_handlers(&risk);
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        let mut emulator = OrderEmulator::new(time, cache.clone());
        emulator.handle_submit_order(&cmd);
        let tick = QuoteTick::new(
            id,
            Price::from("100.00"),
            Price::from("100.00"),
            Quantity::from(2),
            Quantity::from(2),
            16.into(),
            16.into(),
        );
        cache.borrow_mut().add_quote(tick).unwrap();
        let busy = reserve_command(&adapter.commands).unwrap();
        emulator.on_quote_tick(tick);
        assert!(execution.get_messages().is_empty());
        assert_eq!(
            cache.borrow().order(&cmd.client_order_id).unwrap().status(),
            OrderStatus::Emulated
        );
        drop(busy);

        if side == OrderSide::Buy {
            let owner = adapter.owner().unwrap();
            let mut tightened = policy.clone();
            tightened.max_short_units.clear();
            owner.try_lock().unwrap().derivative_risk = Some(tightened);
            emulator.on_quote_tick(tick);
            assert!(execution.get_messages().is_empty());
            assert_eq!(
                cache.borrow().order(&cmd.client_order_id).unwrap().status(),
                OrderStatus::Emulated
            );
            owner.try_lock().unwrap().derivative_risk = Some(policy.clone());
        }
        emulator.on_quote_tick(tick);
        emulator.on_quote_tick(tick);
        let commands = execution.get_messages();
        let [TradingCommand::SubmitOrder(released)] = commands.as_slice() else {
            panic!("expected exactly one protective release");
        };
        assert_eq!(released.position_id, Some(target));
        assert!(released.order_init.reduce_only);
        let shared = cache.clone();
        let cache = cache.borrow();
        let mut snapshot = Snapshot::capture(&cache, client, account, released).unwrap();
        let mut wire = released.clone();
        let (cause, entry, sent) = adapter
            .resolve_standalone(&cache, &mut wire, DerivativeMode::Ioc, &mut snapshot)
            .unwrap();
        assert_eq!(sent, UnixNanos::from(16));
        assert_eq!(entry.unwrap().position_id(), Some(target));
        assert!(snapshot.opening.is_some());
        assert!(!wire.order_init.reduce_only && wire.position_id.is_none());
        let at = clock();
        let mut prepared = PreparedOrder::from_command(
            "account",
            &wire,
            &config.reconciliation.instruments[index],
            &config.terms[index],
            at,
            config.max_age_ns,
        )
        .unwrap();
        let short = side == OrderSide::Buy;
        prepared.short_strategy = short.then_some(cmd.strategy_id);
        prepared.reduction = Some((cmd.strategy_id, target));
        prepared.derivative_release = snapshot.trigger.take();
        assert!(prepared.derivative_release.is_some());
        let event = prepared.initial_submission_event(&wire, account, cause, at);
        assert!(cause.is_some() && event.causation_id == cause);
        let funding = DerivativeFunding {
            held: if short { -2 } else { 2 },
            projected: if short { -1 } else { 1 },
            debit: Decimal::ZERO,
            queue_debit: Decimal::ZERO,
            remaining: Decimal::ONE,
            adjusted_equity_nanos: 902,
            fees_nanos: 1,
        };
        let proof =
            crate::production_risk::DerivativeAdmission::new(&policy, &prepared, funding, at)
                .unwrap();
        let path = dir.path().join("protective.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let item = &config.reconciliation.instruments[index];
        journal
            .admission_writer()
            .retain_release(&cache, client, released, item)
            .unwrap();
        let pending = journal.undispatched_queue().unwrap();
        assert_eq!(pending.len(), 1);
        pending[0]
            .verify_native(
                &cache,
                client,
                cmd.trader_id,
                &config.reconciliation.instruments,
            )
            .unwrap();
        assert_eq!(pending[0].release_id(), cause);
        let mut wrong = prepared.clone();
        wrong.reduction = Some((cmd.strategy_id, PositionId::from("OTHER")));
        assert!(journal.admit_derivative(wrong, proof.clone()).is_err());
        assert!(journal.requests().is_empty());
        journal.admit_derivative(prepared, proof).unwrap();
        drop(journal);
        let rows = OrderJournal::read_order_submissions(&path, "account", None).unwrap();
        let reopened = OrderJournal::reopen(&path, "account").unwrap();
        adapter.scope.check_class_journal(&reopened).unwrap();
        verify_class_reductions(&cache, &reopened, adapter.trader, client, account).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].release_id(), cause);
        assert_eq!(rows[0].submitted, Some(event));
        assert_eq!(
            reopened.order(wire.command_id).unwrap().reduction,
            Some((cmd.strategy_id, target))
        );

        let (entry, entry_fact) = opening_evidence(snapshot.opening.as_ref().unwrap());
        drop(cache);
        let mut journal = reopened;
        drop(adapter);
        config.reconciliation.journal_path = path;
        let ts = at.as_u64();
        let amount_nanos = if option {
            100_000_000_000
        } else {
            10_000_000_000_000
        };
        let obs = BrokerOrderObservation {
            request_id: wire.command_id,
            venue_order_id: "venue-protect".into(),
            status: if filled {
                BrokerOrderStatus::Filled
            } else {
                BrokerOrderStatus::Cancelled
            },
            lots_requested: 1,
            lots_executed: i64::from(filled),
            actual_commission: None,
            stages: if filled {
                vec![BrokerFillStage {
                    trade_id: "trade-protect".into(),
                    lots: 1,
                    execution_at: (ts + 2).into(),
                    price: ExactMoney {
                        currency: Currency::RUB(),
                        amount_nanos,
                    },
                }]
            } else {
                vec![]
            },
            observed_at: (ts + 3).into(),
            order_date: Some((ts + 1).into()),
        };
        journal
            .observe_with_ioc_total(obs.clone(), filled.then_some(amount_nanos))
            .unwrap();
        drop(journal);
        let time: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let restarted = ClassExecutionClient::new(
            client,
            order.trader_id(),
            CacheView::new(shared.clone()),
            time.clone(),
            ClassMode::Sandbox(&config),
        )
        .unwrap()
        .with_order_policy(None, Some(policy), DerivativeMode::DayAndIoc, true, None)
        .unwrap();
        let (reports, facts) = {
            let owner = restarted.owner().unwrap().try_lock().unwrap();
            let journal = owner.journal();
            let reports =
                [
                    reports::order_report(account, journal.order(wire.command_id).unwrap(), &obs)
                        .unwrap(),
                ];
            let facts = journal
                .class_execution_facts(
                    wire.command_id,
                    restarted.scope.listing(id).unwrap(),
                    &restarted.scope.book,
                )
                .unwrap();
            journal
                .verify_recovery_batch(
                    &shared.borrow(),
                    client,
                    restarted.trader,
                    restarted.scope.instruments(),
                    &reports,
                )
                .unwrap();
            (reports, facts)
        };
        assert!(reports[0].reduce_only);
        let mut engine = ExecutionEngine::new(time, shared.clone(), None);
        engine.register_client(Box::new(restarted)).unwrap();

        let mut settled = facts;

        if filled {
            verify_derivative_exits(
                &shared.borrow(),
                client,
                account,
                &[entry.clone(), reports[0].clone()],
                std::slice::from_ref(&entry_fact),
            )
            .unwrap();
            engine
                .recover_retained_order_acceptance(client, &reports, &settled)
                .unwrap();
            engine
                .recover_retained_execution_source(client, settled.clone())
                .unwrap();
            assert!(
                engine
                    .recover_retained_order_terminal(client, &reports)
                    .is_err()
            );
            assert_eq!(
                shared.borrow().position(&target).unwrap().quantity,
                Quantity::from(1)
            );
            settled[0].commission = FillCommission::Final(Money::from("0.01 RUB"));
            settled[0].ts_init = (ts + 4).into();
        }

        for _ in 0..2 {
            verify_derivative_exits(
                &shared.borrow(),
                client,
                account,
                &[entry.clone(), reports[0].clone()],
                std::slice::from_ref(&entry_fact),
            )
            .unwrap();
            engine
                .recover_retained_order_acceptance(client, &reports, &settled)
                .unwrap();
            engine
                .recover_retained_execution_source(client, settled.clone())
                .unwrap();
            engine
                .recover_retained_order_terminal(client, &reports)
                .unwrap();
            engine.verify_recovered_execution_facts().unwrap();
            let cache = shared.borrow();
            let native = cache.order(&cmd.client_order_id).unwrap();
            assert_eq!(native.status(), reports[0].order_status);
            assert_eq!(native.trade_ids().len(), usize::from(filled));
            assert_eq!(
                cache.position(&target).unwrap().quantity,
                Quantity::from(if filled { 1 } else { 2 })
            );
        }
    }

    fn check_contract_stop_recovery(
        dir: &std::path::Path,
        config: &TBankSandboxExecutionConfig,
        adapter: &ClassExecutionClient,
        cache: &Rc<RefCell<Cache>>,
        released: &SubmitOrder,
        policy: &crate::production_risk::ProductionDerivativeRisk,
    ) {
        let index = config
            .terms
            .iter()
            .position(|term| term.instrument == released.instrument_id)
            .unwrap();
        let cached = cache
            .borrow()
            .try_order_owned(&released.client_order_id)
            .unwrap();
        assert!(standalone_contract_trigger(
            &cache.borrow(),
            &cached,
            adapter.derivative_mode
        ));
        let mut wire = released.clone();
        let cause = crate::orders::resolve_local_release(
            &mut wire,
            &cached,
            &cache.borrow(),
            adapter.id,
            Environment::Sandbox,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            submission_time(&wire, &cached, Some(cause)).unwrap(),
            UnixNanos::from(12)
        );
        let at = clock();
        let mut prepared = PreparedOrder::from_command(
            "account",
            &wire,
            &config.reconciliation.instruments[index],
            &config.terms[index],
            at,
            config.max_age_ns,
        )
        .unwrap();
        let mut snapshot =
            Snapshot::capture(&cache.borrow(), adapter.id, adapter.account, released).unwrap();
        let mut command = released.clone();
        let (actual, entry, sent) = adapter
            .resolve_standalone(
                &cache.borrow(),
                &mut command,
                adapter.derivative_mode,
                &mut snapshot,
            )
            .unwrap();
        assert_eq!(actual, Some(cause));
        assert!(entry.is_none());
        assert_eq!(sent, UnixNanos::from(12));
        prepared.derivative_release = snapshot.trigger.take();
        assert!(prepared.derivative_release.is_some());
        let event = prepared.initial_submission_event(&wire, adapter.account, Some(cause), at);
        let funding = DerivativeFunding {
            held: 0,
            projected: 2,
            debit: Decimal::new(90, 9),
            queue_debit: Decimal::new(90, 9),
            remaining: Decimal::new(10, 9),
            adjusted_equity_nanos: 902,
            fees_nanos: 1,
        };
        // Earlier journal records retained only the submission causation ID.
        let mut legacy = prepared.clone();
        legacy.derivative_release = None;
        let old =
            crate::production_risk::DerivativeAdmission::new(policy, &legacy, funding.clone(), at)
                .unwrap();
        let path = dir.join("legacy.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal
            .admit_derivative(legacy.clone(), old.clone())
            .unwrap();
        drop(journal);
        let reopened = OrderJournal::reopen(&path, "account").unwrap();
        verify_class_reductions(
            &cache.borrow(),
            &reopened,
            adapter.trader,
            adapter.id,
            adapter.account,
        )
        .unwrap();
        let proof =
            crate::production_risk::DerivativeAdmission::new(policy, &prepared, funding, at)
                .unwrap();
        let path = dir.join("ioc.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(prepared.clone()).unwrap();
        assert!(adapter.scope.check_contract_pending(&journal).is_err());
        let path = dir.join("profiled.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let item = &config.reconciliation.instruments[index];
        let writer = journal.admission_writer();
        writer
            .retain_release(&cache.borrow(), adapter.id, released, item)
            .unwrap();
        assert!(
            writer
                .retain_release(&cache.borrow(), adapter.id, released, item)
                .is_err()
        );
        assert_eq!(journal.undispatched_queue().unwrap().len(), 1);
        check_undispatched_release(dir, config, adapter, released, &cached, cause);
        assert!(journal.admit_derivative(legacy, proof.clone()).is_err());
        assert!(journal.admit_derivative(prepared.clone(), old).is_err());
        let mut changed = prepared.clone();
        changed
            .derivative_release
            .as_mut()
            .unwrap()
            .release
            .released_price = Price::from("99.50");
        assert!(journal.admit_derivative(changed, proof.clone()).is_err());
        let mut changed = prepared.clone();
        changed
            .derivative_release
            .as_mut()
            .unwrap()
            .limit
            .instrument_id = InstrumentId::from("OTHER.MOEX");
        assert!(journal.admit_derivative(changed, proof.clone()).is_err());
        assert!(journal.requests().is_empty());
        journal.admit_derivative(prepared, proof).unwrap();
        assert!(journal.undispatched_queue().unwrap().is_empty());
        drop(journal);
        let submissions = OrderJournal::read_order_submissions(&path, "account", None).unwrap();
        assert_eq!(submissions.len(), 1);
        let row = &submissions[0];
        assert_eq!(
            row.source,
            crate::order_journal::SubmissionSource::OrderEmulator
        );
        assert_eq!(row.submitted, Some(event));
        assert_eq!(row.release_id(), Some(cause));
        let decisions: Vec<serde_json::Value> = serde_json::from_str(
            &OrderJournal::read_derivative_admissions_json(&path, "account", None).unwrap(),
        )
        .unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0]["source"], "order_emulator");
        assert_eq!(decisions[0]["release_id"], cause.to_string());
        let trigger = &decisions[0]["admission"]["trigger"];
        assert_eq!(trigger["release_id"], cause.to_string());
        let OrderEventAny::Initialized(first) = &cached.events_ref()[0] else {
            panic!("missing stop");
        };
        assert_eq!(trigger["original_id"], first.event_id.to_string());
        assert_eq!(
            trigger["limit_id"],
            released.order_init.event_id.to_string()
        );
        assert_eq!(trigger["released_at"], 12);
        assert_eq!(
            decisions[0]["initial_request_id"],
            wire.command_id.to_string()
        );
        let reopened = OrderJournal::reopen(&path, "account").unwrap();
        adapter.scope.check_class_journal(&reopened).unwrap();
        verify_class_reductions(
            &cache.borrow(),
            &reopened,
            adapter.trader,
            adapter.id,
            adapter.account,
        )
        .unwrap();
        let retained = reopened.order(wire.command_id).unwrap();

        for change in ["trigger", "stop_price", "limit", "release"] {
            let mut events = cached.events_ref().to_vec();
            let [
                OrderEventAny::Initialized(original),
                ..,
                OrderEventAny::Initialized(limit),
                OrderEventAny::Released(release),
            ] = events.as_mut_slice()
            else {
                panic!("expected emulated limit");
            };

            match change {
                "trigger" => original.event_id = UUID4::new(),
                "stop_price" => original.trigger_price = Some(Price::from("99.50")),
                "limit" => limit.event_id = UUID4::new(),
                _ => release.released_price = Price::from("99.50"),
            }
            let altered = OrderAny::from_events(events).unwrap();
            assert!(crate::recovery::verify_retained_release(retained, &altered, event).is_err());
        }
        let mut wrong = event;
        wrong.causation_id = Some(UUID4::new());
        assert!(
            crate::recovery::verify_retained_release(
                reopened.order(wire.command_id).unwrap(),
                &cached,
                wrong
            )
            .is_err()
        );
        assert_eq!(
            reopened
                .submission_intent(wire.command_id)
                .unwrap()
                .release_submission(),
            Some(event)
        );
        assert_eq!(event.causation_id, Some(cause));

        if wire.order_init.time_in_force == TimeInForce::Day {
            let mut config = config.clone();
            config.reconciliation.journal_path = path;
            check_working_contract_stop(&config, adapter, cache, reopened, wire.command_id, policy);
        }
    }

    fn check_undispatched_release(
        dir: &std::path::Path,
        config: &TBankSandboxExecutionConfig,
        adapter: &ClassExecutionClient,
        cmd: &SubmitOrder,
        cached: &OrderAny,
        cause: UUID4,
    ) {
        use nautilus_execution::engine::ExecutionEngine;

        use crate::recovery::InterruptedReleases;

        let mut config = config.clone();
        let path = dir.join("interrupted-release.jsonl");
        config.reconciliation.journal_path = path.clone();
        let client = adapter.id;
        let account = adapter.account;
        let id = cmd.client_order_id;
        let mut native = Cache::default();
        native
            .add_order(cached.clone(), None, Some(client), false)
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        let cache = Rc::new(RefCell::new(native));
        let mut time = VirtualClock::new();
        time.advance_time(20.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(time));
        let restarted = ClassExecutionClient::new(
            client,
            cmd.trader_id,
            CacheView::new(cache.clone()),
            clock.clone(),
            ClassMode::Sandbox(&config),
        )
        .unwrap();
        let held = Rc::clone(&restarted.interrupted_releases);
        *held.borrow_mut() =
            InterruptedReleases::capture(&cache.borrow(), client, cmd.trader_id, |_| true);
        assert!(
            held.borrow()
                .require_clear(&cache.borrow(), account)
                .is_err()
        );
        let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
        engine.register_client(Box::new(restarted)).unwrap();
        let mut events = cached.events_ref().to_vec();
        let Some(OrderEventAny::Released(event)) = events.last_mut() else {
            panic!("expected release");
        };
        event.event_id = UUID4::new();
        let other = OrderAny::from_events(events).unwrap();
        cache
            .borrow_mut()
            .add_order(other, None, Some(client), true)
            .unwrap();
        assert!(engine.recover_retained_order_terminal(client, &[]).is_err());
        assert_eq!(
            cache.borrow().order(&id).unwrap().status(),
            OrderStatus::Released
        );
        cache
            .borrow_mut()
            .add_order(cached.clone(), None, Some(client), true)
            .unwrap();

        for _ in 0..2 {
            engine.recover_retained_order_terminal(client, &[]).unwrap();
            let cache = cache.borrow();
            let order = cache.order(&id).unwrap();
            assert_eq!(order.status(), OrderStatus::Denied);
            assert_eq!(order.events_ref().len(), cached.events_ref().len() + 1);
            let OrderEventAny::Denied(denial) = order.last_event() else {
                panic!("expected denial");
            };
            assert_eq!(denial.causation_id, Some(cause));
            assert!(order.account_id().is_none());
            held.borrow().require_clear(&cache, account).unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
    }

    fn check_working_contract_stop(
        config: &TBankSandboxExecutionConfig,
        adapter: &ClassExecutionClient,
        cache: &Rc<RefCell<Cache>>,
        mut journal: OrderJournal,
        request: UUID4,
        policy: &crate::production_risk::ProductionDerivativeRisk,
    ) {
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::financial::ExactMoney;

        use crate::orders::{BrokerFillStage, BrokerOrderObservation, BrokerOrderStatus};

        let client = adapter.id;
        let account = adapter.account;
        let order = journal.order(request).unwrap();
        let event = order.release_submission().unwrap();
        let id = order.client_order_id();
        let item = adapter.scope.listing(order.instrument()).unwrap();
        let future = item.manifest.family == InstrumentFamily::Future;
        let at = event.ts_event.as_u64();
        let mut obs = BrokerOrderObservation {
            request_id: request,
            venue_order_id: "venue-stop".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 2,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: (at + 2).into(),
            order_date: Some((at + 1).into()),
        };
        journal.observe(obs.clone()).unwrap();
        journal.verify_class_reservation(request).unwrap();
        assert!(journal.verify_class_peer(request).is_err());
        let report = reports::order_report(account, journal.order(request).unwrap(), &obs).unwrap();
        verify_class_working_orders(
            &cache.borrow(),
            adapter.trader,
            client,
            account,
            &[report],
            &[],
            Some(&journal),
        )
        .unwrap();
        assert_eq!(
            cache.borrow().order(&id).unwrap().status(),
            OrderStatus::Released
        );
        obs.status = BrokerOrderStatus::Partial;
        obs.lots_executed = 1;
        obs.observed_at = (at + 4).into();
        obs.stages.push(BrokerFillStage {
            trade_id: "trade-stop".into(),
            lots: 1,
            execution_at: (at + 3).into(),
            price: ExactMoney {
                currency: Currency::RUB(),
                amount_nanos: if future {
                    9_900_000_000_000
                } else {
                    99_000_000_000
                },
            },
        });
        journal.observe(obs.clone()).unwrap();
        drop(journal);

        let time: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let restarted = ClassExecutionClient::new(
            client,
            adapter.trader,
            CacheView::new(cache.clone()),
            time.clone(),
            ClassMode::Sandbox(config),
        )
        .unwrap()
        .with_order_policy(
            None,
            Some(policy.clone()),
            adapter.derivative_mode,
            true,
            None,
        )
        .unwrap();
        let owner = Arc::clone(restarted.owner().unwrap());
        let (reports, facts) = {
            let owner = owner.try_lock().unwrap();
            let journal = owner.journal();
            let reports =
                [reports::order_report(account, journal.order(request).unwrap(), &obs).unwrap()];
            let facts = journal
                .class_execution_facts(request, item, &adapter.scope.book)
                .unwrap();
            let verify = |facts: &[ExecutionFillFact]| {
                verify_class_working_orders(
                    &cache.borrow(),
                    adapter.trader,
                    client,
                    account,
                    &reports,
                    facts,
                    Some(journal),
                )
            };
            assert!(verify(&[]).is_err());
            verify(&facts).unwrap();
            (reports, facts)
        };
        let mut engine = ExecutionEngine::new(time, cache.clone(), None);
        engine.register_client(Box::new(restarted)).unwrap();
        let mut wrong = reports.clone();
        wrong[0].venue_order_id = VenueOrderId::from("unknown");
        assert!(
            engine
                .recover_retained_order_acceptance(client, &wrong, &facts)
                .is_err()
        );
        assert_eq!(
            cache.borrow().order(&id).unwrap().status(),
            OrderStatus::Released
        );

        for _ in 0..2 {
            engine
                .recover_retained_order_acceptance(client, &reports, &facts)
                .unwrap();
            engine
                .recover_retained_execution_source(client, facts.clone())
                .unwrap();
            let native = cache.borrow().try_order_owned(&id).unwrap();
            assert_eq!(native.status(), OrderStatus::PartiallyFilled);
            assert_eq!(native.leaves_qty(), Quantity::from(1));
            assert_eq!(native.trade_ids().len(), 1);
            let owner = owner.try_lock().unwrap();
            adapter
                .scope
                .validate_derivative_cancels(
                    &owner,
                    &HashMap::from([(id, native.clone())]),
                    clock(),
                )
                .unwrap();
            assert!(
                adapter
                    .scope
                    .validate_derivative_cancels(
                        &owner,
                        &HashMap::from([(ClientOrderId::from("wrong"), native)]),
                        clock()
                    )
                    .is_err()
            );
        }
    }

    #[rstest::rstest]
    fn derivative_release_requires_the_original_trading_window(
        #[values(InstrumentFamily::Future, InstrumentFamily::Option)] family: InstrumentFamily,
    ) {
        let (_dir, mut adapter, cache, list, _) =
            fixture(false, OrderSide::Buy, Money::from("5000 RUB"));
        adapter.scope.verified.manifest.family = family;
        let cache = cache.borrow();
        let order = cache
            .try_order_owned(&list.order_list.client_order_ids[0])
            .unwrap();
        let instrument = if family == InstrumentFamily::Option {
            InstrumentAny::OptionContract(crate::class_execution::tests::replay_option(
                order.instrument_id(),
            ))
        } else {
            InstrumentAny::FuturesContract(crate::class_execution::tests::replay_future(
                order.instrument_id(),
            ))
        };
        assert!(
            adapter
                .admission
                .transition(ClassAdmission::Offline, ClassAdmission::Ready)
        );

        for (start, last, expiry, allowed) in [
            ("1970", Some("2098"), "2099", true),
            ("1970", Some("1971"), "2099", false),
            ("1970", Some("2098"), "1972", false),
            ("2097", Some("2098"), "2099", false),
            ("1970", None, "2099", false),
        ] {
            let date = |year: &str| format!("{year}-01-01T00:00:00Z");
            adapter.scope.verified.source = serde_json::json!({"instrument":{
                "firstTradeDate":date(start),
                "lastTradeDate":last.map(date),
                "expirationDate":date(expiry),
            }});
            let check = adapter.order_release_check().unwrap();
            assert_eq!(check(&cache, &order), allowed);
            if allowed {
                let mut other = Cache::default();
                other
                    .add_account(cache.account(&adapter.account).unwrap().cloned())
                    .unwrap();
                assert!(check(&other, &order));
                ioc_position(
                    &mut other,
                    &instrument,
                    ClientId::from("OTHER"),
                    adapter.account,
                    OrderSide::Sell,
                );
                assert!(!check(&other, &order));
            }
        }
    }

    #[rstest::rstest]
    fn class_release_check_follows_recovery_after_registration() {
        use nautilus_model::events::{OrderRejected, OrderReleased, OrderSubmitted};

        use crate::recovery::InterruptedReleases;

        let (_dir, adapter, cache, list, _) =
            fixture(true, OrderSide::Buy, Money::from("5000 RUB"));
        let mut cache = cache.borrow_mut();
        let check = adapter.order_release_check().unwrap();
        let order = cache
            .try_order_owned(&list.order_list.client_order_ids[0])
            .unwrap();
        let peer = cache
            .try_order_owned(&list.order_list.client_order_ids[1])
            .unwrap();
        let account = adapter.account;
        let client = adapter.id;
        let trader = adapter.trader;
        assert!(
            adapter
                .admission
                .transition(ClassAdmission::Offline, ClassAdmission::Ready)
        );
        assert!(check(&cache, &peer));
        let release_id = UUID4::new();
        cache
            .update_order(&OrderEventAny::Released(OrderReleased::new(
                trader,
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                Price::from("100.00"),
                release_id,
                12.into(),
                12.into(),
                None,
            )))
            .unwrap();
        cache.build_index();
        *adapter.interrupted_releases.borrow_mut() =
            InterruptedReleases::capture(&cache, client, trader, |id| id == order.instrument_id());
        assert!(!check(&cache, &peer));
        let submitted = OrderSubmitted::new(
            trader,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            account,
            UUID4::new(),
            13.into(),
            13.into(),
            Some(release_id),
        );
        cache
            .update_order(&OrderEventAny::Submitted(submitted))
            .unwrap();
        adapter
            .interrupted_releases
            .borrow()
            .require_clear(&cache, account)
            .unwrap();
        assert!(!check(&cache, &peer));
        cache
            .update_order(&OrderEventAny::Rejected(OrderRejected::new(
                trader,
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                account,
                "rejected".into(),
                UUID4::new(),
                14.into(),
                14.into(),
                false,
                false,
                None,
            )))
            .unwrap();
        assert!(check(&cache, &peer));
        drop(adapter);
        assert!(!check(&cache, &peer));
    }

    #[rstest::rstest]
    #[case::day(TimeInForce::Day)]
    #[case::ioc(TimeInForce::Ioc)]
    #[case::fok(TimeInForce::Fok)]
    fn reported_bond_risk_accepts_only_the_emulator_released_limit(#[case] tif: TimeInForce) {
        use nautilus_common::{
            messages::execution::TradingCommand,
            msgbus::{self, MessagingSwitchboard, stubs::get_typed_into_message_saving_handler},
        };
        use nautilus_execution::order_emulator::emulator::OrderEmulator;
        use nautilus_model::{data::QuoteTick, enums::TriggerType};
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};

        let (dir, adapter, cache, list, config) =
            fixture(true, OrderSide::Buy, Money::from("5000 RUB"));
        let instrument = list.instrument_id;
        let client = adapter.id;
        let account = adapter.account;
        cache
            .borrow_mut()
            .set_order_release_check(client, adapter.order_release_check());
        let gate = Arc::clone(&adapter.admission);
        let lane = Arc::clone(&adapter.commands);
        let reference = Arc::clone(&adapter.bond_reference);
        let mut clock = VirtualClock::new();
        clock.advance_time(12.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut risk = RiskEngine::new(
            RiskEngineConfig::default(),
            portfolio,
            clock.clone(),
            cache.clone(),
        );
        risk.register_bond_submit_route(
            instrument,
            Rc::new(move |risk, cmd| {
                let economics = adapter.reported_bond_order_economics(cmd)?;
                risk.submit_reported_bond(cmd, client, account, economics)
            }),
        )
        .unwrap();
        let risk = Rc::new(RefCell::new(risk));
        RiskEngine::register_msgbus_handlers(&risk);
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        let order = OrderTestBuilder::new(OrderType::StopLimit)
            .instrument_id(instrument)
            .client_order_id(ClientOrderId::from("BOND-STOP"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(1))
            .time_in_force(tif)
            .trigger_price(Price::from("100.00"))
            .price(Price::from("100.25"))
            .emulation_trigger(TriggerType::BidAsk)
            .build();
        let cmd = SubmitOrder::from_order(
            &order,
            order.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            11.into(),
        );
        cache
            .borrow_mut()
            .add_order(order, None, Some(client), false)
            .unwrap();
        let mut emulator = OrderEmulator::new(clock, cache.clone());
        emulator.handle_submit_order(&cmd);
        assert!(execution.get_messages().is_empty());
        let tick = QuoteTick::new(
            instrument,
            Price::from("99.99"),
            Price::from("100.00"),
            Quantity::from(2),
            Quantity::from(2),
            12.into(),
            12.into(),
        );
        cache.borrow_mut().add_quote(tick).unwrap();
        let held = || {
            assert!(execution.get_messages().is_empty());
            assert_eq!(
                cache.borrow().order(&cmd.client_order_id).unwrap().status(),
                OrderStatus::Emulated
            );
        };
        emulator.on_quote_tick(tick);
        held();
        assert!(gate.transition(ClassAdmission::Offline, ClassAdmission::Ready));
        let busy = reserve_command(&lane).unwrap();
        emulator.on_quote_tick(tick);
        held();
        drop(busy);
        let fresh = reference.read().unwrap().observed_at;
        reference.write().unwrap().observed_at = 1.into();
        emulator.on_quote_tick(tick);
        held();
        reference.write().unwrap().observed_at = fresh;
        emulator.on_quote_tick(tick);
        emulator.on_quote_tick(tick);
        let commands = execution.get_messages();
        let [TradingCommand::SubmitOrder(released)] = commands.as_slice() else {
            panic!("expected exactly one bond limit after risk admission");
        };
        assert_eq!(released.order_init.order_type, OrderType::Limit);
        let cached = cache.borrow().order_owned(&cmd.client_order_id).unwrap();
        assert_eq!(released.order_init.time_in_force, tif);
        crate::orders::validate_local_release(released, &cached).unwrap();
        assert!(crate::orders::validate_local_release(&cmd, &cached).is_err());
        assert_eq!(
            crate::orders::bond_admission_time(released, &cached).unwrap(),
            UnixNanos::from(12)
        );
        assert!(crate::orders::bond_admission_time(&cmd, &cached).is_err());
        check_released_bond_intent(
            dir.path(),
            &config,
            &cache.borrow(),
            released,
            client,
            account,
        );
    }

    fn check_released_bond_intent(
        dir: &std::path::Path,
        config: &TBankSandboxExecutionConfig,
        cache: &Cache,
        released: &SubmitOrder,
        client: ClientId,
        account: AccountId,
    ) {
        let cached = cache.try_order_owned(&released.client_order_id).unwrap();
        let mut wire = released.clone();
        let cause = crate::orders::resolve_local_release(
            &mut wire,
            &cached,
            cache,
            client,
            Environment::Sandbox,
        )
        .unwrap()
        .unwrap();
        let entry = resolve_class_target(&mut wire, &cached, cache, client, account, &[]).unwrap();
        assert_eq!(entry.is_some(), released.order_init.reduce_only);
        let mut issue = config.reconciliation.instruments[0].clone();
        let at = if released.order_init.time_in_force == TimeInForce::Fok {
            // Use the fixture's Thursday for FOK even on a weekend test run.
            issue.observed_at = UnixNanos::from(30_u64);
            issue.observed_at
        } else {
            clock()
        };
        let mut prepared = PreparedOrder::from_command(
            "account",
            &wire,
            &issue,
            &config.terms[0],
            at,
            config.max_age_ns,
        )
        .unwrap();
        let body = prepared.request_body().unwrap();
        let expected = match released.order_init.time_in_force {
            TimeInForce::Day => "TIME_IN_FORCE_DAY",
            TimeInForce::Ioc => "TIME_IN_FORCE_FILL_AND_KILL",
            TimeInForce::Fok => "TIME_IN_FORCE_FILL_OR_KILL",
            _ => panic!("unexpected bond instruction"),
        };
        assert_eq!(body["timeInForce"], expected);
        assert_eq!(body["priceType"], "PRICE_TYPE_POINT");
        assert_eq!(body["confirmMarginTrade"], false);
        let event = prepared.initial_submission_event(&wire, account, Some(cause), at);
        assert_eq!(event.causation_id, Some(cause));
        let path = dir.join("released.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(prepared.clone()).unwrap();
        drop(journal);
        let mut reopened = OrderJournal::reopen(&path, "account").unwrap();
        let request = reopened.request_for_client(wire.client_order_id).unwrap();
        assert_eq!(
            reopened
                .submission_intent(request)
                .unwrap()
                .release_submission(),
            Some(event)
        );
        assert!(reopened.admit_submit(prepared).is_err());
        assert_eq!(reopened.requests(), vec![request]);
    }

    fn reported_bond_statement(
        account: AccountId,
        id: InstrumentId,
        cash: Money,
        trade: &str,
    ) -> AccountState {
        use nautilus_core::Params;
        use nautilus_model::{financial::ReportedBondValuation, identifiers::TradeId};

        let value = ReportedBondValuation {
            account,
            instrument: id,
            currency: cash.currency,
            quantity: Decimal::from(2),
            last_trade: TradeId::from(trade),
            last_fill_at: 14.into(),
            observed_at: 20.into(),
            valid_until: 30.into(),
            remaining_dirty_basis: 2_000_000_000_000,
            realized_net: -10_000_000,
            dirty_mark: None,
            accrued_mark: None,
        };
        let mut event = AccountState::new(
            account,
            AccountType::Cash,
            vec![AccountBalance::new(cash, Money::zero(cash.currency), cash)],
            vec![],
            true,
            UUID4::new(),
            20.into(),
            21.into(),
            Some(cash.currency),
        );
        event.info = Some(Params::new(
            [(ReportedBondValuation::KEY.to_owned(), value.to_value())].into(),
        ));
        event
    }

    #[rstest::rstest]
    fn reported_bond_exit_requires_settled_fee_and_original_fill_after_recovery() {
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};

        let cash = Money::from("5000 RUB");
        let (_dir, adapter, cache, list, _) = fixture(true, OrderSide::Sell, cash);
        let account = adapter.account;
        let id = list.instrument_id;
        let bond = cache.borrow().instrument(&id).unwrap().clone();
        let target = ioc_position(
            &mut cache.borrow_mut(),
            &bond,
            adapter.id,
            account,
            OrderSide::Sell,
        );
        let mut clock = VirtualClock::new();
        clock.advance_time(25.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut risk = RiskEngine::new(
            RiskEngineConfig::default(),
            portfolio.clone_shallow(),
            clock,
            cache.clone(),
        );
        risk.register_reported_bond_client(Rc::new(adapter))
            .unwrap();
        cache
            .borrow_mut()
            .update_account_state(&reported_bond_statement(account, id, cash, "T1"))
            .unwrap();

        let available = || portfolio.closable_bond_positions(&id, &account, &list.strategy_id);
        let opening = cache.borrow().position(&target).unwrap().opening_order_id;
        let mut events = cache
            .borrow()
            .order(&opening)
            .unwrap()
            .events_ref()
            .to_vec();
        let Some(OrderEventAny::Filled(fill)) = events.last_mut() else {
            panic!("missing opening fill");
        };
        let fee = fill.commission.take().unwrap();
        let trade = fill.trade_id;
        let mut position = Position::from_reported_bond_fill(&bond, fill.clone()).unwrap();
        let restore = |events: &[OrderEventAny]| {
            let order = OrderAny::from_events(events.to_vec()).unwrap();
            cache.borrow_mut().replace_order(&order).unwrap();
        };
        restore(&events);
        cache
            .borrow_mut()
            .replace_position(&position, OmsType::Netting, false, false)
            .unwrap();
        assert_eq!(available(), None);
        position
            .finalize_execution_commission(opening, trade, fee)
            .unwrap();
        cache
            .borrow_mut()
            .replace_position(&position, OmsType::Netting, false, false)
            .unwrap();

        for _ in 0..2 {
            restore(&events);
            assert_eq!(available(), Some(vec![(target, Decimal::from(2))]));
        }
        let Some(OrderEventAny::Filled(fill)) = events.last_mut() else {
            panic!("missing opening fill");
        };
        fill.commission = Some(Money::from("0.02 RUB"));
        restore(&events);
        assert_eq!(available(), None);
        let Some(OrderEventAny::Filled(fill)) = events.last_mut() else {
            panic!("missing opening fill");
        };
        fill.commission = None;
        fill.event_id = UUID4::new();
        restore(&events);
        assert_eq!(available(), None);
    }

    #[derive(Debug)]
    struct BondExitStrategy {
        core: StrategyCore,
    }

    impl DataActor for BondExitStrategy {}

    nautilus_strategy!(BondExitStrategy);

    #[rstest::rstest]
    #[case::day(TimeInForce::Day)]
    #[case::ioc(TimeInForce::Ioc)]
    #[case::fok(TimeInForce::Fok)]
    fn reported_bond_strategy_stop_waits_for_guarded_release(
        #[case] tif: TimeInForce,
        #[values(OrderType::StopLimit, OrderType::LimitIfTouched)] kind: OrderType,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    ) {
        use nautilus_common::{
            messages::execution::TradingCommand,
            msgbus::{self, MessagingSwitchboard, stubs::get_typed_into_message_saving_handler},
        };
        use nautilus_execution::order_emulator::emulator::OrderEmulator;
        use nautilus_model::{
            data::QuoteTick,
            enums::{TradingState, TriggerType},
        };
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};
        use nautilus_trading::{Strategy, StrategyConfig};

        let (dir, mut adapter, cache, list, config) = fixture(true, side, Money::from("5000 RUB"));
        let instrument = list.instrument_id;
        let client = adapter.id;
        let account = adapter.account;
        let gate = Arc::clone(&adapter.admission);
        let venue_clock = Rc::new(RefCell::new(VirtualClock::new()));
        adapter.node_clock = venue_clock.clone();
        let adapter = Rc::new(adapter);
        let mut clock = VirtualClock::new();
        clock.advance_time(25.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut risk = RiskEngine::new(
            RiskEngineConfig::default(),
            portfolio.clone_shallow(),
            clock.clone(),
            cache.clone(),
        );
        let target = (side == OrderSide::Sell).then(|| {
            let bond = cache.borrow().instrument(&instrument).unwrap().clone();
            let position = ioc_position(&mut cache.borrow_mut(), &bond, client, account, side);
            cache
                .borrow_mut()
                .update_account_state(&reported_bond_statement(
                    account,
                    instrument,
                    Money::from("5000 RUB"),
                    "T1",
                ))
                .unwrap();
            risk.set_trading_state(TradingState::Reducing);
            position
        });
        let mut strategy = BondExitStrategy {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(list.strategy_id),
                ..Default::default()
            }),
        };
        strategy
            .core
            .register(
                list.trader_id,
                clock.clone(),
                cache.clone(),
                Rc::new(RefCell::new(portfolio)),
            )
            .unwrap();
        let emulator = Rc::new(RefCell::new(OrderEmulator::new(clock, cache.clone())));
        OrderEmulator::register_msgbus_handlers(&emulator);
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        let id = ClientOrderId::from("STRATEGY-BOND-STOP");
        let stop = |trigger, tif| {
            OrderTestBuilder::new(kind)
                .trader_id(list.trader_id)
                .strategy_id(list.strategy_id)
                .instrument_id(instrument)
                .client_order_id(id)
                .side(side)
                .reduce_only(target.is_some())
                .quantity(Quantity::from(1))
                .time_in_force(tif)
                .trigger_price(Price::from(
                    if kind == OrderType::LimitIfTouched && target.is_some() {
                        "99.99"
                    } else {
                        "100.00"
                    },
                ))
                .price(Price::from(if target.is_some() {
                    "99.75"
                } else {
                    "100.25"
                }))
                .emulation_trigger(trigger)
                .build()
        };
        let order = stop(TriggerType::BidAsk, tif);
        let submit = |strategy: &mut BondExitStrategy, order, client| {
            strategy.submit_order(order, target, client, None)
        };
        assert!(submit(&mut strategy, order.clone(), Some(client)).is_err());
        let supports = |client, tif| {
            cache
                .borrow()
                .supports_bond_trigger_tif(instrument, list.strategy_id, client, tif)
        };
        risk.register_reported_bond_client(adapter.clone()).unwrap();
        assert!(!supports(Some(client), tif));
        assert!(submit(&mut strategy, order.clone(), Some(client)).is_err());
        cache
            .borrow_mut()
            .set_order_release_check(client, adapter.order_release_check());
        let risk = Rc::new(RefCell::new(risk));
        RiskEngine::register_msgbus_handlers(&risk);
        assert!(supports(Some(client), tif));
        assert!(!supports(Some(client), TimeInForce::Gtd));
        assert!(!supports(None, tif));
        assert!(!supports(Some(ClientId::from("OTHER")), tif));
        assert!(submit(&mut strategy, order.clone(), None).is_err());
        assert!(submit(&mut strategy, order.clone(), Some(ClientId::from("OTHER"))).is_err());
        assert!(
            submit(
                &mut strategy,
                stop(TriggerType::LastPrice, tif),
                Some(client)
            )
            .is_err()
        );
        assert!(
            submit(
                &mut strategy,
                stop(TriggerType::BidAsk, TimeInForce::Gtc),
                Some(client)
            )
            .is_err()
        );

        if tif != TimeInForce::Day {
            cache
                .borrow_mut()
                .bind_reported_bond_stop_routes(client, account, &[instrument], &[TimeInForce::Day])
                .unwrap();
            assert!(cache.borrow().has_guarded_bond_route(client, instrument));
            assert!(!supports(Some(client), tif));
            assert!(submit(&mut strategy, order.clone(), Some(client)).is_err());
            cache
                .borrow_mut()
                .bind_reported_bond_stop_routes(
                    client,
                    account,
                    &[instrument],
                    adapter.reported_bond_stop_tifs(),
                )
                .unwrap();
        }
        assert!(!cache.borrow().order_exists(&id));
        submit(&mut strategy, order, Some(client)).unwrap();
        let tick = QuoteTick::new(
            instrument,
            Price::from("99.99"),
            Price::from("100.00"),
            Quantity::from(2),
            Quantity::from(2),
            25.into(),
            25.into(),
        );
        cache.borrow_mut().add_quote(tick).unwrap();
        let held = || {
            emulator.borrow_mut().on_quote_tick(tick);
            assert!(execution.get_messages().is_empty());
            assert_eq!(
                cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Emulated
            );
        };
        held();
        assert!(gate.transition(ClassAdmission::Offline, ClassAdmission::Ready));
        cache.borrow_mut().set_order_release_check(client, None);
        held();
        cache
            .borrow_mut()
            .set_order_release_check(client, adapter.order_release_check());
        cache
            .borrow_mut()
            .add_client_account(client, AccountId::from("TBANK_SANDBOX-other"));
        assert!(!supports(Some(client), tif));
        held();
        cache.borrow_mut().add_client_account(client, account);
        assert!(
            cache
                .borrow()
                .supports_guarded_bond_tif(client, instrument, tif)
        );

        if tif == TimeInForce::Fok {
            cache
                .borrow_mut()
                .bind_reported_bond_stop_routes(client, account, &[instrument], &[TimeInForce::Day])
                .unwrap();
            assert!(
                !cache
                    .borrow()
                    .supports_guarded_bond_tif(client, instrument, tif)
            );
            held();
            cache
                .borrow_mut()
                .bind_reported_bond_stop_routes(
                    client,
                    account,
                    &[instrument],
                    adapter.reported_bond_stop_tifs(),
                )
                .unwrap();
            // The Unix epoch was a Thursday. Hold through Saturday in Moscow.
            venue_clock
                .borrow_mut()
                .advance_time(172_800_000_000_000_u64.into(), true);
            held();
            venue_clock
                .borrow_mut()
                .advance_time(345_600_000_000_000_u64.into(), true);
        }
        emulator.borrow_mut().on_quote_tick(tick);
        emulator.borrow_mut().on_quote_tick(tick);
        let messages = execution.get_messages();
        let [TradingCommand::SubmitOrder(cmd)] = messages.as_slice() else {
            panic!("expected exactly one strategy bond release");
        };
        assert_eq!(cmd.client_order_id, id);
        assert_eq!(cmd.position_id, target);
        assert_eq!(cmd.order_init.order_side, side);
        assert_eq!(cmd.order_init.reduce_only, target.is_some());
        let mut wire = cmd.clone();
        let mut snapshot = Snapshot::capture(&cache.borrow(), client, account, cmd).unwrap();
        let (release, entry, at) = adapter
            .resolve_standalone(
                &cache.borrow(),
                &mut wire,
                adapter.derivative_mode,
                &mut snapshot,
            )
            .unwrap();
        assert!(release.is_some());
        assert_eq!(entry.is_some(), target.is_some());
        assert_eq!(at, UnixNanos::from(25));
        assert_eq!(cmd.client_id, Some(client));
        assert_eq!(cmd.order_init.order_type, OrderType::Limit);
        assert_eq!(cmd.order_init.time_in_force, tif);
        check_released_bond_intent(dir.path(), &config, &cache.borrow(), cmd, client, account);
    }

    #[rstest::rstest]
    fn reported_bond_strategy_exit_routes_once_through_reducing_risk() {
        use nautilus_common::{
            messages::execution::TradingCommand,
            msgbus::{self, MessagingSwitchboard, stubs::get_typed_into_message_saving_handler},
        };
        use nautilus_model::enums::TradingState;
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};
        use nautilus_trading::{Strategy, StrategyConfig};

        let cash = Money::from("5000 RUB");
        let (_dir, adapter, cache, list, _) = fixture(true, OrderSide::Sell, cash);
        let account = adapter.account;
        let client = adapter.id;
        let id = list.instrument_id;
        let bond = cache.borrow().instrument(&id).unwrap().clone();
        let target = ioc_position(
            &mut cache.borrow_mut(),
            &bond,
            client,
            account,
            OrderSide::Sell,
        );
        let mut clock = VirtualClock::new();
        clock.advance_time(25.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut risk = RiskEngine::new(
            RiskEngineConfig::default(),
            portfolio.clone_shallow(),
            clock.clone(),
            cache.clone(),
        );
        risk.register_reported_bond_client(Rc::new(adapter))
            .unwrap();
        risk.set_trading_state(TradingState::Reducing);
        let mut strategy = BondExitStrategy {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(list.strategy_id),
                ..Default::default()
            }),
        };
        strategy
            .core
            .register(
                list.trader_id,
                clock,
                cache.clone(),
                Rc::new(RefCell::new(portfolio)),
            )
            .unwrap();
        let (handler, requests) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::risk_engine_queue_execute(),
            handler,
        );
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        let close = |strategy: &mut BondExitStrategy| {
            strategy.close_position_limit(
                account,
                target,
                Price::from("100.00"),
                TimeInForce::Ioc,
                None,
            )
        };
        assert!(close(&mut strategy).is_err());
        assert!(requests.get_messages().is_empty());
        cache
            .borrow_mut()
            .update_account_state(&reported_bond_statement(account, id, cash, "T1"))
            .unwrap();
        let order_id = close(&mut strategy).unwrap();
        assert!(close(&mut strategy).is_err());
        let messages = requests.get_messages();
        assert_eq!(messages.len(), 1);
        risk.execute(messages[0].clone());
        let routed = execution.get_messages();
        let [TradingCommand::SubmitOrder(cmd)] = routed.as_slice() else {
            panic!("expected exactly one reported bond exit");
        };
        assert_eq!(cmd.client_order_id, order_id);
        assert_eq!(cmd.position_id, Some(target));
        assert_eq!(cmd.client_id, Some(client));
        assert!(cmd.order_init.reduce_only);
        assert_eq!(cmd.order_init.order_side, OrderSide::Sell);
        assert_eq!(cmd.order_init.quantity, Quantity::from(2));
        assert_eq!(cmd.order_init.time_in_force, TimeInForce::Ioc);
    }

    #[rstest::rstest]
    #[case::before_receipt(1, 20, "T1", false)]
    #[case::at_receipt(1, 21, "T1", true)]
    #[case::full(2, 30, "T1", true)]
    #[case::partial(1, 30, "T1", true)]
    #[case::expired(1, 31, "T1", false)]
    #[case::wrong_trade(1, 30, "T2", false)]
    fn reported_bond_reduction_requires_current_owned_title(
        #[case] quantity: u64,
        #[case] now: u64,
        #[case] trade: &str,
        #[case] allowed: bool,
    ) {
        use nautilus_common::{
            messages::execution::TradingCommand,
            msgbus::{self, MessagingSwitchboard, stubs::get_typed_into_message_saving_handler},
        };
        use nautilus_model::enums::TradingState;
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};

        let cash = Money::from("5000 RUB");
        let (_dir, adapter, cache, list, _) = fixture(true, OrderSide::Sell, cash);
        let account = adapter.account;
        let client = adapter.id;
        let id = list.instrument_id;
        let bond = cache.borrow().instrument(&id).unwrap().clone();
        let mut command = Arc::unwrap_or_clone(ioc_exit(
            &mut cache.borrow_mut(),
            &bond,
            client,
            account,
            OrderSide::Sell,
            quantity,
        ));
        command.ts_init = now.into();
        let economics = adapter.reported_bond_order_economics(&command).unwrap();
        let mut clock = VirtualClock::new();
        clock.advance_time(now.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut risk =
            RiskEngine::new(RiskEngineConfig::default(), portfolio, clock, cache.clone());
        risk.register_reported_bond_client(Rc::new(adapter))
            .unwrap();
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        risk.set_trading_state(TradingState::Reducing);
        let submit = |risk: &mut RiskEngine, cmd: &SubmitOrder| {
            risk.submit_reported_bond(cmd, client, account, economics)
        };
        assert!(submit(&mut risk, &command).is_err());
        let event = reported_bond_statement(account, id, cash, trade);
        cache.borrow_mut().update_account_state(&event).unwrap();
        let available =
            risk.portfolio_mut()
                .closable_bond_positions(&id, &account, &command.strategy_id);
        assert_eq!(
            available,
            allowed.then(|| vec![(command.position_id.unwrap(), Decimal::from(2))])
        );
        let mut untargeted = command.clone();
        untargeted.position_id = None;
        assert!(submit(&mut risk, &untargeted).is_err());

        for pending in [command.client_order_id, list.order_list.client_order_ids[0]] {
            cache.borrow_mut().mark_orders_dispatched([pending]);
            assert!(submit(&mut risk, &command).is_err());
            cache.borrow_mut().clear_order_dispatch(&pending);
        }
        cache
            .borrow_mut()
            .set_strategy_oms_type(command.strategy_id, OmsType::Hedging);
        assert!(submit(&mut risk, &command).is_err());
        cache
            .borrow_mut()
            .set_strategy_oms_type(command.strategy_id, OmsType::Netting);
        risk.set_trading_state(TradingState::Halted);
        assert!(submit(&mut risk, &command).is_err());
        assert!(execution.get_messages().is_empty());
        risk.set_trading_state(TradingState::Reducing);
        let result = submit(&mut risk, &command);
        assert_eq!(result.is_ok(), allowed, "{result:?}");
        assert_eq!(execution.get_messages().len(), usize::from(allowed));
    }

    #[rstest::rstest]
    #[case::price_change(12, "101.00", "differs from cached order")]
    #[case::off_grid(12, "100.001", "off tick")]
    #[case::at_maturity(100, "100.00", "unavailable or matured")]
    fn reported_bond_risk_binds_command_to_native_definition(
        #[case] at: u64,
        #[case] price: &str,
        #[case] reason: &str,
    ) {
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};

        let (_dir, adapter, cache, list, _) =
            fixture(true, OrderSide::Buy, Money::from("5000 RUB"));
        let mut clock = VirtualClock::new();
        clock.advance_time(at.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut risk = RiskEngine::new(RiskEngineConfig::default(), portfolio, clock, cache);
        let mut command = adapter.list_commands(&list).unwrap().remove(0);
        let economics = adapter.reported_bond_order_economics(&command).unwrap();
        command.order_init.price = Some(Price::from(price));
        let error = risk
            .submit_reported_bond(&command, adapter.id, adapter.account, economics)
            .unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
    }

    #[rstest::rstest]
    #[case::same_account(true)]
    #[case::other_account(false)]
    fn reported_bond_submission_checks_inflight_peers(#[case] same_account: bool) {
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};

        let (_dir, adapter, cache, list, _) =
            fixture(true, OrderSide::Buy, Money::from("5000 RUB"));
        let mut commands = adapter.list_commands(&list).unwrap();
        let command = commands.remove(0);
        let peer = cache
            .borrow()
            .try_order_owned(&commands[0].client_order_id)
            .unwrap();
        let account = if same_account {
            adapter.account
        } else {
            AccountId::from("TBANK_SANDBOX-other")
        };
        cache
            .borrow_mut()
            .update_order(&TestOrderEventStubs::submitted(&peer, account))
            .unwrap();
        let snapshot = Snapshot::capture(&cache.borrow(), adapter.id, adapter.account, &command);
        assert_eq!(snapshot.is_err(), same_account);
        let mut clock = VirtualClock::new();
        clock.advance_time(12.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut risk = RiskEngine::new(RiskEngineConfig::default(), portfolio, clock, cache);
        let economics = adapter.reported_bond_order_economics(&command).unwrap();
        let result = risk.submit_reported_bond(&command, adapter.id, adapter.account, economics);
        if same_account {
            assert!(result.unwrap_err().to_string().contains("unresolved peer"));
        } else {
            result.unwrap();
        }
    }

    #[rstest::rstest]
    #[case::missing_principal(OrderSide::Buy, false)]
    #[case::missing_title(OrderSide::Sell, false)]
    #[case::wrong_quantity(OrderSide::Buy, true)]
    fn reported_bond_risk_rejects_understated_reservations(
        #[case] side: OrderSide,
        #[case] wrong_quantity: bool,
    ) {
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};

        let (_dir, adapter, cache, list, _) = fixture(true, side, Money::from("5000 RUB"));
        let mut clock = VirtualClock::new();
        clock.advance_time(12.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut risk = RiskEngine::new(RiskEngineConfig::default(), portfolio, clock, cache);
        let mut command = adapter.list_commands(&list).unwrap().remove(0);
        if wrong_quantity {
            command.order_init.quantity = Quantity::from(1);
        }
        let mut economics = adapter.reported_bond_order_economics(&command).unwrap();

        if !wrong_quantity {
            if side == OrderSide::Buy {
                economics.cash_required.amount_nanos =
                    economics.consideration.dirty().unwrap().amount_nanos - 1;
            } else {
                economics.title_required = Decimal::ZERO;
            }
        }
        let error = risk
            .submit_reported_bond(&command, adapter.id, adapter.account, economics)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("reported bond reservation disagrees")
        );
    }

    #[rstest::rstest]
    fn reported_bond_routes_bind_each_order_to_its_own_wallet(
        #[values(true, false)] reverse: bool,
    ) {
        use nautilus_common::{
            messages::execution::{BatchModifyOrders, TradingCommand},
            msgbus::{self, MessagingSwitchboard, stubs::get_typed_into_message_saving_handler},
        };
        use nautilus_portfolio::portfolio::Portfolio;
        use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};

        let (dir, first, cache, list, mut config) =
            fixture(true, OrderSide::Buy, Money::from("100 RUB"));
        let instrument = list.instrument_id;
        let first_id = first.id;
        let id = ClientId::from("SECOND");
        let account = AccountId::from("TBANK_SANDBOX-second");
        let cash = Money::from("5000 RUB");
        let state = AccountState::new(
            account,
            AccountType::Cash,
            vec![AccountBalance::new(
                cash,
                Money::zero(Currency::RUB()),
                cash,
            )],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(Currency::RUB()),
        );
        cache
            .borrow_mut()
            .add_account(AccountAny::from(state))
            .unwrap();
        cache.borrow_mut().add_client_account(id, account);
        config.reconciliation.journal_path = dir.path().join("second.jsonl");
        config.reconciliation.broker_account = "second".into();
        drop(OrderJournal::create(&config.reconciliation.journal_path, "second").unwrap());
        let mut clock = VirtualClock::new();
        clock.advance_time(12.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let second = ClassExecutionClient::new(
            id,
            list.trader_id,
            CacheView::new(cache.clone()),
            clock.clone(),
            ClassMode::Sandbox(&config),
        )
        .unwrap();
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut risk =
            RiskEngine::new(RiskEngineConfig::default(), portfolio, clock, cache.clone());
        let mut clients: [Rc<dyn ExecutionClient>; 2] = [Rc::new(first), Rc::new(second)];
        if reverse {
            clients.reverse();
        }

        for client in clients {
            risk.register_reported_bond_client(client.clone()).unwrap();
            assert!(risk.register_reported_bond_client(client).is_err());
        }
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        let (handler, events) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
        msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);

        // The first account cannot use the second wallet to fund its list.
        risk.execute(TradingCommand::SubmitOrderList(list.clone()));
        assert!(execution.get_messages().is_empty());
        assert_eq!(events.get_messages().len(), 2);

        let make = |name: &str| {
            let mut builder = OrderTestBuilder::new(OrderType::Limit);
            builder
                .instrument_id(instrument)
                .client_order_id(ClientOrderId::from(name))
                .side(OrderSide::Buy)
                .time_in_force(TimeInForce::Day)
                .quantity(Quantity::from(2))
                .price(Price::from("100.00"));
            builder
        };
        let single = make("solo").build();
        let mut submit = SubmitOrder::from_order(
            &single,
            single.trader_id(),
            None,
            None,
            UUID4::new(),
            11.into(),
        );
        cache
            .borrow_mut()
            .add_order(single, None, Some(id), true)
            .unwrap();
        risk.execute(TradingCommand::SubmitOrder(submit.clone()));
        assert!(
            matches!(execution.get_messages().as_slice(), [TradingCommand::SubmitOrder(sent)] if sent.client_id == Some(id))
        );
        submit.client_id = Some(first_id);
        risk.execute(TradingCommand::SubmitOrder(submit));
        assert_eq!(execution.get_messages().len(), 1);
        assert_eq!(events.get_messages().len(), 3);

        let orders = ["third", "fourth"].map(|name| {
            make(name)
                .order_list_id(OrderListId::from("SECOND-PAIR"))
                .build()
        });
        let second_list = SubmitOrderList::new(
            list.trader_id,
            None,
            list.strategy_id,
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
            None,
        );

        for order in orders {
            cache
                .borrow_mut()
                .add_order(order, None, Some(id), true)
                .unwrap();
        }
        cache
            .borrow_mut()
            .add_order_list(second_list.order_list.clone())
            .unwrap();
        risk.execute(TradingCommand::SubmitOrderList(second_list));
        assert!(
            matches!(execution.get_messages().last(), Some(TradingCommand::SubmitOrderList(sent)) if sent.client_id == Some(id))
        );

        let mut native = make("replace").build();
        native
            .apply(TestOrderEventStubs::submitted(&native, account))
            .unwrap();
        native
            .apply(TestOrderEventStubs::accepted(
                &native,
                account,
                VenueOrderId::from("working"),
            ))
            .unwrap();
        let change = ModifyOrder::new(
            native.trader_id(),
            None,
            native.strategy_id(),
            instrument,
            native.client_order_id(),
            native.venue_order_id(),
            Some(Quantity::from(1)),
            None,
            None,
            UUID4::new(),
            12.into(),
            None,
            None,
            None,
        );
        cache
            .borrow_mut()
            .add_order(native, None, Some(id), false)
            .unwrap();
        risk.execute(TradingCommand::ModifyOrder(change.clone()));
        assert!(
            matches!(execution.get_messages().last(), Some(TradingCommand::ModifyOrder(sent)) if sent.client_id == Some(id))
        );
        risk.execute(TradingCommand::ModifyOrders(BatchModifyOrders::new(
            change.trader_id,
            None,
            change.strategy_id,
            instrument,
            vec![change],
            UUID4::new(),
            12.into(),
            None,
            None,
            None,
        )));
        assert!(
            matches!(execution.get_messages().last(), Some(TradingCommand::ModifyOrders(sent)) if sent.client_id == Some(id) && sent.modifies[0].client_id == Some(id))
        );
        assert_eq!(execution.get_messages().len(), 4);
    }

    #[rstest::rstest]
    #[case("4010.00 RUB", 2004, 12, false)]
    #[case("4010.01 RUB", 2003, 12, false)]
    #[case("4010.01 RUB", 2004, 12, true)]
    #[case("4010.01 RUB", 2004, 99, true)]
    #[case("4010.01 RUB", 2004, 100, false)]
    fn bond_list_risk_checks_individual_dirty_limits_and_aggregate_fees(
        #[case] total: &str,
        #[case] limit: i32,
        #[case] at: u64,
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
        clock.advance_time(at.into(), true);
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
            delivery_scope: None,
            max_short_lots: None,
            balances: &[
                AccountBalance::new_checked(total, Money::zero(Currency::RUB()), total).unwrap(),
            ],
            holdings: Decimal::from(units),
            futures_surcharge: Decimal::ZERO,
            working_surcharge: Decimal::ZERO,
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
                .owner()
                .unwrap()
                .try_lock()
                .unwrap()
                .journal()
                .requests()
                .is_empty()
        );
    }

    #[rstest::rstest]
    fn retained_list_rejects_unsupported_instructions_before_admission(
        #[values("post", "quote", "reconciliation", "trigger", "display")] change: &str,
    ) {
        let (_dir, adapter, _, mut cmd, _) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let tail = &mut cmd.order_inits[1];
        match change {
            "post" => tail.post_only = true,
            "quote" => tail.quote_quantity = true,
            "reconciliation" => tail.reconciliation = true,
            "display" => tail.display_qty = Some(Quantity::from(1)),
            "trigger" => tail.trigger_instrument_id = Some(cmd.instrument_id),
            _ => unreachable!(),
        }
        let mut cache = Cache::default();
        for init in &cmd.order_inits {
            cache
                .add_order(
                    OrderAny::try_from(init.clone()).unwrap(),
                    None,
                    Some(adapter.id),
                    true,
                )
                .unwrap();
        }
        cache.add_order_list(cmd.order_list.clone()).unwrap();
        assert!(
            crate::order_list::list_commands(
                &cache,
                Environment::Sandbox,
                adapter.id,
                cmd.trader_id,
                cmd.instrument_id,
                &cmd,
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    #[case::bond(true, false)]
    #[case::future(false, false)]
    #[case::partial_future(false, true)]
    fn class_list_waits_for_the_published_submission_and_acceptance(
        #[case] bond: bool,
        #[case] partial: bool,
    ) {
        let (_dir, adapter, cache, cmd, _) = fixture(bond, OrderSide::Buy, Money::from("4000 RUB"));
        let legs = adapter.list_commands(&cmd).unwrap();
        let prior = Arc::new(legs[0].clone());
        let next = Arc::new(legs[1].clone());
        let mut order = cache
            .borrow()
            .try_order_owned(&prior.client_order_id)
            .unwrap();
        let mut submitted = TestOrderEventStubs::submitted(&order, adapter.account);
        let OrderEventAny::Submitted(event) = &mut submitted else {
            unreachable!()
        };
        event.causation_id = Some(prior.order_init.event_id);
        let (reply, mut receiver) = tokio::sync::oneshot::channel();
        *adapter.list_sync.0.lock().unwrap() = Some(PendingLeg {
            prior_filled: if partial { Decimal::ONE } else { Decimal::ZERO },
            prior,
            next,
            reply,
        });
        let answer = || {
            adapter
                .list_sync
                .answer(&adapter.cache, adapter.id, adapter.account)
                .unwrap()
        };
        assert!(answer());
        assert!(matches!(
            receiver.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        order.apply(submitted.clone()).unwrap();
        cache.borrow_mut().update_order(&submitted).unwrap();
        assert!(answer());
        assert!(matches!(
            receiver.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        let accepted = TestOrderEventStubs::accepted(
            &order,
            adapter.account,
            VenueOrderId::from("venue-first"),
        );
        order.apply(accepted.clone()).unwrap();
        cache.borrow_mut().update_order(&accepted).unwrap();
        assert!(answer());

        if partial {
            use crate::class_execution::tests::replay_future;
            assert!(matches!(
                receiver.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ));
            let fill = TestOrderEventStubs::filled(
                &order,
                &InstrumentAny::FuturesContract(replay_future(order.instrument_id())),
                None,
                None,
                Some(Price::from("99.00")),
                Some(Quantity::from(1)),
                None,
                None,
                Some(14.into()),
                Some(adapter.account),
            );
            cache.borrow_mut().update_order(&fill).unwrap();
            assert!(answer());
        }
        assert!(!answer());
        let snapshot = receiver.try_recv().unwrap().unwrap();
        assert_eq!(snapshot.peers.len(), 1);
        assert_eq!(
            snapshot.peers[0].status(),
            if partial {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Accepted
            }
        );
    }

    #[tokio::test]
    async fn expired_class_list_does_not_register_another_cache_wait() {
        let (_dir, adapter, _, cmd, _) = fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let legs = adapter.list_commands(&cmd).unwrap();
        let prior = Arc::new(legs[0].clone());
        let next = Arc::new(legs[1].clone());
        let owner = adapter.owner().unwrap().lock().await;
        let err = adapter
            .list_sync
            .snapshot(prior, next, 1, owner.journal())
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("stale T-Bank command"));
        assert!(adapter.list_sync.0.lock().unwrap().is_none());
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
        *adapter.list_sync.0.lock().unwrap() = Some(PendingLeg {
            prior_filled: Decimal::ZERO,
            prior,
            next,
            reply,
        });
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
    #[case::future(InstrumentFamily::Future)]
    #[case::option(InstrumentFamily::Option)]
    #[case::bond(InstrumentFamily::Bond)]
    #[case::delivery(InstrumentFamily::Currency)]
    fn class_list_reprices_only_the_retained_member_after_restart(
        #[case] family: InstrumentFamily,
        #[values(None, Some(0), Some(1))] reduce_at: Option<usize>,
    ) {
        use crate::orders::{BrokerOrderObservation, BrokerOrderStatus};

        let (_dir, adapter, cache, cmd, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let legs = adapter.list_commands(&cmd).unwrap();
        let account = adapter.account;
        let client = adapter.id;
        drop(adapter);
        let (mut verified, mut terms) = crate::orders::tests::bond_fixture();
        verified.manifest.family = family;
        let derivative = matches!(family, InstrumentFamily::Future | InstrumentFamily::Option);
        terms.money.quotation = match family {
            InstrumentFamily::Future => QuoteConvention::Points {
                tick_value: Decimal::ONE,
            },
            InstrumentFamily::Option => QuoteConvention::CurrencyPerUnit,
            InstrumentFamily::Currency => QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(100),
            },
            InstrumentFamily::Bond => terms.money.quotation,
            _ => unreachable!(),
        };
        let path = &config.reconciliation.journal_path;
        let mut journal = OrderJournal::reopen(path, "account").unwrap();
        crate::recovery::tests::retain_cash_baseline(&mut journal);
        let mut group = Vec::new();

        for leg in &legs {
            let mut intent = PreparedOrder::prepare(
                "account",
                leg.command_id,
                leg.client_order_id,
                &verified,
                &terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::from(2),
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap();
            let mut order = cache
                .borrow()
                .try_order_owned(&leg.client_order_id)
                .unwrap();
            let submitted = intent.submission_event(leg, account, None, 12.into());
            order.apply(OrderEventAny::Submitted(submitted)).unwrap();
            let venue = format!("venue-{}", leg.client_order_id);
            order
                .apply(TestOrderEventStubs::accepted(
                    &order,
                    account,
                    VenueOrderId::from(venue.as_str()),
                ))
                .unwrap();
            journal.admit_submit(intent).unwrap();
            journal
                .observe(BrokerOrderObservation {
                    request_id: leg.command_id,
                    venue_order_id: venue,
                    status: BrokerOrderStatus::New,
                    lots_requested: 2,
                    lots_executed: 0,
                    actual_commission: None,
                    stages: vec![],
                    observed_at: 14.into(),
                    order_date: Some(13.into()),
                })
                .unwrap();
            group.push(order);
        }

        let mut target = legs[0].command_id;
        let original = group[0].clone();

        for (index, price) in ["99.00", "98.00"].into_iter().enumerate() {
            let at = 16 + index as u64 * 5;
            verify_amendment_members(&journal, &group, derivative).unwrap();
            for member in 0..group.len() {
                let mut wrong = group.clone();
                let mut other = cache
                    .borrow()
                    .try_order_owned(&legs[member].client_order_id)
                    .unwrap();
                other
                    .apply(TestOrderEventStubs::submitted(&other, account))
                    .unwrap();
                other
                    .apply(TestOrderEventStubs::accepted(
                        &other,
                        account,
                        group[member].venue_order_id().unwrap(),
                    ))
                    .unwrap();
                wrong[member] = other;
                assert!(verify_amendment_members(&journal, &wrong, derivative).is_err());
            }
            let order = &group[0];
            let mut command = ModifyOrder::new(
                cmd.trader_id,
                Some(client),
                cmd.strategy_id,
                cmd.instrument_id,
                order.client_order_id(),
                order.venue_order_id(),
                Some(Quantity::from(3)),
                Some(Price::from(price)),
                None,
                UUID4::new(),
                at.into(),
                None,
                None,
                None,
            );
            let prior = journal.order(target).unwrap();
            let prepare = |cmd: &ModifyOrder| {
                prior.prepare_replacement(cmd, order, &verified, &terms, at.into(), 30)
            };
            assert!(prepare(&command).is_err());
            let reduce = reduce_at == Some(index);
            command.quantity = reduce.then(|| Quantity::from(1));
            let revised = prepare(&command).unwrap();
            journal.verify_class_replacement(target, &revised).unwrap();
            let lots = revised.lots();

            if reduce {
                let list = order.order_list_id().unwrap();
                assert!(
                    journal
                        .admit_class_replace(target, revised.clone())
                        .is_err()
                );
                assert!(
                    journal
                        .admit_class_list_reduction(target, revised.clone(), list, UUID4::new())
                        .is_err()
                );
                journal
                    .admit_class_list_reduction(target, revised, list, order.init_id())
                    .unwrap();
            } else {
                journal.admit_class_replace(target, revised).unwrap();
            }
            drop(journal);
            journal = OrderJournal::reopen(path, "account").unwrap();
            assert_eq!(journal.unconfirmed_replacement(), Some(command.command_id));
            let mut old = journal.latest(target).unwrap().clone();
            old.status = BrokerOrderStatus::Cancelled;
            old.observed_at = (at + 1).into();
            journal.observe(old).unwrap();
            target = command.command_id;
            journal
                .observe(BrokerOrderObservation {
                    request_id: target,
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
            journal.confirm_replace(target).unwrap();
            drop(journal);
            journal = OrderJournal::reopen(path, "account").unwrap();
            let updates = retained_replacement_updates(&journal, target, order).unwrap();
            assert_eq!(updates.len(), 1);
            group[0].apply(updates[0].clone()).unwrap();
            let expected = if reduce_at.is_some_and(|at| at <= index) {
                1
            } else {
                2
            };
            assert_eq!(group[0].quantity(), Quantity::from(expected));
            assert_eq!(group[1].quantity(), Quantity::from(2));
            assert_eq!(group[0].price(), Some(Price::from(price)));
            assert_eq!(group[0].order_list_id(), original.order_list_id());
            assert_eq!(group[1].price(), Some(Price::from("100.00")));
            assert!(journal.pending().contains(&legs[1].command_id));
            verify_amendment_members(&journal, &group, derivative).unwrap();
        }
        let report = crate::reports::order_report(
            account,
            journal.order(target).unwrap(),
            journal.latest(target).unwrap(),
        )
        .unwrap();
        verify_class_working_orders(
            &cache.borrow(),
            cmd.trader_id,
            client,
            account,
            &[report],
            &[],
            Some(&journal),
        )
        .unwrap();
        assert_eq!(
            cache
                .borrow()
                .order(&legs[0].client_order_id)
                .unwrap()
                .status(),
            OrderStatus::Initialized
        );
        assert_eq!(
            retained_replacement_updates(&journal, target, &original)
                .unwrap()
                .len(),
            2
        );
    }

    #[rstest::rstest]
    fn recovery_batch_rejects_conflicting_native_list_events(
        #[values(false, true)] submitted: bool,
    ) {
        let (_dir, adapter, cache, cmd, config) =
            fixture(false, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        let legs = adapter.list_commands(&cmd).unwrap();
        drop(adapter);
        let listings = &config.reconciliation.instruments;
        let journal = OrderJournal::reopen(&config.reconciliation.journal_path, "account").unwrap();
        journal
            .retain_list_admission(&cache.borrow(), client, &legs, &listings[0])
            .unwrap();
        let verify = |native: &Cache| {
            journal.verify_recovery_batch(native, client, cmd.trader_id, listings, &[])
        };
        verify(&cache.borrow()).unwrap();
        if submitted {
            let order = cache
                .borrow()
                .try_order_owned(&legs[1].client_order_id)
                .unwrap();
            let event = TestOrderEventStubs::submitted(&order, account);
            cache.borrow_mut().update_order(&event).unwrap();
        } else {
            let mut init = cmd.order_inits[1].clone();
            init.client_order_id = ClientOrderId::from("EXTRA");
            init.event_id = UUID4::new();
            cache
                .borrow_mut()
                .add_order(OrderAny::try_from(init).unwrap(), None, Some(client), true)
                .unwrap();
        }
        assert!(verify(&cache.borrow()).is_err());
        assert!(journal.requests().is_empty());
    }

    #[rstest::rstest]
    fn class_list_admission_rejects_reordering_and_incomplete_tail(
        #[values(false, true)] bond: bool,
        #[values(false, true)] dispatch_head: bool,
    ) {
        use nautilus_execution::engine::ExecutionEngine;

        use crate::orders::{BrokerOrderObservation, BrokerOrderStatus};

        let (_dir, adapter, cache, cmd, config) =
            fixture(bond, OrderSide::Buy, Money::from("4000 RUB"));
        let client = adapter.id;
        let account = adapter.account;
        let legs = adapter.list_commands(&cmd).unwrap();
        drop(adapter);
        let mut item = config.reconciliation.instruments[0].clone();
        item.observed_at = 10.into();
        let mut journal =
            OrderJournal::reopen(&config.reconciliation.journal_path, "account").unwrap();
        journal
            .retain_list_admission(&cache.borrow(), client, &legs, &item)
            .unwrap();
        let prepare = |leg: &SubmitOrder| {
            let mut intent = PreparedOrder::prepare(
                "account",
                leg.command_id,
                leg.client_order_id,
                &item,
                &config.terms[0],
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::from(2),
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap();
            intent.initial_submission_event(leg, account, None, 12.into());
            intent
        };
        assert!(journal.admit_submit(prepare(&legs[1])).is_err());
        let mut intent = prepare(&legs[0]);
        assert!(journal.admit_submit(intent.clone()).is_err());
        assert!(journal.requests().is_empty());
        let mut reports = Vec::new();

        if dispatch_head {
            let tail = &legs[1];
            intent.list_tail.push((
                tail.client_order_id,
                tail.order_init.event_id,
                tail.command_id,
            ));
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
            reports.push(reports::order_report(account, &intent, &observation).unwrap());
            journal.admit_submit(intent).unwrap();
            journal.observe(observation).unwrap();
        }
        drop(journal);
        let journal = OrderJournal::reopen(&config.reconciliation.journal_path, "account").unwrap();
        let recover = |restored: &Cache| {
            journal.undispatched_lists(
                restored,
                client,
                cmd.trader_id,
                &config.reconciliation.instruments,
            )
        };
        let mut restored = Cache::default();
        for init in cmd.order_inits.iter().rev() {
            restored
                .add_order(
                    OrderAny::try_from(init.clone()).unwrap(),
                    None,
                    Some(client),
                    true,
                )
                .unwrap();
        }
        assert_eq!(
            recover(&restored).unwrap().len(),
            usize::from(!dispatch_head)
        );
        let verify = |native: &Cache, cut: &[OrderStatusReport]| {
            journal.verify_recovery_batch(
                native,
                client,
                cmd.trader_id,
                &config.reconciliation.instruments,
                cut,
            )
        };
        verify(&restored, &reports).unwrap();
        if dispatch_head {
            assert!(verify(&restored, &[]).is_err());
            let mut wrong = reports.clone();
            wrong[0].client_order_id = Some(legs[1].client_order_id);
            assert!(verify(&restored, &wrong).is_err());
            wrong = reports.clone();
            wrong[0].price = Some(Price::from("99.00"));
            assert!(verify(&restored, &wrong).is_err());
        }
        let mut reordered = cmd.order_list.clone();
        reordered.client_order_ids.reverse();
        restored.add_order_list(reordered).unwrap();
        assert!(recover(&restored).is_err());
        assert!(verify(&restored, &reports).is_err());
        assert!(
            restored
                .orders(None, None, None, None, None)
                .iter()
                .all(|order| order.status() == OrderStatus::Initialized)
        );
        let mut foreign = Cache::default();

        for (index, init) in cmd.order_inits.iter().enumerate() {
            let route = if index == 0 {
                ClientId::from("OTHER")
            } else {
                client
            };
            foreign
                .add_order(
                    OrderAny::try_from(init.clone()).unwrap(),
                    None,
                    Some(route),
                    true,
                )
                .unwrap();
        }
        assert!(recover(&foreign).is_err());
        drop(journal);
        let mut clock = VirtualClock::new();
        clock.advance_time(15.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let adapter = ClassExecutionClient::new(
            client,
            cmd.trader_id,
            CacheView::new(cache.clone()),
            clock.clone(),
            ClassMode::Sandbox(&config),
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
            let cache = cache.borrow();
            let first = cache.try_order_owned(&legs[0].client_order_id).unwrap();
            let second = cache.try_order_owned(&legs[1].client_order_id).unwrap();
            assert_eq!(
                first.status(),
                if dispatch_head {
                    OrderStatus::Accepted
                } else {
                    OrderStatus::Denied
                }
            );
            assert_eq!(second.status(), OrderStatus::Denied);
            assert_eq!(second.events_ref().len(), 2);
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
            ClassMode::Sandbox(&config),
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
                Some(adapter.owner().unwrap().try_lock().unwrap().journal()),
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
                assert_eq!(intent.retained_event(&first).unwrap(), Some(submitted));
                assert_eq!(first.status(), OrderStatus::Accepted);
                assert_eq!(first.events_ref().len(), 3);
                assert_eq!(first.events_ref()[1], OrderEventAny::Submitted(submitted));
            } else {
                assert!(intent.retained_event(&first).is_err());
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

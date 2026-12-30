//! Native order identity and durable dispatch evidence for independent DAY limits.

use std::{
    cell::RefCell,
    fmt::Display,
    sync::{Arc, Mutex, Weak},
};

use anyhow::Context;
use nautilus_common::{
    cache::Cache,
    messages::execution::{CancelAllOrders, CancelOrder, SubmitOrder, SubmitOrderList},
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderStatus, OrderType, TimeInForce},
    events::{OrderDenied, OrderInitialized},
    identifiers::{ClientId, ClientOrderId, InstrumentId, TraderId},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
};
use tokio_util::sync::CancellationToken;

use crate::{order_journal::OrderJournal, orders::PreparedOrder, tbank::Environment};

// Only the worker holds a strong reference. A late cancellation must never
// stop another list, even if it runs on the same account and instrument.
#[derive(Debug, Default)]
pub(crate) struct ActiveList(RefCell<Weak<ListAdmission>>);

#[derive(Debug)]
pub(crate) struct ListAdmission {
    members: Vec<Arc<SubmitOrder>>,
    admitted: Mutex<usize>,
    stop: CancellationToken,
}

impl ActiveList {
    pub(crate) fn register(
        &self,
        commands: &[Arc<SubmitOrder>],
    ) -> anyhow::Result<Arc<ListAdmission>> {
        let mut slot = self.0.borrow_mut();
        anyhow::ensure!(slot.strong_count() == 0, "another list is active");
        let active = Arc::new(ListAdmission {
            members: commands.to_vec(),
            admitted: Mutex::new(0),
            stop: CancellationToken::new(),
        });
        *slot = Arc::downgrade(&active);
        Ok(active)
    }

    pub(crate) fn interrupt_local(
        &self,
        cache: &Cache,
        client: ClientId,
        cmd: &CancelOrder,
    ) -> anyhow::Result<bool> {
        self.interrupt_waiting(cache, client, |leg| {
            cmd.client_order_id == leg.client_order_id
                && cmd.venue_order_id.is_none()
                && cmd.params.is_none()
                && cmd.client_id.is_none_or(|id| id == client)
                && cmd.trader_id == leg.trader_id
                && cmd.strategy_id == leg.strategy_id
                && cmd.instrument_id == leg.instrument_id
                && cmd.ts_init >= leg.ts_init
        })
    }

    pub(crate) fn interrupt_all(
        &self,
        cache: &Cache,
        client: ClientId,
        cmd: &CancelAllOrders,
    ) -> anyhow::Result<bool> {
        self.interrupt_waiting(cache, client, |leg| {
            cmd.params.is_none()
                && cmd.client_id.is_none_or(|id| id == client)
                && cmd.trader_id == leg.trader_id
                && cmd.strategy_id == leg.strategy_id
                && cmd.instrument_id == leg.instrument_id
                && cmd
                    .order_side
                    .is_none_or(|side| side == leg.order_init.order_side)
                && cmd.ts_init >= leg.ts_init
        })
    }

    // The native cache can still show Initialized after a worker has committed
    // to dispatch. Serialize that boundary with local cancellation.
    fn interrupt_waiting(
        &self,
        cache: &Cache,
        client: ClientId,
        matches: impl Fn(&SubmitOrder) -> bool,
    ) -> anyhow::Result<bool> {
        let Some(active) = self.0.borrow().upgrade() else {
            return Ok(false);
        };
        // Lists are admitted in order, so only the last matching member
        // needs to be checked against the admitted prefix.
        let Some(index) = active.members.iter().rposition(|leg| matches(leg)) else {
            return Ok(false);
        };

        if check_unsubmitted(cache, client, &active.members[index]).is_err() {
            return Ok(false);
        }
        let admitted = active
            .admitted
            .lock()
            .map_err(|_| anyhow::anyhow!("list admission lock poisoned"))?;

        if index < *admitted {
            return Ok(false);
        }
        active.interrupt();
        Ok(true)
    }

    // Call only after validating the cancellation route and every target.
    pub(crate) fn matching(
        &self,
        cache: &Cache,
        commands: &[CancelOrder],
    ) -> Option<Arc<ListAdmission>> {
        let active = self.0.borrow().upgrade()?;
        commands
            .iter()
            .any(|cmd| {
                cache.order(&cmd.client_order_id).is_some_and(|order| {
                    order.ts_init() <= cmd.ts_init
                        && active.members.iter().any(|leg| {
                            leg.client_order_id == cmd.client_order_id
                                && leg.order_init.event_id == order.init_id()
                        })
                })
            })
            .then_some(active)
    }
}

impl ListAdmission {
    fn claim(&self, cmd: &SubmitOrder) -> anyhow::Result<()> {
        let mut admitted = self
            .admitted
            .lock()
            .map_err(|_| anyhow::anyhow!("list admission lock poisoned"))?;
        anyhow::ensure!(!self.stop.is_cancelled(), ListInterrupted);
        anyhow::ensure!(
            self.members
                .get(*admitted)
                .is_some_and(|next| next.command_id == cmd.command_id),
            "unexpected list dispatch sequence"
        );
        *admitted += 1;
        Ok(())
    }

    pub(crate) fn interrupt(&self) {
        self.stop.cancel();
    }
}

pub(crate) async fn admit<T>(
    active: Option<&ListAdmission>,
    cmd: &SubmitOrder,
    read: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    let value = until_cancel(active, read).await?;
    if let Some(active) = active {
        active.claim(cmd)?;
    }
    Ok(value)
}

// Cancellation may interrupt native synchronization and read-only admission.
// It must never be selected against submission or settlement after journaling.
pub(crate) async fn until_cancel<T>(
    active: Option<&ListAdmission>,
    read: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    let Some(active) = active else {
        return read.await;
    };
    let value = tokio::select! {
        biased;
        () = active.stop.cancelled() => Err(anyhow::Error::new(ListInterrupted)),
        result = read => result,
    }?;

    // A read can finish in the same poll that observes a cancellation.
    anyhow::ensure!(!active.stop.is_cancelled(), ListInterrupted);
    Ok(value)
}

#[derive(Debug)]
struct ListInterrupted;

impl Display for ListInterrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("T-Bank list interrupted by cancellation")
    }
}

impl std::error::Error for ListInterrupted {}

// A bracket entry or emulator release can retain its original list ID.
// Only an actual SubmitOrderList is allowed to use the override.
pub(crate) fn submission_age(list: bool, max_age: u64, list_age: Option<u64>) -> u64 {
    if list {
        list_age.unwrap_or(max_age)
    } else {
        max_age
    }
}

// Bound only pre-dispatch reads. Once a submission can reach the journal,
// its outcome belongs to reconciliation even if the command has expired.
pub(crate) async fn prepare_within_budget<T>(
    list_start: Option<UnixNanos>,
    now: UnixNanos,
    max_age_ns: u64,
    prepare: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    let Some(start) = list_start else {
        return prepare.await;
    };
    let wait = crate::orders::command_time_left(start, now, max_age_ns)?;
    tokio::time::timeout(wait, prepare)
        .await
        .context(crate::orders::CommandTimeError::Stale)?
}

// Keep provider error details out of persistent order events. Only classify
// the local wait timeout here, never a transport timeout during dispatch.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ListStop {
    Interrupted,
    Expired,
    Future,
    Sync,
    Admission,
    Risk,
    Recovery,
}

impl ListStop {
    pub(crate) fn classify(error: &anyhow::Error, fallback: Self) -> Self {
        use crate::{orders::CommandTimeError, production_risk::AdmissionDenied};

        if error.is::<ListInterrupted>() {
            return Self::Interrupted;
        }

        if let Some(reason) = error.downcast_ref::<CommandTimeError>() {
            return match reason {
                CommandTimeError::Future => Self::Future,
                CommandTimeError::Stale => Self::Expired,
            };
        }

        match error.downcast_ref::<AdmissionDenied>() {
            Some(AdmissionDenied::Risk) => Self::Risk,
            Some(AdmissionDenied::Stale) => Self::Expired,
            None if matches!(fallback, Self::Sync) && error.is::<tokio::time::error::Elapsed>() => {
                Self::Expired
            }
            None => fallback,
        }
    }

    pub(crate) fn denial(self, cmd: &SubmitOrder, at: UnixNanos) -> OrderDenied {
        let reason = match self {
            Self::Interrupted if cmd.order_init.order_list_id.is_none() => {
                "T-Bank submission interrupted by cancellation"
            }
            Self::Interrupted => "T-Bank list interrupted by cancellation",
            Self::Expired => "T-Bank list command expired",
            Self::Future => "T-Bank list command timestamp in the future",
            Self::Sync => "T-Bank list native state unavailable",
            Self::Admission => "T-Bank list admission refused",
            Self::Risk => "T-Bank list production risk denied",
            Self::Recovery => "T-Bank list prior order requires reconciliation",
        };
        OrderDenied::new(
            cmd.trader_id,
            cmd.strategy_id,
            cmd.instrument_id,
            cmd.client_order_id,
            format!("VALIDATION_FAILED: {reason}").into(),
            UUID4::new(),
            at,
            at,
            Some(cmd.order_init.event_id),
        )
    }
}

pub(crate) fn retain_tail(order: &mut PreparedOrder, tail: &[Arc<SubmitOrder>]) {
    order.list_tail = tail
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

pub(crate) fn undispatched_members(
    journal: &OrderJournal,
    order: &OrderAny,
    report: &OrderStatusReport,
) -> anyhow::Result<Vec<(ClientOrderId, UUID4)>> {
    journal.require_consistent_executions()?;
    let request = journal
        .request_for_client(order.client_order_id())
        .context("missing retained list head")?;
    let intent = journal.submission_intent(request)?;

    if intent.list_tail.is_empty() {
        return Ok(Vec::new());
    }
    crate::recovery::retained_submission(journal, order, report)?
        .context("missing retained list submission")?;
    let mut missing = Vec::new();

    for &(id, init, request) in &intent.list_tail {
        if let Some(member) = journal.order(request) {
            let (list, event) = member
                .list_submission()
                .context("missing dispatched list member")?;
            anyhow::ensure!(
                missing.is_empty()
                    && member.client_order_id() == id
                    && if event.instrument_id == order.instrument_id() {
                        member.side() == order.order_side()
                    } else {
                        journal.dispatched_mixed_member(list, order.client_order_id(), id)?
                    }
                    && Some(list) == order.order_list_id()
                    && event.trader_id == order.trader_id()
                    && event.strategy_id == order.strategy_id()
                    && event.instrument_id == member.instrument()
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

pub(crate) fn check_list_instruction(init: &OrderInitialized) -> anyhow::Result<()> {
    anyhow::ensure!(
        PreparedOrder::check_instruction(init)? == crate::orders::OrderInstruction::LimitDay,
        "list requires native DAY limits in instrument units"
    );
    Ok(())
}

pub(crate) fn check_leg(cache: &Cache, client: ClientId, cmd: &SubmitOrder) -> anyhow::Result<()> {
    check_list_instruction(&cmd.order_init)?;
    check_waiting(cache, client, cmd)
}

// A cancellation can also target a standalone market order or a position
// reduction. Keep list and queue eligibility stricter than identity checks.
pub(crate) fn check_unsubmitted(
    cache: &Cache,
    client: ClientId,
    cmd: &SubmitOrder,
) -> anyhow::Result<()> {
    let order = cache.try_order_owned(&cmd.client_order_id)?;
    let init = &cmd.order_init;
    anyhow::ensure!(
        cmd.client_order_id == init.client_order_id
            && cmd.trader_id == init.trader_id
            && cmd.instrument_id == init.instrument_id
            && cmd.strategy_id == init.strategy_id
            && order.init_event() == init
            && order.status() == OrderStatus::Initialized
            && order.venue_order_id().is_none()
            && order.account_id().is_none()
            && order.quantity() == init.quantity
            && order.price() == init.price
            && order.filled_qty().is_zero()
            && order.events_ref().len() == 1
            && cache.client_id(&cmd.client_order_id) == Some(&client)
            && cache.position_id(&cmd.client_order_id).copied() == cmd.position_id,
        "waiting order differs from native initialization"
    );
    Ok(())
}

pub(crate) fn check_waiting(
    cache: &Cache,
    client: ClientId,
    cmd: &SubmitOrder,
) -> anyhow::Result<()> {
    check_unsubmitted(cache, client, cmd)?;
    let init = &cmd.order_init;
    anyhow::ensure!(
        cmd.position_id.is_none()
            && init.order_type == OrderType::Limit
            && (init.time_in_force == TimeInForce::Day
                || init.order_list_id.is_none()
                    && matches!(init.time_in_force, TimeInForce::Ioc | TimeInForce::Fok))
            && init.contingency_type.is_none()
            && init.linked_order_ids.as_ref().is_none_or(Vec::is_empty)
            && init.parent_order_id.is_none()
            && init.emulation_trigger.is_none()
            && !init.reduce_only,
        "list requires independent native DAY limits"
    );
    Ok(())
}

pub(crate) fn list_commands(
    cache: &Cache,
    environment: Environment,
    client: ClientId,
    trader: TraderId,
    instrument: InstrumentId,
    cmd: &SubmitOrderList,
) -> anyhow::Result<Vec<SubmitOrder>> {
    anyhow::ensure!(
        environment == Environment::Sandbox,
        "expected sandbox order list"
    );
    checked_commands(cache, client, trader, instrument, cmd, false)
}

pub(crate) fn cash_commands(
    cache: &Cache,
    owner: &crate::execution::SandboxOrderClient,
    client: ClientId,
    trader: TraderId,
    cmd: &SubmitOrderList,
) -> anyhow::Result<Vec<SubmitOrder>> {
    owner.verify_cash_list_members(
        cmd.strategy_id,
        cmd.order_inits.iter().map(|init| init.instrument_id),
    )?;
    checked_commands(
        cache,
        client,
        trader,
        cmd.instrument_id,
        cmd,
        owner.environment() == Environment::Sandbox || owner.mixed_cash_policy().is_some(),
    )
}

fn checked_commands(
    cache: &Cache,
    client: ClientId,
    trader: TraderId,
    instrument: InstrumentId,
    cmd: &SubmitOrderList,
    allow_mixed: bool,
) -> anyhow::Result<Vec<SubmitOrder>> {
    let list = &cmd.order_list;
    list.validate()?;
    let stored = cache.try_order_list(&list.id)?;
    anyhow::ensure!(
        cmd.trader_id == trader
            && cmd.client_id.is_none_or(|id| id == client)
            && cmd.instrument_id == instrument
            && cmd.position_id.is_none()
            && cmd.params.is_none()
            && cmd.exec_algorithm_id.is_none()
            && list.len() == cmd.order_inits.len()
            && cmd
                .order_inits
                .first()
                .is_some_and(|init| init.instrument_id == instrument)
            && list.ts_init == cmd.ts_init
            && list.strategy_id == cmd.strategy_id
            && list.instrument_id == cmd.instrument_id
            && stored.instrument_id == list.instrument_id
            && stored.strategy_id == list.strategy_id
            && stored.ts_init == list.ts_init
            && stored.client_order_ids == list.client_order_ids,
        "unsupported or mismatched order list"
    );
    let mixed = cmd
        .order_inits
        .iter()
        .any(|init| init.instrument_id != instrument);
    let mut seen = std::collections::HashSet::new();
    let mut commands = Vec::with_capacity(list.len());

    for (id, init) in list.client_order_ids.iter().zip(&cmd.order_inits) {
        anyhow::ensure!(
            init.client_order_id == *id
                && init.instrument_id.venue == instrument.venue
                && init.trader_id == cmd.trader_id
                && init.strategy_id == cmd.strategy_id
                && init.order_list_id == Some(list.id)
                && if mixed {
                    allow_mixed && seen.insert(init.instrument_id)
                } else {
                    init.order_side == cmd.order_inits[0].order_side
                },
            "order list leg identity or direction conflict"
        );
        let leg = SubmitOrder::new(
            cmd.trader_id,
            Some(client),
            cmd.strategy_id,
            init.instrument_id,
            *id,
            init.clone(),
            None,
            None,
            None,
            UUID4::new(),
            cmd.ts_init,
            cmd.correlation_id,
            Some(cmd.command_id),
        );
        check_leg(cache, client, &leg)?;
        commands.push(leg);
    }
    Ok(commands)
}

#[cfg(test)]
pub(crate) mod tests {
    use nautilus_model::{
        enums::OrderSide,
        identifiers::{OrderListId, StrategyId},
        orders::{OrderList, OrderTestBuilder},
        types::{Price, Quantity},
    };

    use super::*;

    #[rstest::rstest]
    #[case(None, 30)]
    #[case(Some(10), 10)]
    #[case(Some(60), 60)]
    fn order_list_age_only_applies_to_list_submissions(
        #[case] limit: Option<u64>,
        #[case] expected: u64,
    ) {
        assert_eq!(submission_age(true, 30, limit), expected);
        assert_eq!(submission_age(false, 30, limit), 30);
    }

    fn waiting_pair(
        client: ClientId,
        instrument: InstrumentId,
    ) -> (Cache, SubmitOrderList, Vec<Arc<SubmitOrder>>) {
        let (cache, list) = cash_pair(client, instrument);
        let commands: Vec<_> = list_commands(
            &cache,
            Environment::Sandbox,
            client,
            list.trader_id,
            instrument,
            &list,
        )
        .unwrap()
        .into_iter()
        .map(Arc::new)
        .collect();
        (cache, list, commands)
    }

    #[rstest::rstest]
    #[case(None, 0)]
    #[case(Some(OrderSide::Buy), 1)]
    fn order_list_cancel_all_checks_scope_before_stopping_waiting_legs(
        #[case] side: Option<OrderSide>,
        #[case] admitted: usize,
    ) {
        let client = ClientId::from("TBANK");
        let instrument = "TEST.MOEX".parse().unwrap();
        let (cache, list, commands) = waiting_pair(client, instrument);
        let slot = ActiveList::default();
        let active = slot.register(&commands).unwrap();
        for cmd in &commands[..admitted] {
            active.claim(cmd).unwrap();
        }
        let cancel = CancelAllOrders::new(
            list.trader_id,
            Some(client),
            list.strategy_id,
            instrument,
            side,
            UUID4::new(),
            11.into(),
            None,
            None,
            None,
        );
        let stop = |cmd: &CancelAllOrders| slot.interrupt_all(&cache, client, cmd).unwrap();
        let mut wrong = cancel.clone();
        wrong.order_side = Some(OrderSide::Sell);
        assert!(!stop(&wrong));
        wrong = cancel.clone();
        wrong.ts_init = 10.into();
        assert!(!stop(&wrong));
        wrong = cancel.clone();
        wrong.strategy_id = StrategyId::from("OTHER-001");
        assert!(!stop(&wrong));
        assert!(!active.stop.is_cancelled());
        assert!(stop(&cancel));
        assert!(
            active
                .claim(&commands[admitted])
                .unwrap_err()
                .is::<ListInterrupted>()
        );
        drop(active);
        let complete = slot.register(&commands).unwrap();
        for cmd in &commands {
            complete.claim(cmd).unwrap();
        }
        assert!(!stop(&cancel));
        assert!(!complete.stop.is_cancelled());
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn standalone_cancellation_uses_native_identity_before_dispatch(
        #[values(OrderType::Market, OrderType::Limit)] kind: OrderType,
        #[values(false, true)] reduction: bool,
        #[values(false, true)] all: bool,
    ) {
        use nautilus_model::identifiers::PositionId;

        let client = ClientId::from("TBANK");
        let target = reduction.then(|| PositionId::from("TARGET"));
        let mut builder = OrderTestBuilder::new(kind);
        builder
            .instrument_id("TEST.MOEX".parse().unwrap())
            .side(if reduction {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            })
            .quantity(Quantity::from(20))
            .reduce_only(reduction);

        if kind == OrderType::Limit {
            builder.price(Price::from("100.25"));
        }
        let order = builder.build();
        let original = Arc::new(SubmitOrder::from_order(
            &order,
            order.trader_id(),
            Some(client),
            target,
            UUID4::new(),
            11.into(),
        ));
        let mut prepared = (*original).clone();
        prepared.position_id = None;
        prepared.order_init.reduce_only = false;
        let mut cache = Cache::default();
        cache
            .add_order(order.clone(), target, Some(client), true)
            .unwrap();
        let mut wrong = Cache::default();
        wrong
            .add_order(order, Some(PositionId::from("OTHER")), Some(client), true)
            .unwrap();
        let slot = ActiveList::default();
        let active = slot.register(std::slice::from_ref(&original)).unwrap();
        let stop = |cache: &Cache, ts| {
            if all {
                slot.interrupt_all(
                    cache,
                    client,
                    &CancelAllOrders::new(
                        prepared.trader_id,
                        Some(client),
                        prepared.strategy_id,
                        prepared.instrument_id,
                        Some(prepared.order_init.order_side),
                        UUID4::new(),
                        ts,
                        None,
                        None,
                        None,
                    ),
                )
                .unwrap()
            } else {
                slot.interrupt_local(
                    cache,
                    client,
                    &CancelOrder::new(
                        prepared.trader_id,
                        Some(client),
                        prepared.strategy_id,
                        prepared.instrument_id,
                        prepared.client_order_id,
                        None,
                        UUID4::new(),
                        ts,
                        None,
                        None,
                        None,
                    ),
                )
                .unwrap()
            }
        };
        assert!(!stop(&wrong, 12.into()));
        assert!(!stop(&cache, 10.into()));
        let read = admit(
            Some(&active),
            &prepared,
            std::future::pending::<anyhow::Result<()>>(),
        );
        let (result, canceled) = tokio::join!(biased; read, async { stop(&cache, 12.into()) });
        assert!(canceled);
        let reason = ListStop::classify(&result.unwrap_err(), ListStop::Admission);
        let denial = reason.denial(&prepared, 13.into());
        assert_eq!(denial.causation_id, Some(original.order_init.event_id));
        assert!(
            denial
                .reason
                .contains("submission interrupted by cancellation")
        );
        drop(active);

        let admitted = slot.register(&[original]).unwrap();
        admit(Some(&admitted), &prepared, async { Ok(()) })
            .await
            .unwrap();
        assert!(!stop(&cache, 14.into()));
        assert!(!admitted.stop.is_cancelled());
    }

    #[tokio::test]
    async fn order_list_cancel_local_cannot_claim_an_admitted_order() {
        let client = ClientId::from("TBANK");
        let instrument = "TEST.MOEX".parse().unwrap();
        let (cache, list, commands) = waiting_pair(client, instrument);
        let slot = ActiveList::default();
        let active = slot.register(&commands).unwrap();
        let cancel = |index: usize| {
            CancelOrder::new(
                list.trader_id,
                Some(client),
                list.strategy_id,
                instrument,
                commands[index].client_order_id,
                None,
                UUID4::new(),
                12.into(),
                None,
                None,
                None,
            )
        };
        let local = |cmd: CancelOrder| slot.interrupt_local(&cache, client, &cmd).unwrap();

        let mut stale = cancel(1);
        stale.ts_init = 10.into();
        assert!(!local(stale));
        let mut foreign = cancel(1);
        foreign.client_id = Some(ClientId::from("OTHER"));
        assert!(!local(foreign));
        let (other, _) = cash_pair(client, instrument);
        assert!(!slot.interrupt_local(&other, client, &cancel(1)).unwrap());

        assert!(active.claim(&commands[1]).is_err());
        admit(Some(&active), &commands[0], async { Ok(()) })
            .await
            .unwrap();
        assert!(!local(cancel(0)));
        assert!(!active.stop.is_cancelled());
        let waiting = admit(
            Some(&active),
            &commands[1],
            std::future::pending::<anyhow::Result<()>>(),
        );
        let (result, canceled) = tokio::join!(biased; waiting, async { local(cancel(1)) });
        assert!(canceled);
        assert!(result.unwrap_err().is::<ListInterrupted>());
        assert!(
            active
                .claim(&commands[1])
                .unwrap_err()
                .is::<ListInterrupted>()
        );
        assert!(!local(cancel(0)));
        drop(active);
        assert!(!local(cancel(1)));

        let fresh = slot.register(&commands).unwrap();
        assert!(local(cancel(0)));
        assert!(
            fresh
                .claim(&commands[0])
                .unwrap_err()
                .is::<ListInterrupted>()
        );
    }

    #[tokio::test]
    async fn cancellation_during_execution_pacing_keeps_the_leg_unclaimed() {
        let (_, _, commands) = waiting_pair(ClientId::from("TBANK"), "TEST.MOEX".parse().unwrap());
        let active = ActiveList::default().register(&commands).unwrap();
        let client =
            crate::tbank::TBankClient::new(Environment::Sandbox, "fixture".into(), 10).unwrap();
        let _first = client.reserve_order().await;
        let waiting = admit(Some(&active), &commands[0], async {
            Ok(client.reserve_order().await)
        });
        let (result, ()) = tokio::join!(biased; waiting, async { active.interrupt() });
        assert!(result.unwrap_err().is::<ListInterrupted>());
        assert_eq!(*active.admitted.lock().unwrap(), 0);
        assert!(
            active
                .claim(&commands[0])
                .unwrap_err()
                .is::<ListInterrupted>()
        );
    }

    #[tokio::test]
    async fn order_list_cancel_interrupts_only_matching_admission_reads() {
        let client = ClientId::from("TBANK");
        let instrument = "TEST.MOEX".parse().unwrap();
        let (cache, list, legs) = waiting_pair(client, instrument);
        let slot = ActiveList::default();
        let active = slot.register(&legs).unwrap();
        assert!(slot.register(&legs).is_err());
        let cancel = |id| {
            CancelOrder::new(
                list.trader_id,
                Some(client),
                list.strategy_id,
                instrument,
                id,
                None,
                UUID4::new(),
                12.into(),
                None,
                None,
                None,
            )
        };
        let target = legs[0].client_order_id;
        assert!(
            slot.matching(&cache, &[cancel(ClientOrderId::from("other"))])
                .is_none()
        );
        let (other, _) = cash_pair(client, instrument);
        assert!(slot.matching(&other, &[cancel(target)]).is_none());
        let interrupted = slot.matching(&cache, &[cancel(target)]).unwrap();
        let read = until_cancel(Some(&active), std::future::pending::<anyhow::Result<()>>());
        let (result, ()) = tokio::join!(read, async {
            interrupted.interrupt();
        });
        let reason = ListStop::classify(&result.unwrap_err(), ListStop::Sync);
        let event = reason.denial(&legs[1], 13.into());
        assert_eq!(event.causation_id, Some(legs[1].order_init.event_id));
        assert!(event.reason.contains("interrupted by cancellation"));
        assert!(until_cancel(Some(&active), async { Ok(()) }).await.is_err());
        drop(interrupted);
        drop(active);
        assert!(slot.matching(&cache, &[cancel(target)]).is_none());
        let next = slot.register(&legs).unwrap();
        until_cancel(Some(&next), async { Ok(()) }).await.unwrap();
        let result = until_cancel(Some(&next), async {
            next.interrupt();
            Ok(())
        })
        .await;
        assert!(result.unwrap_err().is::<ListInterrupted>());
    }

    #[tokio::test]
    async fn list_command_deadline_bounds_preparation_and_preserves_causation() {
        use crate::production_risk::AdmissionDenied;

        let client = ClientId::from("TBANK");
        let instrument = "TEST.MOEX".parse().unwrap();
        let (cache, list) = cash_pair(client, instrument);
        let legs = list_commands(
            &cache,
            Environment::Sandbox,
            client,
            list.trader_id,
            instrument,
            &list,
        )
        .unwrap();
        let cmd = &legs[1];
        let expired = prepare_within_budget(
            Some(cmd.ts_init),
            12.into(),
            5,
            std::future::pending::<anyhow::Result<()>>(),
        )
        .await
        .unwrap_err();
        let future = prepare_within_budget(Some(cmd.ts_init), 10.into(), 5, async { Ok(()) })
            .await
            .unwrap_err();
        let stale = prepare_within_budget(Some(cmd.ts_init), 17.into(), 5, async { Ok(()) })
            .await
            .unwrap_err();
        // An emulator release can retain its original list ID and timestamp.
        prepare_within_budget(None, 17.into(), 5, async { Ok(()) })
            .await
            .unwrap();
        let risk = None::<()>.context(AdmissionDenied::Risk).unwrap_err();
        for (error, fallback, expected) in [
            (expired, ListStop::Admission, "command expired"),
            (future, ListStop::Sync, "timestamp in the future"),
            (stale, ListStop::Sync, "command expired"),
            (risk, ListStop::Admission, "production risk denied"),
            (
                anyhow::anyhow!("sensitive"),
                ListStop::Sync,
                "native state unavailable",
            ),
            (
                anyhow::anyhow!("sensitive"),
                ListStop::Admission,
                "admission refused",
            ),
            (
                anyhow::anyhow!("sensitive"),
                ListStop::Recovery,
                "prior order requires reconciliation",
            ),
        ] {
            let cause = ListStop::classify(&error.context("sensitive"), fallback);
            let denial = cause.denial(cmd, 18.into());
            assert!(denial.reason.as_str().ends_with(expected));
            assert!(!denial.reason.as_str().contains("sensitive"));
            assert_eq!(denial.causation_id, Some(cmd.order_init.event_id));
            assert_eq!(denial.client_order_id, cmd.client_order_id);
        }
    }

    pub(crate) fn cash_pair(
        client: ClientId,
        instrument: InstrumentId,
    ) -> (Cache, SubmitOrderList) {
        cash_limits(client, instrument, OrderSide::Buy)
    }

    pub(crate) fn cash_limits(
        client: ClientId,
        instrument: InstrumentId,
        side: OrderSide,
    ) -> (Cache, SubmitOrderList) {
        cash_members(client, [(instrument, side); 2])
    }

    pub(crate) fn cash_members(
        client: ClientId,
        members: [(InstrumentId, OrderSide); 2],
    ) -> (Cache, SubmitOrderList) {
        let mut cache = Cache::default();
        let orders = ["first", "second"]
            .into_iter()
            .zip(members)
            .map(|(id, (instrument, side))| {
                OrderTestBuilder::new(OrderType::Limit)
                    .trader_id(TraderId::from("TRADER-001"))
                    .client_order_id(ClientOrderId::from(id))
                    .instrument_id(instrument)
                    .order_list_id(OrderListId::from("PAIR"))
                    .side(side)
                    .time_in_force(TimeInForce::Day)
                    .quantity(Quantity::from(20))
                    .price(Price::from("100.25"))
                    .build()
            })
            .collect::<Vec<_>>();
        let trader = orders[0].trader_id();
        let cmd = SubmitOrderList::new(
            trader,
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
        (cache, cmd)
    }
}

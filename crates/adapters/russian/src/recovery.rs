//! Verify that every retained terminal order is represented by actual native
//! order events. Enqueueing a report is not evidence of application.
//! A missing or divergent cache is an explicit recovery blocker.

use std::collections::{HashMap, HashSet};

use anyhow::Context;
use nautilus_common::cache::Cache;
use nautilus_core::{Params, UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::{Account, AccountAny},
    enums::{AccountType, OmsType, OrderSide, OrderStatus, OrderType, TimeInForce},
    events::{
        AccountState, OrderAccepted, OrderEventAny, OrderFilled, OrderInitialized, OrderReleased,
        OrderSubmitted,
    },
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, TradeId, TraderId,
    },
    instruments::InstrumentAny,
    orders::{Order, OrderAny},
    position::Position,
    reports::{ExecutionFillFact, FillCommission, FillReport, OrderStatusReport},
    types::{AccountBalance, Money, Quantity},
};

use crate::{
    order_journal::OrderJournal,
    reports::{fill_reports, order_report},
};

pub(crate) fn retained_submission(
    journal: &OrderJournal,
    order: &OrderAny,
    report: &OrderStatusReport,
) -> anyhow::Result<Option<OrderSubmitted>> {
    journal.require_consistent_executions()?;
    let request = journal
        .request_for_client(order.client_order_id())
        .context("missing retained request")?;
    let intent = journal.order(request).context("missing retained intent")?;
    let initial = journal.submission_intent(request)?;
    let event = if journal.is_production_contract(request)
        && let Some(event) = initial.release_submission()
    {
        verify_retained_release(initial, order, event)?;
        event
    } else if let Some(event) = initial.retained_event(order)? {
        event
    } else {
        return Ok(None);
    };
    let observed = journal
        .latest(request)
        .context("missing retained order status")?;
    let mut expected = order_report(event.account_id, intent, observed)?;
    expected.report_id = report.report_id;
    anyhow::ensure!(
        &expected == report,
        "broker report differs from retained submission"
    );
    Ok(Some(event))
}

/// A submitted order has no venue alias yet. Only a confirmed replacement
/// chain can establish that the current report belongs to a successor.
pub(crate) fn original_acceptance(
    journal: &OrderJournal,
    order: &OrderAny,
    report: &OrderStatusReport,
) -> anyhow::Result<Option<OrderAccepted>> {
    let request = journal
        .request_for_client(order.client_order_id())
        .context("missing retained acceptance request")?;

    if journal.replacement_target(request).is_none() {
        return Ok(None);
    }
    journal.require_consistent_executions()?;
    let initial = journal.submission_intent(request)?;
    let submitted = if let Some(event) = initial.release_submission() {
        anyhow::ensure!(
            matches!(order.events_ref(), [.., OrderEventAny::Released(release), OrderEventAny::Submitted(_)]
                if event.causation_id == Some(release.event_id)),
            "replacement submission does not follow its local release"
        );
        event
    } else {
        initial
            .retained_event(order)?
            .context("missing original submission for replacement")?
    };
    anyhow::ensure!(
        journal.unconfirmed_replacement().is_none()
            && journal.request_for_venue(report.venue_order_id.as_str()) == Some(request)
            && order.status() == OrderStatus::Submitted
            && order.venue_order_id().is_none()
            && order.last_event() == &OrderEventAny::Submitted(submitted)
            && submitted.account_id == report.account_id
            && submitted.trader_id == order.trader_id()
            && submitted.strategy_id == order.strategy_id(),
        "unverified original submission for replacement"
    );
    let current = journal
        .order(request)
        .context("missing confirmed replacement")?;
    let mut expected = order_report(
        report.account_id,
        current,
        journal
            .latest(request)
            .context("missing replacement status")?,
    )?;
    expected.report_id = report.report_id;
    anyhow::ensure!(
        &expected == report,
        "replacement report differs from journal"
    );
    let prior = order_report(
        report.account_id,
        initial,
        journal
            .latest(initial.request_id())
            .context("missing original order status")?,
    )?;
    verify_order_report_identity(order, order.trader_id(), &prior)?;
    anyhow::ensure!(
        prior.order_status == OrderStatus::Canceled
            && prior.filled_qty.is_zero()
            && prior.venue_order_id != report.venue_order_id
            && prior.ts_accepted <= report.ts_init
            && submitted
                .ts_event
                .as_u64()
                .saturating_sub(prior.ts_accepted.as_u64())
                <= crate::orders::MAX_BROKER_CLOCK_LAG_NS,
        "invalid unfilled predecessor for replacement"
    );
    Ok(Some(OrderAccepted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        prior.venue_order_id,
        report.account_id,
        UUID4::new(),
        prior.ts_accepted.max(submitted.ts_event),
        get_atomic_clock_realtime().get_time_ns(),
        true,
        None,
    )))
}

pub(crate) fn verify_retained_cash_submission(
    journal: &OrderJournal,
    request: UUID4,
    order: &OrderAny,
    cache: &Cache,
    trader: TraderId,
    client: ClientId,
    account: AccountId,
) -> anyhow::Result<()> {
    let intent = journal.submission_intent(request)?;
    verify_cash_submission(intent, order, cache, trader, client, account)?;

    // Use the broker revision even when the cached parent lags reconciliation.
    // After a fill or cancellation OrderManager may already have activated,
    // resized or canceled the exits independently of any entry amendment.
    if let Some(entry) = &intent.bracket_submission
        && journal
            .latest(request)
            .is_none_or(|o| o.status == crate::orders::BrokerOrderStatus::New)
    {
        crate::bracket::verify_held_protection(journal, request, entry, order, cache)?;
    }
    Ok(())
}

pub(crate) fn verify_release_terms(
    intent: &crate::orders::PreparedOrder,
    original: &OrderInitialized,
    leg: &OrderInitialized,
    release: &OrderReleased,
    submitted: OrderSubmitted,
) -> anyhow::Result<()> {
    let (kind, tif) = intent.instruction().native_type();
    anyhow::ensure!(
        original.emulation_trigger.is_some()
            && original.event_id != leg.event_id
            && original.order_side == leg.order_side
            && original.reduce_only == leg.reduce_only
            && original.order_list_id == leg.order_list_id
            && original.contingency_type == leg.contingency_type
            && original.parent_order_id == leg.parent_order_id
            && original.linked_order_ids == leg.linked_order_ids
            && original.time_in_force == tif
            && leg.emulation_trigger.is_none()
            && leg.order_type == kind
            && leg.time_in_force == tif
            && leg.order_side == intent.side()
            && leg.quantity.as_decimal() == intent.native_units(intent.lots())?.into()
            && leg.price.map(|px| px.as_decimal()) == intent.native_price()
            && leg.reduce_only == intent.reduction.is_some()
            && !leg.post_only
            && !leg.quote_quantity
            && submitted.causation_id == Some(release.event_id)
            && release.ts_event <= submitted.ts_event,
        "order release differs from retained intent"
    );
    Ok(())
}

// A crash can leave the cache immediately before or after OrderSubmitted.
// Compare the transformed initialization, since later revisions and partial
// fills can change the working order without changing its original request.
pub(crate) fn verify_retained_release(
    intent: &crate::orders::PreparedOrder,
    order: &OrderAny,
    submitted: OrderSubmitted,
) -> anyhow::Result<()> {
    let events = order.events_ref();
    let index = events
        .iter()
        .position(|event| matches!(event, OrderEventAny::Released(_)))
        .context("missing native order release")?;
    let [
        OrderEventAny::Initialized(original),
        ..,
        OrderEventAny::Initialized(leg),
        OrderEventAny::Released(release),
    ] = &events[..=index]
    else {
        anyhow::bail!("missing native order trigger history");
    };
    verify_release_terms(intent, original, leg, release, submitted)?;
    anyhow::ensure!(
        intent.derivative_release.as_deref().is_none_or(|trigger| {
            &trigger.original == original && &trigger.limit == leg && &trigger.release == release
        }) && events[..=index].iter().all(|event| {
            event.client_order_id() == submitted.client_order_id
                && event.trader_id() == submitted.trader_id
                && event.strategy_id() == submitted.strategy_id
                && event.instrument_id() == submitted.instrument_id
        }),
        "order release differs from retained intent"
    );
    let tail = &events[index + 1..];
    anyhow::ensure!(
        if tail.is_empty() {
            order.status() == OrderStatus::Released
                && order.account_id().is_none()
                && order.venue_order_id().is_none()
                && order.filled_qty().is_zero()
        } else {
            tail[0] == OrderEventAny::Submitted(submitted)
                && order.account_id() == Some(submitted.account_id)
                && !tail[1..]
                    .iter()
                    .any(|e| matches!(e, OrderEventAny::Submitted(_) | OrderEventAny::Released(_)))
        },
        "native submission does not follow retained order release"
    );
    Ok(())
}

pub(crate) fn verify_cash_submission(
    intent: &crate::orders::PreparedOrder,
    order: &OrderAny,
    cache: &Cache,
    trader: TraderId,
    client: ClientId,
    account: AccountId,
) -> anyhow::Result<()> {
    let event = if let Some(submitted) = intent.release_submission() {
        verify_retained_release(intent, order, submitted)?;
        submitted
    } else if let Some(event) = intent.retained_event(order)? {
        event
    } else {
        return Ok(());
    };

    if let Some(entry) = &intent.bracket_submission {
        crate::bracket::verify_bracket_entry(entry, order, cache, client, account)?;
    }
    anyhow::ensure!(
        (order.order_list_id().is_none()
            || intent.release_submission().is_some()
            || intent.bracket_submission.is_some()
            || intent.list_submission().is_some() && independent_day_limit(order))
            && event.trader_id == trader
            && event.account_id == account
            && cache.client_id(&event.client_order_id) == Some(&client)
            && intent.reduction.is_none_or(|(_, target)| {
                cache.position_id(&event.client_order_id) == Some(&target)
                    && order.position_id().is_none_or(|id| id == target)
            }),
        "retained cash submission differs from native routing"
    );
    Ok(())
}

/// A released stop has left the emulator but may not yet have an account ID.
/// Capture it before strategies start. Never infer a broker outcome or resubmit
/// from the trigger alone. An undispatched release requires both a verified
/// receipt and a native denial tied to that release.
#[derive(Debug, Default)]
pub(crate) struct InterruptedReleases {
    captured: Vec<(ClientOrderId, Option<UUID4>)>,
    undispatched: HashSet<(ClientOrderId, UUID4)>,
}

impl InterruptedReleases {
    pub(crate) fn capture(
        cache: &Cache,
        client: ClientId,
        trader: TraderId,
        in_scope: impl Fn(InstrumentId) -> bool,
    ) -> Self {
        let mut ids = Vec::new();

        for order in cache.orders_active_local_refs(None, None, None, None, None) {
            if order.status() != OrderStatus::Released || order.trader_id() != trader {
                continue;
            }

            let id = order.client_order_id();
            // The execution engine may have crashed before claiming a route.
            // An explicit route takes precedence over overlapping instruments.
            let owned = match cache.client_id(&id) {
                Some(route) => *route == client,
                None => in_scope(order.instrument_id()),
            };

            if owned {
                log::warn!(
                    "T-Bank {client} found interrupted release {id} for {} on connection. Reconcile before submitting or replacing orders",
                    order.instrument_id()
                );
                let release = match order.last_event() {
                    OrderEventAny::Released(event) => Some(event.event_id),
                    _ => None,
                };
                ids.push((id, release));
            }
        }
        Self {
            captured: ids,
            undispatched: HashSet::new(),
        }
    }

    pub(crate) fn mark_undispatched(&mut self, id: ClientOrderId, release: UUID4) {
        self.undispatched.insert((id, release));
    }

    pub(crate) fn require_clear(&self, cache: &Cache, account: AccountId) -> anyhow::Result<()> {
        for (id, release) in &self.captured {
            let order = cache.try_order_ref(id)?;

            if let Some(cause) = release
                && self.undispatched.contains(&(*id, *cause))
                && order.status() == OrderStatus::Denied
                && order.account_id().is_none()
                && matches!(order.events_ref(), [.., OrderEventAny::Released(event), OrderEventAny::Denied(denial)]
                    if event.event_id == *cause && denial.causation_id == Some(*cause))
            {
                continue;
            }
            anyhow::ensure!(
                release.is_some()
                    && order.account_id() == Some(account)
                    && !order.is_active_local()
                    && order.events_ref().iter().any(|e| matches!(
                        e, OrderEventAny::Submitted(event)
                            if event.causation_id == *release && event.account_id == account
                    )),
                "T-Bank release {id} requires reconciliation before new orders or replacements"
            );
        }
        Ok(())
    }
}

// Do not apply an absolute broker cash observation to a locally calculated
// account: that would mix authorities and could double-count cash deltas.
pub(crate) fn reported_rub_balance(account: &AccountAny) -> anyhow::Result<AccountBalance> {
    anyhow::ensure!(
        matches!(account, AccountAny::Cash(_)) && !Account::calculated_account_state(account),
        "broker refresh requires a reported-only native cash account"
    );
    let balances = account.balances();
    anyhow::ensure!(balances.len() == 1, "one native RUB wallet required");
    let balance = balances
        .into_values()
        .next()
        .context("missing native RUB wallet")?;
    anyhow::ensure!(
        balance.currency.code.as_str() == "RUB"
            && account.base_currency() == Some(balance.currency),
        "native cash account currency mismatch"
    );
    Ok(balance)
}

pub(crate) fn verify_reported_cash_account(account: &AccountAny) -> anyhow::Result<()> {
    let balance = reported_rub_balance(account)?;
    anyhow::ensure!(
        balance.locked.as_decimal().is_zero() && balance.total == balance.free,
        "native cash account is not an unencumbered RUB wallet"
    );
    Ok(())
}

pub(crate) fn cash_refresh_event(
    account: &AccountAny,
    balance: AccountBalance,
    at: UnixNanos,
) -> anyhow::Result<Option<AccountState>> {
    reported_cash_event(account, balance, at, false)
}

pub(crate) fn reported_cash_event(
    account: &AccountAny,
    balance: AccountBalance,
    at: UnixNanos,
    history_verified: bool,
) -> anyhow::Result<Option<AccountState>> {
    let current = reported_rub_balance(account)?;
    let prior = account
        .last_event()
        .context("native account has no state event")?;
    anyhow::ensure!(
        at >= prior.ts_event && at >= prior.ts_init,
        "broker cash observation predates native account state"
    );
    anyhow::ensure!(
        current.currency == balance.currency,
        "cash refresh changes account currency"
    );

    if current == balance && !history_verified {
        return Ok(None);
    }
    let currency = balance.currency;
    let info = history_verified.then(|| {
        Params::new(
            [(
                "tbank_cash_history_verified".to_owned(),
                serde_json::Value::Bool(true),
            )]
            .into_iter()
            .collect(),
        )
    });
    Ok(Some(
        AccountState::new(
            Account::id(account),
            AccountType::Cash,
            vec![balance],
            vec![],
            true,
            UUID4::new(),
            at,
            at,
            Some(currency),
        )
        .with_info(info),
    ))
}

/// A read-only native financial cut for the supported unencumbered spot
/// recovery contour. No broker-derived position or cost basis is adopted.
#[derive(Debug, PartialEq)]
pub(crate) struct NativeRecoveryInventory {
    pub cash: AccountBalance,
    pub account_event_id: UUID4,
    pub positions: HashMap<InstrumentId, rust_decimal::Decimal>,
}

pub(crate) struct SpotPosition {
    id: PositionId,
    opening_order_id: ClientOrderId,
    instrument_id: InstrumentId,
    account_id: AccountId,
    trader_id: TraderId,
    signed_qty: rust_decimal::Decimal,
}

impl From<&Position> for SpotPosition {
    fn from(position: &Position) -> Self {
        Self {
            id: position.id,
            opening_order_id: position.opening_order_id,
            instrument_id: position.instrument_id,
            account_id: position.account_id,
            trader_id: position.trader_id,
            signed_qty: position.signed_qty,
        }
    }
}

pub(crate) fn sandbox_position_quantities(
    journal: &OrderJournal,
    cache: &Cache,
    account_id: AccountId,
    trader: TraderId,
) -> anyhow::Result<HashMap<InstrumentId, rust_decimal::Decimal>> {
    spot_position_quantities(
        journal,
        cache
            .positions(None, None, None, Some(&account_id), None)
            .into_iter()
            .map(|position| SpotPosition::from(&*position)),
        account_id,
        trader,
    )
}

pub(crate) fn spot_position_quantities(
    journal: &OrderJournal,
    rows: impl IntoIterator<Item = SpotPosition>,
    account_id: AccountId,
    trader: TraderId,
) -> anyhow::Result<HashMap<InstrumentId, rust_decimal::Decimal>> {
    let mut positions = HashMap::new();
    let mut unverified = HashSet::new();

    for position in rows {
        anyhow::ensure!(
            position.trader_id == trader && position.account_id == account_id,
            "foreign position in sandbox account"
        );

        if position.signed_qty.is_zero() {
            continue;
        }
        anyhow::ensure!(
            position.signed_qty > rust_decimal::Decimal::ZERO,
            "short spot position unsupported"
        );
        let instrument = position.instrument_id;
        let scoped = position.id
            == nautilus_common::cache::external_netting_position_id(instrument, account_id)
            || journal
                .request_for_client(position.opening_order_id)
                .and_then(|id| journal.order(id))
                .is_some_and(|order| order.instrument() == instrument);
        match positions.entry(instrument) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                if !scoped {
                    unverified.insert(instrument);
                }
                entry.insert(position.signed_qty);
            }
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                anyhow::ensure!(
                    scoped && !unverified.contains(&instrument),
                    "split position lacks native ownership evidence"
                );
                let total = entry
                    .get()
                    .checked_add(position.signed_qty)
                    .context("sandbox position quantity overflow")?;
                entry.insert(total);
            }
        }
    }
    Ok(positions)
}

pub(crate) fn native_recovery_inventory(
    journal: &OrderJournal,
    cache: &Cache,
    account_id: AccountId,
    trader: TraderId,
    client_id: ClientId,
) -> anyhow::Result<NativeRecoveryInventory> {
    let account = cache
        .account(&account_id)
        .context("native recovery account unavailable")?;
    // A restart can load a previously verified reservation even though the
    // broker already closed the order. The caller verifies the released funds
    // before comparing the native and broker cash cuts.
    let cash = reported_rub_balance(&account)?;
    let account_event_id = account
        .last_event()
        .context("native recovery account has no state event")?
        .event_id;

    let positions = sandbox_position_quantities(journal, cache, account_id, trader)?;
    let snapshots = capture_retained_orders(journal, cache, account_id, trader, client_id, None)?;
    journal.verify_private_inventory()?;
    for (id, order) in &snapshots {
        verify_order_applied_with_cache(journal, cache, account_id, trader, *id, order)?;
    }
    Ok(NativeRecoveryInventory {
        cash,
        account_event_id,
        positions,
    })
}

/// Aggregate cash is not a per-order broker reserve field. Attribute it only
/// within the single-active-buy scope; preserve any excess as unexplained,
/// never as an inferred execution commission.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BuyReservationEvidence {
    pub request_id: UUID4,
    pub observed_blocked_nanos: i128,
    pub remaining_limit_notional_nanos: i128,
    pub unexplained_nanos: i128,
}

pub(crate) fn verify_buy_reservation(
    buys: &[(UUID4, i128)],
    blocked_nanos: i128,
) -> anyhow::Result<Option<BuyReservationEvidence>> {
    let notional = verify_aggregate_buy_reservation(buys, blocked_nanos)?;
    match buys {
        [] => Ok(None),
        [(request_id, remaining)] => Ok(Some(BuyReservationEvidence {
            request_id: *request_id,
            observed_blocked_nanos: blocked_nanos,
            remaining_limit_notional_nanos: *remaining,
            unexplained_nanos: blocked_nanos - notional,
        })),
        _ => anyhow::bail!(
            "aggregate cash reserve cannot be uniquely attributed to multiple active buys"
        ),
    }
}

/// A pooled broker reserve can prove total coverage, never the individual
/// allocation or commission. Return the checked remaining limit notional.
pub(crate) fn verify_aggregate_buy_reservation(
    buys: &[(UUID4, i128)],
    blocked_nanos: i128,
) -> anyhow::Result<i128> {
    anyhow::ensure!(blocked_nanos >= 0, "negative broker cash reservation");
    let mut ids = HashSet::with_capacity(buys.len());
    let mut notional = 0_i128;

    for (id, amount) in buys {
        anyhow::ensure!(
            *amount > 0 && ids.insert(*id),
            "invalid or duplicate active buy reservation"
        );
        notional = notional
            .checked_add(*amount)
            .context("buy reservation total overflow")?;
    }

    anyhow::ensure!(
        !buys.is_empty() || blocked_nanos == 0,
        "blocked cash without a retained active buy"
    );
    anyhow::ensure!(
        blocked_nanos >= notional,
        "observed cash reserve below remaining buy limit notional"
    );
    Ok(notional)
}

/// Verify active orders and aggregate native exposure against an independently
/// checked broker cut. This does not infer a free/total cash balance from
/// broker withdrawal limits or authorize new orders.
pub(crate) fn verify_native_active_recovery(
    owner: &crate::execution::SandboxOrderClient,
    cache: &Cache,
    account_id: AccountId,
    trader: TraderId,
    client_id: ClientId,
    verified: &[crate::provider::VerifiedInstrument],
    broker: &crate::accounts::AccountObservation,
) -> anyhow::Result<()> {
    let journal = owner.journal();
    anyhow::ensure!(
        broker.account == journal.account(),
        "active recovery broker account mismatch"
    );
    // Active and terminal recovery must inspect exactly the same owned
    // account scope. Validate ownership even when a broker order has no fills.
    let snapshots = capture_retained_orders(journal, cache, account_id, trader, client_id, None)?;
    for (id, order) in &snapshots {
        if journal
            .latest(*id)
            .is_some_and(|obs| !obs.status.is_terminal())
        {
            let intent = journal.order(*id).context("missing active order intent")?;
            crate::orders::verify_active_oco(cache, order, client_id, intent)?;
        }
    }
    RecoveryFeeEvidence::capture(cache, account_id, &snapshots)?.verify_active_snapshots(
        owner,
        account_id,
        trader,
        &snapshots,
        verified,
        &[],
    )?;
    let positions = sandbox_position_quantities(journal, cache, account_id, trader)?;
    broker.verify_positions(&positions)?;
    Ok(())
}

/// Compare the two native cuts around the independent broker observations.
/// A changed native account or exposure invalidates the recovered cut even
/// when its current cash happens to equal the broker balance.
pub(crate) fn verify_native_cash_cut(
    before: &NativeRecoveryInventory,
    after: &NativeRecoveryInventory,
    broker: &AccountBalance,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        before == after,
        "native financial inventory changed during broker recovery"
    );
    anyhow::ensure!(
        &after.cash == broker,
        "native and broker recovery cash balances disagree"
    );
    Ok(())
}

pub(crate) fn match_fill_identity(
    actual: &OrderFilled,
    expected: &FillReport,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        actual.account_id == expected.account_id
            && actual.instrument_id == expected.instrument_id
            && Some(actual.client_order_id) == expected.client_order_id
            && actual.venue_order_id == expected.venue_order_id
            && actual.trade_id == expected.trade_id
            && actual.order_side == expected.order_side
            && actual.last_qty == expected.last_qty
            && actual.last_px == expected.last_px
            && actual.ts_event == expected.ts_event,
        "native execution differs from retained actual trade"
    );
    Ok(())
}

pub(crate) fn match_fill(actual: &OrderFilled, expected: &FillReport) -> anyhow::Result<()> {
    match_fill_identity(actual, expected)?;
    anyhow::ensure!(
        actual.commission == Some(expected.commission),
        "native execution commission differs from retained actual cost"
    );
    Ok(())
}

// The original order event is immutable: a later settlement may place its
// final commission in causally linked position fragments instead.
// Distinguish an unsettled fee (including a correctly posted subset of a
// flip) from conflicting financial state. Use the same allocation algorithm
// as the execution engine; a matching aggregate alone is not sufficient.
fn inspect_deferred_position_fragments<'a>(
    actual: &OrderFilled,
    expected: &FillReport,
    fragments: impl IntoIterator<Item = &'a OrderFilled>,
) -> anyhow::Result<bool> {
    match_fill_identity(actual, expected)?;
    anyhow::ensure!(
        actual.commission.is_none(),
        "deferred proof requires an originally unknown fee"
    );
    let mut seen = HashSet::new();
    let mut quantity = Quantity::zero(expected.last_qty.precision);
    let mut retained = Vec::with_capacity(2);

    for fragment in fragments {
        anyhow::ensure!(
            (fragment.event_id == actual.event_id
                || fragment.causation_id == Some(actual.event_id))
                && seen.insert(fragment.event_id)
                && fragment.trader_id == actual.trader_id
                && fragment.strategy_id == actual.strategy_id
                && fragment.account_id == actual.account_id
                && fragment.instrument_id == actual.instrument_id
                && fragment.client_order_id == actual.client_order_id
                && fragment.venue_order_id == actual.venue_order_id
                && fragment.trade_id == actual.trade_id
                && fragment.order_side == actual.order_side
                && fragment.last_px == actual.last_px
                && fragment.ts_event == actual.ts_event,
            "deferred position fragment identity or causation mismatch"
        );
        anyhow::ensure!(
            fragment.last_qty.non_zero(),
            "zero deferred execution fragment"
        );
        quantity = quantity
            .checked_add(fragment.last_qty)
            .context("deferred quantity overflow")?;
        anyhow::ensure!(retained.len() < 2, "ambiguous deferred execution fragments");
        retained.push(fragment);
    }
    anyhow::ensure!(
        !retained.is_empty() && quantity == expected.last_qty,
        "deferred position quantity differs from broker"
    );

    let verify = |fragment: &OrderFilled, allocated: Money| -> anyhow::Result<bool> {
        if let Some(posted) = fragment.commission {
            anyhow::ensure!(
                posted == allocated,
                "deferred fragment commission differs from native allocation"
            );
            Ok(true)
        } else {
            Ok(false)
        }
    };

    match retained.as_slice() {
        [only] => verify(only, expected.commission),
        [a, b] => {
            // Cache iteration order is not execution order. The closing
            // fragment keeps the source ID; the opening one points to it.
            let (first, second) = if a.event_id == actual.event_id {
                (*a, *b)
            } else {
                (*b, *a)
            };
            anyhow::ensure!(
                first.event_id == actual.event_id && second.causation_id == Some(actual.event_id),
                "deferred flip lacks closing/opening provenance"
            );
            let mut source = actual.clone();
            source.commission = Some(expected.commission);
            let (closing, opening) = source.split_for_position_flip(
                first.last_qty,
                second.position_id,
                second.event_id,
            )?;
            anyhow::ensure!(
                closing.last_qty == first.last_qty && opening.last_qty == second.last_qty,
                "deferred flip allocation quantity mismatch"
            );
            let first_settled = verify(
                first,
                closing.commission.context("missing closing allocation")?,
            )?;
            let second_settled = verify(
                second,
                opening.commission.context("missing opening allocation")?,
            )?;
            Ok(first_settled && second_settled)
        }
        _ => anyhow::bail!("missing or ambiguous deferred fragments"),
    }
}

fn verify_deferred_position_fragments<'a>(
    actual: &OrderFilled,
    expected: &FillReport,
    fragments: impl IntoIterator<Item = &'a OrderFilled>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        inspect_deferred_position_fragments(actual, expected, fragments)?,
        "deferred position fee is still unknown"
    );
    Ok(())
}

pub(crate) fn match_fill_with_cache(
    cache: &Cache,
    actual: &OrderFilled,
    expected: &FillReport,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        inspect_fill_with_cache(cache, actual, expected)?,
        "deferred position fee is still unknown"
    );
    Ok(())
}

pub(crate) fn inspect_fill_with_cache(
    cache: &Cache,
    actual: &OrderFilled,
    expected: &FillReport,
) -> anyhow::Result<bool> {
    if actual.commission.is_some() {
        match_fill(actual, expected)?;
        return Ok(true);
    }
    let account = cache
        .account(&actual.account_id)
        .context("deferred recovery account missing")?;
    anyhow::ensure!(
        !account.calculated_account_state(),
        "deferred recovery requires a broker-reported account"
    );
    let margin_option = match (&*account, cache.instrument(&actual.instrument_id)) {
        (AccountAny::Cash(_), _)
        | (AccountAny::Margin(_), Some(InstrumentAny::FuturesContract(_))) => false,
        (AccountAny::Margin(_), Some(InstrumentAny::OptionContract(_))) => {
            let client = cache
                .client_id(&actual.client_order_id)
                .context("missing option execution client")?;
            anyhow::ensure!(
                actual.order_side == OrderSide::Buy
                    && !actual.strategy_id.is_external()
                    && cache.resolve_oms_type(actual.strategy_id, Some(*client))
                        == OmsType::Netting,
                "deferred margin option fee requires an owned netting purchase"
            );
            true
        }
        _ => anyhow::bail!("unsupported deferred recovery account or instrument"),
    };
    let positions = cache.positions(
        None,
        Some(&actual.instrument_id),
        None,
        Some(&actual.account_id),
        None,
    );
    let mut fragments = Vec::new();
    for position in &positions {
        fragments.extend(position.fill_fragments(actual.client_order_id, actual.trade_id));
    }

    if margin_option {
        anyhow::ensure!(
            matches!(fragments.as_slice(), [only] if only.event_id == actual.event_id),
            "deferred option fee requires one original netting fill"
        );
    }
    inspect_deferred_position_fragments(actual, expected, fragments)
}

/// Capture the complete retained account order scope on the core thread.
/// A new local command may be excluded only before any broker execution or
/// venue alias exists; external account orders are never silently adopted.
pub(crate) fn capture_retained_orders(
    journal: &OrderJournal,
    cache: &Cache,
    account: AccountId,
    trader: TraderId,
    client: ClientId,
    new_order: Option<ClientOrderId>,
) -> anyhow::Result<Vec<(UUID4, OrderAny)>> {
    journal.require_consistent_executions()?;
    let requests = journal.requests();
    let mut ids = HashSet::with_capacity(requests.len());
    let mut snapshots = Vec::with_capacity(requests.len());
    for id in requests {
        let intent = journal.order(id).context("missing retained intent")?;
        let order_id = intent.client_order_id();
        anyhow::ensure!(
            ids.insert(order_id),
            "duplicate retained client order identity"
        );
        anyhow::ensure!(
            new_order != Some(order_id),
            "new command already has a retained broker intent"
        );
        let order = cache.try_order_owned(&order_id)?;
        verify_retained_cash_submission(journal, id, &order, cache, trader, client, account)?;
        anyhow::ensure!(
            cache.client_id(&order_id) == Some(&client)
                && order.trader_id() == trader
                && order.account_id() == Some(account)
                && order.client_order_id() == order_id
                && order.instrument_id() == intent.instrument(),
            "native retained order {order_id} has conflicting ownership"
        );

        if let Some((strategy, target)) = intent.reduction {
            anyhow::ensure!(
                order.is_reduce_only()
                    && order.strategy_id() == strategy
                    && order.order_side() == OrderSide::Sell
                    && cache.position_id(&order_id) == Some(&target)
                    && order.position_id().is_none_or(|id| id == target),
                "retained cash reduction {order_id} has conflicting position routing"
            );
        } else {
            // Earlier journal versions admitted reduce-only only on bracket exits.
            anyhow::ensure!(
                !order.is_reduce_only() || order.parent_order_id().is_some(),
                "missing retained position target for cash reduction {order_id}"
            );
        }
        snapshots.push((id, order));
    }

    for order in cache.orders(None, None, None, Some(&account), None) {
        let order_id = order.client_order_id();
        if ids.contains(&order_id) {
            continue;
        }
        let local_candidate = new_order == Some(order_id)
            && cache.client_id(&order_id) == Some(&client)
            && order.trader_id() == trader
            && matches!(
                order.status(),
                OrderStatus::Initialized | OrderStatus::Released
            )
            && order.venue_order_id().is_none()
            && order.filled_qty().is_zero();
        let local_terminal =
            order.is_closed() && order.venue_order_id().is_none() && order.filled_qty().is_zero();
        anyhow::ensure!(
            local_candidate || local_terminal,
            "native account order {order_id} lacks retained broker intent"
        );
    }
    Ok(snapshots)
}

/// Owned causal fragments captured on the core thread. Workers must never
/// borrow `CacheView`, nor assume a commission-free source order is unsettled.
#[derive(Debug, Default)]
pub(crate) struct RecoveryFeeEvidence {
    fragments: HashMap<(ClientOrderId, TradeId), Vec<OrderFilled>>,
}

impl RecoveryFeeEvidence {
    pub(crate) fn capture(
        cache: &Cache,
        account: AccountId,
        snapshots: &[(UUID4, OrderAny)],
    ) -> anyhow::Result<Self> {
        let mut result = Self::default();

        for (_, order) in snapshots {
            anyhow::ensure!(
                order.account_id() == Some(account),
                "foreign order in recovery evidence"
            );

            for event in order.events() {
                let OrderEventAny::Filled(fill) = event else {
                    continue;
                };

                if fill.commission.is_some() {
                    continue;
                }
                let native = cache
                    .account(&account)
                    .context("deferred recovery account missing")?;
                anyhow::ensure!(
                    matches!(&*native, AccountAny::Cash(_)) && !native.calculated_account_state(),
                    "deferred recovery requires reported-only native cash account"
                );
                anyhow::ensure!(
                    fill.account_id == account
                        && fill.client_order_id == order.client_order_id()
                        && fill.instrument_id == order.instrument_id(),
                    "foreign fill in recovery evidence"
                );
                let mut fragments = Vec::new();
                for position in
                    cache.positions(None, Some(&fill.instrument_id), None, Some(&account), None)
                {
                    fragments.extend(
                        position
                            .fill_fragments(fill.client_order_id, fill.trade_id)
                            .into_iter()
                            .cloned(),
                    );
                }
                anyhow::ensure!(
                    result
                        .fragments
                        .insert((fill.client_order_id, fill.trade_id), fragments)
                        .is_none(),
                    "duplicate original deferred execution"
                );
            }
        }
        Ok(result)
    }

    fn verify_fill(&self, actual: &OrderFilled, expected: &FillReport) -> anyhow::Result<()> {
        if actual.commission.is_some() {
            return match_fill(actual, expected);
        }
        let fragments = self
            .fragments
            .get(&(actual.client_order_id, actual.trade_id))
            .context("missing captured deferred position evidence")?;
        verify_deferred_position_fragments(actual, expected, fragments.iter())
    }

    fn inspect_fill(&self, actual: &OrderFilled, expected: &FillReport) -> anyhow::Result<bool> {
        if actual.commission.is_some() {
            match_fill(actual, expected)?;
            return Ok(true);
        }
        let fragments = self
            .fragments
            .get(&(actual.client_order_id, actual.trade_id))
            .context("missing captured deferred position evidence")?;
        inspect_deferred_position_fragments(actual, expected, fragments.iter())
    }

    /// Check the entire terminal prefix before publishing any final fact.
    /// The two flags describe lifecycle completeness and an outstanding fee
    /// independently: a closed order can legitimately need fee-only recovery.
    pub(crate) fn preflight_terminal_report(
        &self,
        order: &OrderAny,
        trader: TraderId,
        report: &OrderStatusReport,
        fills: &[FillReport],
    ) -> anyhow::Result<(bool, bool)> {
        anyhow::ensure!(
            report.order_status.is_closed(),
            "terminal recovery report required"
        );
        let pending = std::cell::Cell::new(false);
        let complete =
            verify_report_prefix_with(order, trader, report, fills, |actual, expected| {
                if !self.inspect_fill(actual, expected)? {
                    pending.set(true);
                }
                Ok(())
            })?;
        Ok((complete, pending.get()))
    }

    pub(crate) fn verify_order_applied(
        &self,
        journal: &OrderJournal,
        account: AccountId,
        trader: TraderId,
        id: UUID4,
        order: &OrderAny,
    ) -> anyhow::Result<()> {
        verify_order_applied_with(journal, account, trader, id, order, |actual, expected| {
            self.verify_fill(actual, expected)
        })
    }

    pub(crate) fn verify_active_snapshots(
        &self,
        owner: &crate::execution::SandboxOrderClient,
        account_id: AccountId,
        trader: TraderId,
        snapshots: &[(UUID4, OrderAny)],
        verified: &[crate::provider::VerifiedInstrument],
        updates: &[(UUID4, UUID4)],
    ) -> anyhow::Result<()> {
        let journal = owner.journal();
        let mut ids: HashSet<_> = journal.requests().into_iter().collect();
        let mut working = HashMap::new();
        journal.verify_private_recovery_inventory()?;

        for &(id, ref order) in snapshots {
            anyhow::ensure!(ids.remove(&id), "unknown or duplicate retained order");
            let intent = journal
                .order(id)
                .context("missing retained recovery intent")?;
            let obs = journal
                .latest(id)
                .context("missing retained recovery observation")?;
            let order_id = intent.client_order_id();

            if obs.status.is_terminal() {
                self.verify_order_applied(journal, account_id, trader, id, order)?;
            } else {
                if let Some((peer, native)) = working.insert(intent.instrument(), (intent, order)) {
                    journal.verify_cash_peer(peer, intent)?;
                    anyhow::ensure!(
                        order.strategy_id() == native.strategy_id()
                            && retained_day_limit(journal, peer.request_id(), native)
                            && retained_day_limit(journal, id, order)
                            && !native.is_reduce_only()
                            && !order.is_reduce_only(),
                        "working cash orders must be independent limits from the same strategy"
                    );
                }
                let report = order_report(account_id, intent, obs)?;
                let instrument = verified
                    .iter()
                    .find(|v| intent.matches_listing(v))
                    .context("unverified active native instrument")?;
                let facts = owner.retained_execution_facts(id, instrument)?;
                anyhow::ensure!(
                    verify_active_fact_prefix(order, trader, &report, &facts)?
                        || updates.iter().any(|&(target, command)| {
                            id == target
                                && order.is_pending_update()
                                && order.has_pending_command(OrderStatus::PendingUpdate, command)
                                && !order.has_pending_cancel_command()
                                && order.venue_order_id() == Some(report.venue_order_id)
                                && report.filled_qty.is_zero()
                        }),
                    "active broker order {order_id} is not fully reflected in native cache"
                );
            }
        }
        anyhow::ensure!(ids.is_empty(), "missing native order snapshot");
        Ok(())
    }

    /// Return whether a manual account query must reconcile an encumbered wallet.
    pub(crate) fn verify_cash_query(
        &self,
        owner: &crate::execution::SandboxOrderClient,
        account: AccountId,
        trader: TraderId,
        snapshots: &[(UUID4, OrderAny)],
        verified: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<bool> {
        let journal = owner.journal();
        anyhow::ensure!(
            journal.unconfirmed_replacement().is_none(),
            "replacement outcome unresolved"
        );

        if journal.pending().is_empty() {
            self.verify_applied(journal, account, trader, snapshots)?;
            Ok(false)
        } else {
            self.verify_active_snapshots(owner, account, trader, snapshots, verified, &[])?;
            Ok(true)
        }
    }

    pub(crate) fn working_limits(
        &self,
        owner: &crate::execution::SandboxOrderClient,
        account: AccountId,
        trader: TraderId,
        snapshots: &[(UUID4, OrderAny)],
        verified: &[crate::provider::VerifiedInstrument],
        action: WorkingAction<'_>,
    ) -> anyhow::Result<HashSet<String>> {
        let journal = owner.journal();
        let pending = journal.pending();
        let updates: &[(UUID4, UUID4)] = match action {
            WorkingAction::Submit {
                instrument,
                strategy,
                side,
            } => {
                if pending.is_empty() {
                    self.verify_applied(journal, account, trader, snapshots)?;
                    return Ok(HashSet::new());
                }

                for (id, order) in snapshots {
                    if pending.contains(id) && order.instrument_id() == instrument {
                        anyhow::ensure!(
                            journal.rest_spot_baseline().is_some()
                                && order.strategy_id() == strategy
                                && order.order_side() == side,
                            "working order conflicts with the submitting strategy or side"
                        );
                    }
                }
                &[]
            }
            WorkingAction::Replace(changes) => {
                let mut targets = HashSet::new();
                let mut requests = HashSet::new();
                anyhow::ensure!(
                    !changes.is_empty()
                        && changes
                            .iter()
                            .all(|&(target, command)| pending.contains(&target)
                                && targets.insert(target)
                                && requests.insert(command)
                                && journal.proves_not_dispatched(command)),
                    "duplicate, dispatched or inactive replacement"
                );
                changes
            }
        };
        // Leave room for the durable successor while its outcome is unknown.
        anyhow::ensure!(
            pending.len() < crate::automatic_recovery::MAX_PENDING_ORDERS,
            "concurrent cash admission unavailable"
        );
        journal.verify_working_limits(&pending)?;
        owner.verify_working_scope(
            &pending,
            snapshots,
            match action {
                WorkingAction::Submit { instrument, .. } => Some(instrument),
                WorkingAction::Replace(_) => None,
            },
        )?;
        self.verify_active_snapshots(owner, account, trader, snapshots, verified, updates)?;
        let working: HashSet<_> = pending.into_iter().collect();
        anyhow::ensure!(
            snapshots.iter().all(|(id, order)| !working.contains(id)
                || retained_day_limit(journal, *id, order)
                    && !order.has_pending_cancel_command()
                    && !order.has_pending_quantity_upsizes()
                    && (!order.has_pending_update_command()
                        || updates.iter().any(|&(target, command)| target == *id
                            && order.has_pending_command(OrderStatus::PendingUpdate, command)))),
            "linked orders or unresolved commands block concurrent admission"
        );
        Ok(working.into_iter().map(|id| id.to_string()).collect())
    }

    pub(crate) fn verify_applied(
        &self,
        journal: &OrderJournal,
        account: AccountId,
        trader: TraderId,
        snapshots: &[(UUID4, OrderAny)],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            journal.requests().len() == snapshots.len(),
            "retained order inventory changed"
        );
        journal.verify_private_inventory()?;
        let mut seen = HashSet::with_capacity(snapshots.len());
        for (id, order) in snapshots {
            anyhow::ensure!(seen.insert(*id), "duplicate native order snapshot");
            self.verify_order_applied(journal, account, trader, *id, order)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum WorkingAction<'a> {
    Submit {
        instrument: InstrumentId,
        strategy: StrategyId,
        side: OrderSide,
    },
    Replace(&'a [(UUID4, UUID4)]),
}

pub(crate) fn retained_day_limit(journal: &OrderJournal, request: UUID4, order: &OrderAny) -> bool {
    // Replacements change the active broker request. Only the original
    // submission carries the list ID and the native initialization event.
    let Ok(intent) = journal.submission_intent(request) else {
        return false;
    };

    match intent.list_submission() {
        Some((list, _)) => {
            independent_day_limit(order)
                && order.order_list_id() == Some(list)
                && journal.request_for_client(order.client_order_id()) == Some(request)
                && journal.order(request).is_some_and(|active| {
                    active
                        .native_units(active.lots())
                        .is_ok_and(|units| order.quantity().as_decimal() == units.into())
                })
                && intent
                    .retained_event(order)
                    .is_ok_and(|event| event.is_some())
        }
        None => standalone_day_limit(order),
    }
}

pub(crate) fn standalone_day_limit(order: &OrderAny) -> bool {
    order.order_list_id().is_none() && independent_day_limit(order)
}

pub(crate) fn independent_day_limit(order: &OrderAny) -> bool {
    order.order_type() == OrderType::Limit
        && order.time_in_force() == TimeInForce::Day
        && order.contingency_type().is_none()
        && order.parent_order_id().is_none()
        && order.linked_order_ids().is_none()
        && order.emulation_trigger().is_none()
}

pub(crate) fn verify_order_report_identity(
    order: &OrderAny,
    trader: TraderId,
    report: &OrderStatusReport,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        order.account_id() == Some(report.account_id)
            && order.trader_id() == trader
            && Some(order.client_order_id()) == report.client_order_id
            && order.instrument_id() == report.instrument_id
            && order
                .venue_order_id()
                .is_none_or(|id| id == report.venue_order_id)
            && Some(order.order_side()) == report.order_side
            && order.order_type() == report.order_type
            && order.time_in_force() == report.time_in_force
            && order.quantity() == report.quantity
            && order.price() == report.price
            && order.filled_qty() <= report.filled_qty,
        "native order identity or quantity conflicts with broker state"
    );
    Ok(())
}

pub(crate) fn broker_fact_prefix<'a>(
    report: &OrderStatusReport,
    facts: &'a [ExecutionFillFact],
) -> anyhow::Result<HashMap<TradeId, &'a ExecutionFillFact>> {
    let mut by_id = HashMap::with_capacity(facts.len());
    let mut observed = rust_decimal::Decimal::ZERO;

    for fact in facts {
        fact.validate()?;
        anyhow::ensure!(
            fact.account_id == report.account_id
                && fact.instrument_id == report.instrument_id
                && fact.venue_order_id == report.venue_order_id
                && fact.client_order_id == report.client_order_id
                && Some(fact.order_side) == report.order_side,
            "execution fact outside active order scope"
        );
        anyhow::ensure!(
            by_id.insert(fact.trade_id, fact).is_none(),
            "duplicate active execution fact"
        );
        observed = observed
            .checked_add(fact.last_qty.as_decimal())
            .context("broker fill quantity overflow")?;
    }
    anyhow::ensure!(
        observed == report.filled_qty.as_decimal(),
        "active broker execution prefix incomplete"
    );
    Ok(by_id)
}

// Validate an active native order against a complete broker execution prefix.
// Missing final fees remain unknown; a local fill must not invent a fee.
pub(crate) fn verify_active_fact_prefix(
    order: &OrderAny,
    trader: TraderId,
    report: &OrderStatusReport,
    facts: &[ExecutionFillFact],
) -> anyhow::Result<bool> {
    anyhow::ensure!(
        report.order_status.is_open(),
        "active recovery requires an open broker order"
    );
    let applied = verify_unsettled_fact_prefix(order, trader, report, facts)?;
    Ok(applied && order.status() == report.order_status)
}

// A canceled remainder can be confirmed before the last trade's fee.
// Verify economic progress separately from the native lifecycle status.
pub(crate) fn verify_unsettled_fact_prefix(
    order: &OrderAny,
    trader: TraderId,
    report: &OrderStatusReport,
    facts: &[ExecutionFillFact],
) -> anyhow::Result<bool> {
    verify_order_report_identity(order, trader, report)?;
    anyhow::ensure!(
        !order.is_closed(),
        "closed native order conflicts with active broker order"
    );
    let mut by_id = broker_fact_prefix(report, facts)?;
    let mut applied = rust_decimal::Decimal::ZERO;

    for event in order.events() {
        match event {
            OrderEventAny::Filled(actual) => {
                let expected = by_id
                    .remove(&actual.trade_id)
                    .context("unexpected or duplicate native active trade")?;
                verify_active_fill(actual, expected)?;
                applied = applied
                    .checked_add(actual.last_qty.as_decimal())
                    .context("native fill quantity overflow")?;
            }
            OrderEventAny::FillVoided(_) => {
                anyhow::bail!("native fill correction requires explicit recovery")
            }
            _ => {}
        }
    }
    anyhow::ensure!(
        applied == order.filled_qty().as_decimal(),
        "native active fill event total differs from order"
    );
    Ok(by_id.is_empty()
        && order.filled_qty() == report.filled_qty
        && order.venue_order_id() == Some(report.venue_order_id))
}

pub(crate) fn verify_active_fill(
    actual: &OrderFilled,
    expected: &ExecutionFillFact,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        actual.account_id == expected.account_id
            && actual.instrument_id == expected.instrument_id
            && Some(actual.client_order_id) == expected.client_order_id
            && actual.venue_order_id == expected.venue_order_id
            && actual.trade_id == expected.trade_id
            && actual.order_side == expected.order_side
            && actual.last_qty == expected.last_qty
            && actual.last_px == expected.last_px
            && actual.ts_event == expected.ts_event,
        "native active fill differs from retained execution"
    );

    match expected.commission {
        FillCommission::Unknown | FillCommission::Provisional(_) => {
            anyhow::ensure!(
                actual.commission.is_none(),
                "native active fill contains an unverified final fee"
            );
        }
        FillCommission::Final(fee) => {
            anyhow::ensure!(
                actual.commission == Some(fee),
                "native active fill final fee differs"
            );
        }
    }
    Ok(())
}

// A locally observed order may be missing a suffix of genuine fills, but
// must never contain a changed or duplicate fill.
pub(crate) fn verify_report_prefix_with(
    order: &OrderAny,
    trader: TraderId,
    report: &OrderStatusReport,
    fills: &[FillReport],
    verify: impl Fn(&OrderFilled, &FillReport) -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    verify_order_report_identity(order, trader, report)?;
    let mut by_id = HashMap::with_capacity(fills.len());
    let mut reported = rust_decimal::Decimal::ZERO;

    for fill in fills {
        anyhow::ensure!(
            fill.account_id == report.account_id
                && fill.instrument_id == report.instrument_id
                && fill.client_order_id == report.client_order_id
                && fill.venue_order_id == report.venue_order_id
                && Some(fill.order_side) == report.order_side
                && fill.last_qty.non_zero(),
            "expected trade outside recovered order scope"
        );
        anyhow::ensure!(
            by_id.insert(fill.trade_id, fill).is_none(),
            "duplicate expected trade"
        );
        reported = reported
            .checked_add(fill.last_qty.as_decimal())
            .context("broker fill quantity overflow")?;
    }
    anyhow::ensure!(
        reported == report.filled_qty.as_decimal(),
        "broker execution prefix incomplete"
    );
    let mut applied = rust_decimal::Decimal::ZERO;

    for event in order.events() {
        match event {
            OrderEventAny::Filled(actual) => {
                let expected = by_id
                    .remove(&actual.trade_id)
                    .context("unexpected or duplicate native trade")?;
                verify(actual, expected)?;
                applied = applied
                    .checked_add(actual.last_qty.as_decimal())
                    .context("native fill quantity overflow")?;
            }
            OrderEventAny::FillVoided(_) => {
                anyhow::bail!("native fill correction requires explicit recovery")
            }
            _ => {}
        }
    }
    anyhow::ensure!(
        applied == order.filled_qty().as_decimal(),
        "native fill event total differs from order"
    );
    // Native OrderRejected does not carry a venue order ID. Do not invent
    // an acceptance solely to satisfy the broker's rejected-order alias.
    let venue_matches = order.venue_order_id() == Some(report.venue_order_id)
        || (report.order_status == OrderStatus::Rejected
            && report.filled_qty.is_zero()
            && fills.is_empty()
            && order.venue_order_id().is_none());
    let complete = by_id.is_empty()
        && order.filled_qty() == report.filled_qty
        && order.status() == report.order_status
        && venue_matches;
    anyhow::ensure!(
        !order.is_closed() || complete,
        "closed native order conflicts with broker state"
    );
    Ok(complete)
}

// Recovery must carry position evidence for any originally unknown fee.
fn verify_order_applied_with_cache(
    journal: &OrderJournal,
    cache: &Cache,
    account: AccountId,
    trader: TraderId,
    id: UUID4,
    order: &OrderAny,
) -> anyhow::Result<()> {
    verify_order_applied_with(journal, account, trader, id, order, |actual, expected| {
        match_fill_with_cache(cache, actual, expected)
    })
}

fn verify_order_applied_with(
    journal: &OrderJournal,
    account: AccountId,
    trader: TraderId,
    id: UUID4,
    order: &OrderAny,
    verify: impl Fn(&OrderFilled, &FillReport) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let intent = journal
        .order(id)
        .context("native snapshot lacks retained intent")?;
    let obs = journal.latest(id).context("unknown submission outcome")?;
    anyhow::ensure!(
        obs.status.is_terminal(),
        "active retained order requires active recovery"
    );
    let report = order_report(account, intent, obs)?;
    let expected = if obs.lots_executed == 0 {
        Vec::new()
    } else {
        let matched = journal
            .matched_costs(id)
            .context("actual costs not retained")?;
        fill_reports(account, intent, obs, matched)?
    };
    anyhow::ensure!(
        verify_report_prefix_with(order, trader, &report, &expected, verify)?,
        "confirmed broker state has not been applied to native order and position"
    );
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use nautilus_model::{
        enums::LiquiditySide,
        identifiers::{ClientOrderId, InstrumentId, OrderListId, StrategyId, VenueOrderId},
        types::{Currency, Price},
    };

    use super::*;

    #[rstest::rstest]
    #[case::explicit(Some("TBANK"), true, true)]
    #[case::removed_instrument(Some("TBANK"), false, true)]
    #[case::overlapping_scope(Some("OTHER"), true, false)]
    #[case::unclaimed(None, true, true)]
    #[case::unrelated(None, false, false)]
    fn interrupted_release_uses_client_routing_before_account_assignment(
        #[case] route: Option<&str>,
        #[case] in_scope: bool,
        #[case] blocked: bool,
    ) {
        use nautilus_model::{
            events::OrderReleased,
            orders::{builder::OrderTestBuilder, stubs::TestOrderEventStubs},
        };

        let client = ClientId::from("TBANK");
        let trader = TraderId::from("TRADER-001");
        let instrument = InstrumentId::from("SBER-TQBR.MOEX");
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(trader)
            .instrument_id(instrument)
            .side(OrderSide::Buy)
            .price(Price::from("100.25"))
            .quantity(Quantity::from(20))
            .build();
        let id = order.client_order_id();
        let mut cache = Cache::default();
        cache
            .add_order(order.clone(), None, route.map(ClientId::from), false)
            .unwrap();
        let capture = |cache: &Cache| {
            InterruptedReleases::capture(cache, client, trader, |i| in_scope && i == instrument)
        };
        let account = AccountId::from("TBANK-account");
        let initial = capture(&cache);
        initial.require_clear(&cache, account).unwrap();
        cache
            .update_order(&OrderEventAny::Released(OrderReleased::new(
                trader,
                order.strategy_id(),
                instrument,
                id,
                Price::from("100.00"),
                UUID4::new(),
                2.into(),
                2.into(),
                None,
            )))
            .unwrap();
        cache.build_index();
        let released = cache.order_owned(&id).unwrap();
        assert_eq!(released.account_id(), None);
        // A release from this running generation must still pass to the client.
        initial.require_clear(&cache, account).unwrap();
        let recovered = capture(&cache);
        assert_eq!(recovered.require_clear(&cache, account).is_err(), blocked);
        InterruptedReleases::capture(&cache, client, TraderId::from("OTHER-001"), |_| true)
            .require_clear(&cache, account)
            .unwrap();
        cache
            .update_order(&TestOrderEventStubs::submitted(&released, account))
            .unwrap();
        assert_eq!(recovered.require_clear(&cache, account).is_err(), blocked);
        capture(&cache).require_clear(&cache, account).unwrap();
    }

    #[rstest::rstest]
    fn retained_scope_rejects_unjournaled_and_foreign_native_orders() {
        use nautilus_model::orders::{builder::OrderTestBuilder, stubs::TestOrderEventStubs};
        let intent = crate::orders::tests::prepared();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scope.jsonl");
        let mut journal = OrderJournal::create(&path, intent.account()).unwrap();
        let trader = TraderId::from("TRADER-001");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let client = ClientId::from("TBANK");
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(trader)
            .instrument_id(intent.instrument())
            .client_order_id(intent.client_order_id())
            .side(OrderSide::Buy)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .build();
        order
            .apply(TestOrderEventStubs::submitted(&order, account))
            .unwrap();
        let mut cache = Cache::default();
        cache
            .add_order(order.clone(), None, Some(client), false)
            .unwrap();

        // A submitted native order cannot be excluded as a new local command.
        assert!(capture_retained_orders(&journal, &cache, account, trader, client, None).is_err());
        assert!(
            capture_retained_orders(
                &journal,
                &cache,
                account,
                trader,
                client,
                Some(intent.client_order_id())
            )
            .is_err()
        );
        journal.admit_submit(intent.clone()).unwrap();
        assert!(
            capture_retained_orders(
                &journal,
                &cache,
                account,
                trader,
                ClientId::from("OTHER"),
                None
            )
            .is_err()
        );
        assert!(
            capture_retained_orders(
                &journal,
                &cache,
                account,
                trader,
                client,
                Some(intent.client_order_id())
            )
            .is_err()
        );
        assert!(
            capture_retained_orders(&journal, &Cache::default(), account, trader, client, None)
                .is_err()
        );
        let snapshots =
            capture_retained_orders(&journal, &cache, account, trader, client, None).unwrap();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].0, intent.request_id());
        assert_eq!(snapshots[0].1.client_order_id(), intent.client_order_id());
        assert!(
            capture_retained_orders(
                &journal,
                &cache,
                account,
                TraderId::from("OTHER-001"),
                client,
                None
            )
            .is_err()
        );
        assert!(
            capture_retained_orders(
                &journal,
                &cache,
                AccountId::from("TBANK_SANDBOX-other"),
                trader,
                client,
                None
            )
            .is_err()
        );

        // A matching client-order ID alone must not admit another instrument.
        let mut wrong_order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(trader)
            .instrument_id(InstrumentId::from("OTHER.MOEX"))
            .client_order_id(intent.client_order_id())
            .side(OrderSide::Buy)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .build();
        wrong_order
            .apply(TestOrderEventStubs::submitted(&wrong_order, account))
            .unwrap();
        let mut wrong_cache = Cache::default();
        wrong_cache
            .add_order(wrong_order, None, Some(client), false)
            .unwrap();
        assert!(
            capture_retained_orders(&journal, &wrong_cache, account, trader, client, None).is_err()
        );
    }

    #[rstest::rstest]
    fn cash_refresh_never_mixes_authority_or_reapplies_unchanged_cash() {
        let rub: Currency = "RUB".parse().unwrap();
        let make_balance = |amount: &str| {
            let money = Money::from_decimal_exact(amount.parse().unwrap(), rub).unwrap();
            AccountBalance::new_checked(money, Money::zero(rub), money).unwrap()
        };
        let initial = make_balance("100");
        let state = AccountState::new(
            AccountId::from("TBANK_SANDBOX-1"),
            AccountType::Cash,
            vec![initial],
            vec![],
            true,
            UUID4::new(),
            10_u64.into(),
            10_u64.into(),
            Some(rub),
        );
        let mut account = AccountAny::from(state);
        assert!(
            cash_refresh_event(&account, initial, 11_u64.into())
                .unwrap()
                .is_none()
        );
        assert!(cash_refresh_event(&account, make_balance("90"), 9_u64.into()).is_err());
        let event = cash_refresh_event(&account, make_balance("90"), 11_u64.into())
            .unwrap()
            .unwrap();
        assert_eq!(event.balances, vec![make_balance("90")]);
        assert!(event.is_reported);
        assert!(event.info.is_none());
        let checkpoint = reported_cash_event(&account, make_balance("100"), 11_u64.into(), true)
            .unwrap()
            .unwrap();
        assert!(checkpoint.is_reported);
        assert_eq!(checkpoint.balances, vec![make_balance("100")]);
        assert_eq!(
            checkpoint
                .info
                .unwrap()
                .get_bool("tbank_cash_history_verified"),
            Some(true)
        );
        account.set_calculate_account_state(true);
        assert!(cash_refresh_event(&account, make_balance("90"), 11_u64.into()).is_err());
    }

    #[rstest::rstest]
    fn aggregate_reservation_is_checked_without_attribution() {
        let a = UUID4::new();
        let b = UUID4::new();
        let buys = [(a, 100), (b, 51)];
        assert_eq!(verify_aggregate_buy_reservation(&buys, 151).unwrap(), 151);
        assert_eq!(verify_aggregate_buy_reservation(&buys, 154).unwrap(), 151);
        assert!(verify_aggregate_buy_reservation(&buys, 150).is_err());
        assert!(verify_aggregate_buy_reservation(&[(a, 100), (a, 51)], 151).is_err());
        assert!(verify_aggregate_buy_reservation(&[(a, i128::MAX), (b, 1)], i128::MAX).is_err());
        assert!(verify_aggregate_buy_reservation(&[(a, 100), (b, -1)], 100).is_err());
    }

    pub(crate) struct WorkingPair {
        pub cache: Cache,
        pub snapshots: Vec<(UUID4, OrderAny)>,
        pub instruments: [crate::provider::VerifiedInstrument; 2],
    }

    pub(crate) fn working_account(production: bool) -> AccountId {
        if production {
            AccountId::from("TBANK_PRODUCTION-account")
        } else {
            AccountId::from("TBANK_SANDBOX-account")
        }
    }

    pub(crate) fn working_journal(path: &std::path::Path, production: bool) -> OrderJournal {
        let first = InstrumentId::from("TEST.MOEX");
        let mut journal =
            OrderJournal::create_scoped(path, "account", production.then_some(first)).unwrap();

        if production {
            retain_cash_baseline(&mut journal);
            journal
                .extend_production_scope(&HashSet::from([
                    first,
                    InstrumentId::from("SECOND.MOEX"),
                    InstrumentId::from("NEXT.MOEX"),
                ]))
                .unwrap();
        }
        journal
    }

    pub(crate) fn reopen_working(
        path: &std::path::Path,
        production: bool,
        strategy_id: StrategyId,
        capacity: usize,
    ) -> crate::execution::SandboxOrderClient {
        reopen_with_limits(path, production, strategy_id, capacity, 1, 20)
    }

    pub(crate) fn reopen_with_limits(
        path: &std::path::Path,
        production: bool,
        strategy_id: StrategyId,
        capacity: usize,
        per_instrument: usize,
        max_position_units: i64,
    ) -> crate::execution::SandboxOrderClient {
        use crate::{
            execution::SandboxOrderClient,
            production_risk::{
                CashExposureLimits, CashPositionLimits, ProductionAdmissionRisk, ProductionCashRisk,
            },
        };
        let token = "test-token".to_owned().into();

        if !production {
            return SandboxOrderClient::reopen(path, "account", token, 1).unwrap();
        }
        let profile = ProductionCashRisk {
            broker_account: "account".into(),
            strategy_id,
            day_start_secs: 21 * 3600,
            opening_equity_rub_nanos: 5_000_000_000_000,
            max_daily_loss_rub_nanos: 5_000_000_000,
            limits: ["TEST.MOEX", "SECOND.MOEX", "NEXT.MOEX"]
                .into_iter()
                .map(|symbol| {
                    (
                        InstrumentId::from(symbol),
                        CashPositionLimits {
                            max_order_units: 20,
                            max_position_units,
                        },
                    )
                })
                .collect(),
        };
        let risk = ProductionAdmissionRisk {
            max_order_value_rub_nanos: None,
            allow_order_lists: false,
            allow_mixed_cash_lists: false,
            allow_immediate_limits: false,
            profile,
            exposure: Some(CashExposureLimits {
                max_purchase_rub_nanos: 2_010_000_000_000,
                max_gross_exposure_rub_nanos: 4_010_000_000_000,
            }),
            max_working_orders: capacity,
            max_working_orders_per_instrument: per_instrument,
        };
        SandboxOrderClient::reopen_production(
            path,
            "account",
            token,
            1,
            InstrumentId::from("TEST.MOEX"),
            Some(risk),
        )
        .unwrap()
    }

    pub(crate) fn working_pair(journal: &mut OrderJournal, acknowledged: bool) -> WorkingPair {
        working_pair_on(journal, acknowledged, false)
    }

    pub(crate) fn working_pair_on(
        journal: &mut OrderJournal,
        acknowledged: bool,
        same: bool,
    ) -> WorkingPair {
        working_pair_for(
            journal,
            acknowledged,
            same,
            crate::provider::InstrumentFamily::Share,
        )
    }

    pub(crate) fn working_pair_for(
        journal: &mut OrderJournal,
        acknowledged: bool,
        same: bool,
        family: crate::provider::InstrumentFamily,
    ) -> WorkingPair {
        use nautilus_model::orders::{builder::OrderTestBuilder, stubs::TestOrderEventStubs};
        use rust_decimal::Decimal;

        use crate::orders::{
            BrokerOrderObservation, BrokerOrderStatus, OrderInstruction, PreparedOrder,
            tests::{fixture, prepared_for},
        };

        let account = working_account(journal.production_instrument().is_some());
        let trader = TraderId::from("TRADER-001");
        let (mut first, _) = fixture();
        first.manifest.family = family;
        let (mut second, mut terms) = fixture();
        second.manifest.family = family;

        if !same {
            terms.instrument = "SECOND.MOEX".parse().unwrap();
            second.manifest.mapping.instrument = terms.instrument;
            second.manifest.mapping.uid = "second-uid".into();
            second.manifest.position_uid = "second-pos".into();
            second.manifest.ticker = "SECOND".into();
        }
        let other = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("second"),
            &second,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(10025, 2)),
            11_u64.into(),
            5,
        )
        .unwrap();
        let mut snapshots = Vec::new();
        let mut cache = Cache::default();
        let client = ClientId::from("TBANK");

        for (index, intent) in [prepared_for(family), other].into_iter().enumerate() {
            let id = intent.request_id();
            let venue = format!("V{index}");
            let mut native = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(trader)
                .instrument_id(intent.instrument())
                .client_order_id(intent.client_order_id())
                .time_in_force(TimeInForce::Day)
                .side(OrderSide::Buy)
                .quantity(Quantity::from(20))
                .price(Price::from("100.25"))
                .build();
            native
                .apply(TestOrderEventStubs::submitted(&native, account))
                .unwrap();

            if same && index == 1 && journal.production_instrument().is_some() {
                assert!(journal.admit_submit(intent.clone()).is_err());
                journal.admit_production_peer(intent).unwrap();
            } else {
                journal.admit_submit(intent).unwrap();
            }

            if index == 0 || acknowledged {
                journal
                    .observe(BrokerOrderObservation {
                        request_id: id,
                        venue_order_id: venue.clone(),
                        status: BrokerOrderStatus::New,
                        lots_requested: 2,
                        lots_executed: 0,
                        actual_commission: None,
                        stages: vec![],
                        observed_at: 13.into(),
                        order_date: Some(12.into()),
                    })
                    .unwrap();
                native
                    .apply(TestOrderEventStubs::accepted(
                        &native,
                        account,
                        VenueOrderId::from(venue.as_str()),
                    ))
                    .unwrap();
            }
            cache
                .add_order(native.clone(), None, Some(client), false)
                .unwrap();
            snapshots.push((id, native));
        }

        WorkingPair {
            cache,
            snapshots,
            instruments: [first, second],
        }
    }

    pub(crate) fn retain_cash_baseline(journal: &mut OrderJournal) {
        journal
            .retain_rest_spot_baseline(crate::history_recovery::ReconciledSpotHistory {
                contract_postings: None,
                bond_principal: vec![],
                bond_coupons: vec![],
                dividends: vec![],
                transfers: Some(vec![]),
                account: "account".into(),
                opened_at: 1.into(),
                as_of: 10.into(),
                cash_nanos: 5_000_000_000_000,
                positions: HashMap::new(),
                executions: vec![],
                orders: HashMap::new(),
            })
            .unwrap();
    }

    #[rstest::rstest]
    fn same_security_cash_limits_restore_only_for_one_side_and_owner(
        #[values((false, false), (false, true), (true, true))] scope: (bool, bool),
        #[values(false, true)] acknowledged: bool,
    ) {
        let (production, baseline) = scope;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        let account = working_account(production);
        let mut journal = working_journal(&path, production);
        if baseline && !production {
            retain_cash_baseline(&mut journal);
        }
        let pair = working_pair_on(&mut journal, acknowledged, true);
        let first = &pair.snapshots[0].1;
        let strategy = first.strategy_id();
        drop(journal);
        let owner = reopen_with_limits(&path, production, strategy, 3, 3, 60);
        let evidence = RecoveryFeeEvidence::capture(&pair.cache, account, &pair.snapshots).unwrap();
        let check = |strategy, side| {
            evidence.working_limits(
                &owner,
                account,
                first.trader_id(),
                &pair.snapshots,
                &pair.instruments[..1],
                WorkingAction::Submit {
                    instrument: first.instrument_id(),
                    strategy,
                    side,
                },
            )
        };
        assert!(check(strategy, OrderSide::Sell).is_err());
        assert!(check(StrategyId::from("OTHER-001"), OrderSide::Buy).is_err());
        let result = check(strategy, OrderSide::Buy);
        if baseline && acknowledged {
            assert_eq!(result.unwrap().len(), 2);
            assert_eq!(owner.journal().active_execution_venues().unwrap().len(), 2);

            for index in 0..2 {
                let mut linked = pair.snapshots.clone();
                linked[index]
                    .1
                    .set_order_list_id(OrderListId::from("GROUP"));
                assert!(
                    evidence
                        .verify_active_snapshots(
                            &owner,
                            account,
                            first.trader_id(),
                            &linked,
                            &pair.instruments[..1],
                            &[]
                        )
                        .is_err()
                );
            }
        } else {
            assert!(result.is_err());
        }
    }

    #[rstest::rstest]
    #[case::confirmed(true, false)]
    #[case::lost_ack(false, false)]
    #[case::pending_cancel(true, true)]
    fn working_limits_require_all_native_acceptances_after_restart(
        #[values(false, true)] production: bool,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
        #[case] acknowledged: bool,
        #[case] cancel: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("working.jsonl");
        let account = working_account(production);
        let trader = TraderId::from("TRADER-001");
        let mut journal = working_journal(&path, production);
        let client = ClientId::from("TBANK");
        let WorkingPair {
            cache,
            snapshots,
            instruments,
        } = working_pair(&mut journal, acknowledged);

        if cancel {
            journal
                .admit_cancel(UUID4::new(), snapshots[0].0, 20.into())
                .unwrap();
        }
        drop(journal);
        let owner = reopen_working(&path, production, snapshots[0].1.strategy_id(), 3);
        let evidence = RecoveryFeeEvidence::capture(&cache, account, &snapshots).unwrap();
        let check = |orders: &[(UUID4, OrderAny)], next| {
            evidence.working_limits(
                &owner,
                account,
                trader,
                orders,
                &instruments,
                WorkingAction::Submit {
                    instrument: next,
                    strategy: snapshots[0].1.strategy_id(),
                    side,
                },
            )
        };
        let next = "NEXT.MOEX".parse().unwrap();
        assert!(check(&snapshots[..1], next).is_err());
        assert!(check(&snapshots, snapshots[0].1.instrument_id()).is_err());
        assert!(check(&[snapshots[0].clone(), snapshots[0].clone()], next).is_err());
        let result = check(&snapshots, next);

        let query = |orders: &[(UUID4, OrderAny)]| {
            evidence.verify_cash_query(&owner, account, trader, orders, &instruments)
        };
        assert!(query(&snapshots[..1]).is_err());

        if !acknowledged {
            assert!(query(&snapshots).is_err());
        }

        if acknowledged && !cancel {
            assert!(query(&snapshots).unwrap());
            assert_eq!(
                result.unwrap(),
                snapshots.iter().map(|(id, _)| id.to_string()).collect()
            );
            let retained =
                capture_retained_orders(owner.journal(), &cache, account, trader, client, None)
                    .unwrap();
            assert_eq!(check(&retained, next).unwrap().len(), 2);
            let balance = AccountBalance::new(
                Money::from("5000 RUB"),
                Money::from("4010 RUB"),
                Money::from("990 RUB"),
            );
            let cut = crate::automatic_recovery::CashCut::capture(owner.journal(), balance);
            assert!(cut.current(owner.journal(), &balance));
            let stale = AccountBalance::new(
                Money::from("5000 RUB"),
                Money::from("2005 RUB"),
                Money::from("2995 RUB"),
            );
            assert!(!cut.current(owner.journal(), &stale));
            assert_eq!(owner.journal().active_execution_venues().unwrap().len(), 2);
        } else {
            assert!(result.is_err());
        }
    }

    #[rstest::rstest]
    fn buy_reservation_preserves_unexplained_cash_and_rejects_ambiguous_allocation() {
        let id = UUID4::new();
        assert_eq!(verify_buy_reservation(&[], 0).unwrap(), None);
        assert!(verify_buy_reservation(&[], 1).is_err());
        assert!(verify_buy_reservation(&[(id, 100)], 99).is_err());
        let evidence = verify_buy_reservation(&[(id, 100)], 105).unwrap().unwrap();
        assert_eq!(evidence.request_id, id);
        assert_eq!(evidence.observed_blocked_nanos, 105);
        assert_eq!(evidence.remaining_limit_notional_nanos, 100);
        assert_eq!(evidence.unexplained_nanos, 5);
        assert!(verify_buy_reservation(&[(id, 100), (UUID4::new(), 50)], 150).is_err());
        assert!(verify_buy_reservation(&[(id, i128::MAX), (UUID4::new(), 1)], i128::MAX).is_err());
        assert!(verify_buy_reservation(&[(id, 100), (id, 50)], 150).is_err());
    }

    #[rstest::rstest]
    fn recovery_cash_cut_rejects_mismatch_and_changed_account_revision() {
        let currency: Currency = "RUB".parse().unwrap();
        let balance = |amount: &str| {
            let money = Money::from_decimal_exact(amount.parse().unwrap(), currency).unwrap();
            AccountBalance::new_checked(money, Money::zero(currency), money).unwrap()
        };
        let event_id = UUID4::new();
        let before = NativeRecoveryInventory {
            cash: balance("100"),
            account_event_id: event_id,
            positions: HashMap::new(),
        };
        let mut after = NativeRecoveryInventory {
            cash: balance("100"),
            account_event_id: event_id,
            positions: HashMap::new(),
        };
        assert!(verify_native_cash_cut(&before, &after, &balance("100")).is_ok());
        assert!(verify_native_cash_cut(&before, &after, &balance("99")).is_err());
        after.account_event_id = UUID4::new();
        assert!(verify_native_cash_cut(&before, &after, &balance("100")).is_err());
        after.account_event_id = event_id;
        after
            .positions
            .insert(InstrumentId::from("TEST.MOEX"), rust_decimal::Decimal::ONE);
        assert!(verify_native_cash_cut(&before, &after, &balance("100")).is_err());
    }

    #[rstest::rstest]
    fn active_fill_keeps_unverified_commission_unknown() {
        let account = AccountId::from("TBANK_SANDBOX-1");
        let instrument = InstrumentId::from("TEST.MOEX");
        let venue = VenueOrderId::from("venue");
        let client = ClientOrderId::from("client");
        let trade = TradeId::from("trade");
        let currency: Currency = "RUB".parse().unwrap();
        let qty = Quantity::from("10");
        let px = Price::from("100.25");
        let fee = Money::from_decimal_exact("0.12".parse().unwrap(), currency).unwrap();
        let mut fact = ExecutionFillFact {
            account_id: account,
            instrument_id: instrument,
            venue_order_id: venue,
            trade_id: trade,
            order_side: OrderSide::Buy,
            last_qty: qty,
            last_px: px,
            commission: FillCommission::Unknown,
            liquidity_side: LiquiditySide::NoLiquiditySide,
            client_order_id: Some(client),
            venue_position_id: None,
            ts_event: 12_u64.into(),
            ts_init: 13_u64.into(),
        };
        let mut event = OrderFilled::new(
            TraderId::from("TRADER-001"),
            StrategyId::from("TEST-001"),
            instrument,
            client,
            venue,
            account,
            trade,
            OrderSide::Buy,
            OrderType::Limit,
            qty,
            px,
            currency,
            LiquiditySide::NoLiquiditySide,
            UUID4::new(),
            12_u64.into(),
            14_u64.into(),
            true,
            None,
            None,
            None,
            None,
        );
        assert!(verify_active_fill(&event, &fact).is_ok());
        event.commission = Some(Money::zero(currency));
        assert!(verify_active_fill(&event, &fact).is_err());
        event.commission = Some(fee);
        fact.commission = FillCommission::Final(fee);
        assert!(verify_active_fill(&event, &fact).is_ok());
        event.last_qty = Quantity::from("11");
        assert!(verify_active_fill(&event, &fact).is_err());
    }

    #[rstest::rstest]
    fn deferred_recovery_requires_causal_position_and_exact_final_fee() {
        let account = AccountId::from("TBANK_SANDBOX-1");
        let instrument = InstrumentId::from("TEST.MOEX");
        let venue = VenueOrderId::from("venue");
        let client = ClientOrderId::from("client");
        let trade = TradeId::from("trade");
        let currency: Currency = "RUB".parse().unwrap();
        let qty = Quantity::from("10");
        let px = Price::from("100.25");
        let fee = Money::from_decimal_exact("0.12".parse().unwrap(), currency).unwrap();
        let report = FillReport::new(
            account,
            instrument,
            venue,
            trade,
            OrderSide::Buy,
            qty,
            px,
            fee,
            LiquiditySide::NoLiquiditySide,
            Some(client),
            None,
            12_u64.into(),
            13_u64.into(),
            None,
        );
        let source = OrderFilled::new(
            TraderId::from("TRADER-001"),
            StrategyId::from("TEST-001"),
            instrument,
            client,
            venue,
            account,
            trade,
            OrderSide::Buy,
            OrderType::Limit,
            qty,
            px,
            currency,
            LiquiditySide::NoLiquiditySide,
            UUID4::new(),
            12_u64.into(),
            14_u64.into(),
            true,
            None,
            None,
            None,
            None,
        );
        assert!(match_fill(&source, &report).is_err());
        assert!(verify_deferred_position_fragments(&source, &report, [&source]).is_err());
        assert!(!inspect_deferred_position_fragments(&source, &report, [&source]).unwrap());
        assert!(inspect_deferred_position_fragments(&source, &report, std::iter::empty()).is_err());
        let mut settled = source.clone();
        settled.commission = Some(fee);
        assert!(verify_deferred_position_fragments(&source, &report, [&settled]).is_ok());
        assert!(
            verify_deferred_position_fragments(&source, &report, [&settled, &settled]).is_err()
        );
        settled.event_id = UUID4::new();
        assert!(verify_deferred_position_fragments(&source, &report, [&settled]).is_err());
        settled.causation_id = Some(source.event_id);
        assert!(verify_deferred_position_fragments(&source, &report, [&settled]).is_ok());

        let mut captured = RecoveryFeeEvidence::default();
        assert!(captured.verify_fill(&source, &report).is_err());
        assert!(captured.inspect_fill(&source, &report).is_err());
        captured.fragments.insert(
            (source.client_order_id, source.trade_id),
            vec![source.clone()],
        );
        assert!(!captured.inspect_fill(&source, &report).unwrap());
        assert!(captured.verify_fill(&source, &report).is_err());
        captured.fragments.insert(
            (source.client_order_id, source.trade_id),
            vec![settled.clone()],
        );
        assert!(captured.verify_fill(&source, &report).is_ok());
        assert!(captured.inspect_fill(&source, &report).unwrap());
        let mut changed = report.clone();
        changed.commission = Money::zero(currency);
        assert!(captured.verify_fill(&source, &changed).is_err());
        assert!(captured.inspect_fill(&source, &changed).is_err());
        let mut first = source.clone();
        first.last_qty = Quantity::from("4");
        let mut second = settled.clone();
        second.last_qty = Quantity::from("6");
        // A full fee on just one split fragment is not its allocated fee.
        assert!(inspect_deferred_position_fragments(&source, &report, [&first, &second]).is_err());
        second.commission = None;
        assert!(!inspect_deferred_position_fragments(&source, &report, [&first, &second]).unwrap());
        assert!(inspect_deferred_position_fragments(&source, &report, [&first, &first]).is_err());

        // Reuse the native split including its exact remainder. Correctly
        // settled halves are accepted in either cache order, and a valid
        // one-sided settlement is retryable without changing the prior fee.
        let mut final_source = source.clone();
        final_source.commission = Some(fee);
        let (mut closing, mut opening) = final_source
            .split_for_position_flip(first.last_qty, second.position_id, second.event_id)
            .unwrap();
        assert!(
            inspect_deferred_position_fragments(&source, &report, [&opening, &closing]).unwrap()
        );
        let closing_fee = closing.commission;
        let opening_fee = opening.commission;
        opening.commission = None;
        assert!(
            !inspect_deferred_position_fragments(&source, &report, [&closing, &opening]).unwrap()
        );
        opening.commission = opening_fee;
        closing.commission = None;
        assert!(
            !inspect_deferred_position_fragments(&source, &report, [&opening, &closing]).unwrap()
        );
        // Correct aggregate with swapped allocations is still invalid.
        closing.commission = opening_fee;
        opening.commission = closing_fee;
        assert!(
            inspect_deferred_position_fragments(&source, &report, [&closing, &opening]).is_err()
        );

        for total in ["0", "-0.13", "0.01"] {
            let mut signed = report.clone();
            signed.commission =
                Money::from_decimal_exact(total.parse().unwrap(), currency).unwrap();
            final_source.commission = Some(signed.commission);
            let (a, mut b) = final_source
                .split_for_position_flip(first.last_qty, second.position_id, second.event_id)
                .unwrap();
            assert!(inspect_deferred_position_fragments(&source, &signed, [&a, &b]).unwrap());
            b.commission = None;
            assert!(!inspect_deferred_position_fragments(&source, &signed, [&a, &b]).unwrap());
        }
        let mut duplicate = settled.clone();
        duplicate.commission = None;
        captured
            .fragments
            .insert((source.client_order_id, source.trade_id), vec![duplicate]);
        assert!(captured.verify_fill(&source, &report).is_err());

        settled.commission = Some(Money::zero(currency));
        assert!(verify_deferred_position_fragments(&source, &report, [&settled]).is_err());
    }

    #[rstest::rstest]
    fn matching_fill_requires_exact_cost_and_source_clock() {
        let account = AccountId::from("TBANK_SANDBOX-1");
        let instrument = InstrumentId::from("TEST.MOEX");
        let venue = VenueOrderId::from("venue");
        let client = ClientOrderId::from("client");
        let trade = TradeId::from("trade");
        let currency: Currency = "RUB".parse().unwrap();
        let qty = Quantity::from("10");
        let px = Price::from("100.25");
        let fee = Money::from_decimal_exact("0.12".parse().unwrap(), currency).unwrap();
        let report = FillReport::new(
            account,
            instrument,
            venue,
            trade,
            OrderSide::Buy,
            qty,
            px,
            fee,
            LiquiditySide::NoLiquiditySide,
            Some(client),
            None,
            12_u64.into(),
            13_u64.into(),
            None,
        );
        let mut event = OrderFilled::new(
            TraderId::from("TRADER-001"),
            StrategyId::from("TEST-001"),
            instrument,
            client,
            venue,
            account,
            trade,
            OrderSide::Buy,
            OrderType::Limit,
            qty,
            px,
            currency,
            LiquiditySide::NoLiquiditySide,
            UUID4::new(),
            12_u64.into(),
            14_u64.into(),
            true,
            None,
            Some(fee),
            None,
            None,
        );
        assert!(match_fill(&event, &report).is_ok());
        event.commission = None;
        assert!(match_fill(&event, &report).is_err());
        event.commission = Some(fee);
        event.ts_event = 13_u64.into();
        assert!(match_fill(&event, &report).is_err());
    }
}

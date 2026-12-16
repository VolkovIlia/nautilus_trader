//! Admission for position-targeted cash orders and native brackets. `OrderEmulator` and `OrderManager` own
//! activation, sizing and sibling cancellation. Only one leg reaches the broker.

use anyhow::Context;
use nautilus_common::{cache::Cache, messages::execution::SubmitOrder};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{
        ContingencyType, OmsType, OrderSide, OrderStatus, OrderType, TimeInForce, TriggerType,
    },
    events::{OrderEventAny, OrderSubmitted},
    identifiers::{AccountId, ClientId, OrderListId, PositionId, StrategyId},
    orders::{Order, OrderAny},
};

use crate::{order_journal::OrderJournal, orders, tbank::Environment};

/// Native instructions to retain after converting a cash command to broker fields.
#[derive(Debug)]
pub(crate) struct CashAdmission {
    entry: Option<(OrderListId, [orders::BracketExit; 2])>,
    pub release_id: Option<UUID4>,
    pub reduction: Option<(StrategyId, PositionId)>,
}

impl CashAdmission {
    pub(crate) fn list_member() -> Self {
        Self {
            entry: None,
            release_id: None,
            reduction: None,
        }
    }

    pub(crate) fn submission_event(
        self,
        order: &mut orders::PreparedOrder,
        command: &SubmitOrder,
        account: AccountId,
        at: UnixNanos,
    ) -> OrderSubmitted {
        order.reduction = self.reduction;
        if let Some((list, exits)) = self.entry {
            let mut event = order.submission_event(command, account, None, at);
            event.causation_id = Some(command.order_init.event_id);
            order.bracket_submission =
                Some(Box::new(orders::BracketSubmission { list, exits, event }));
            event
        } else if self.release_id.is_none() {
            order.initial_submission_event(command, account, None, at)
        } else {
            order.submission_event(command, account, self.release_id, at)
        }
    }
}

pub(crate) fn verify_netting_route(
    command: &SubmitOrder,
    cached: &OrderAny,
    cache: &Cache,
    client: ClientId,
    account: AccountId,
    position_id: PositionId,
    owns_peer: impl Fn(&OrderAny) -> bool,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        cached.is_reduce_only() == command.order_init.reduce_only
            && cached.contingency_type().is_none()
            && cache.position_id(&command.client_order_id) == Some(&position_id)
            && cache.client_id(&command.client_order_id) == Some(&client)
            && !command.strategy_id.is_external()
            && cache.resolve_oms_type(command.strategy_id, Some(client)) == OmsType::Netting
            && position_id
                == nautilus_common::cache::netting_position_id(
                    command.instrument_id,
                    command.strategy_id
                ),
        "order NETTING routing mismatch"
    );
    anyhow::ensure!(
        cache
            .orders_for_position(&position_id)
            .iter()
            .all(|other| other.client_order_id() == command.client_order_id
                || other.is_closed()
                || (command.order_init.order_side == OrderSide::Buy
                    && other.order_side() == OrderSide::Buy
                    && other.status() == OrderStatus::Accepted
                    && other.instrument_id() == command.instrument_id
                    && other.trader_id() == command.trader_id
                    && other.strategy_id() == command.strategy_id
                    && other.account_id() == Some(account)
                    && other.contingency_type().is_none()
                    && owns_peer(other))),
        "position has another working order"
    );

    if command.order_init.order_side == OrderSide::Buy && !command.order_init.reduce_only {
        anyhow::ensure!(
            cache
                .position(&position_id)
                .is_none_or(|prior| prior.is_closed()
                    && prior.trader_id == command.trader_id
                    && prior.strategy_id == command.strategy_id
                    && prior.account_id == account
                    && prior.instrument_id == command.instrument_id),
            "explicit entry requires a flat native position"
        );
    }
    Ok(())
}

pub(crate) fn resolve_cash_order(
    command: &mut SubmitOrder,
    cached: &OrderAny,
    cache: &Cache,
    client: ClientId,
    account: AccountId,
    environment: Environment,
    journal: &OrderJournal,
) -> anyhow::Result<CashAdmission> {
    let bracket = cached.contingency_type() == Some(ContingencyType::Oto)
        || cached.parent_order_id().is_some();
    anyhow::ensure!(
        !command.order_init.reduce_only
            || (command.position_id.is_some() && command.order_init.order_side == OrderSide::Sell),
        "reduce-only cash sale requires a target position"
    );
    let mut admission = if bracket {
        anyhow::ensure!(
            journal.production_instrument().is_none()
                && account.get_issuers_id() == journal.account(),
            "cash bracket journal scope mismatch"
        );
        resolve_bracket(command, cached, cache, client, account, environment)?
    } else {
        CashAdmission {
            entry: None,
            release_id: orders::resolve_local_release(command, cached, cache, client, environment)?,
            reduction: None,
        }
    };

    // Check the native command before normalizing reduce-only and position routing.
    if !bracket && admission.release_id.is_none() {
        let in_scope = match environment {
            Environment::Sandbox => journal.production_instrument().is_none(),
            Environment::Production => journal.production_scope().contains(&command.instrument_id),
        };
        anyhow::ensure!(
            in_scope
                && account == environment.account_id(journal.account())?
                && cached.init_event() == &command.order_init
                && cached.events_ref().len() == 1
                && cached.account_id().is_none(),
            "standalone cash order differs from native initialization"
        );
    }

    if let Some(position_id) = command.position_id {
        if !bracket
            && (command.order_init.reduce_only || command.order_init.order_side == OrderSide::Buy)
        {
            let scoped = match environment {
                Environment::Sandbox => journal.production_instrument().is_none(),
                Environment::Production => {
                    journal.production_scope().contains(&command.instrument_id)
                }
            };
            anyhow::ensure!(
                scoped && account.get_issuers_id() == journal.account(),
                "cash order NETTING routing mismatch"
            );
            // The execution client rechecks all pending requests, reservations
            // and command states before dispatch. Only retained cash peers
            // can share the explicit NETTING route during this earlier check.
            verify_netting_route(
                command,
                cached,
                cache,
                client,
                account,
                position_id,
                |peer| {
                    journal.rest_spot_baseline().is_some()
                        && crate::recovery::standalone_day_limit(peer)
                        && journal
                            .request_for_client(peer.client_order_id())
                            .and_then(|id| journal.latest(id))
                            .is_some_and(|obs| obs.status == orders::BrokerOrderStatus::New)
                },
            )?;

            if command.order_init.order_side == OrderSide::Buy {
                command.position_id = None;
                return Ok(admission);
            }
        }

        let position = cache
            .position(&position_id)
            .context("target position missing")?;
        let request = journal
            .request_for_client(position.opening_order_id)
            .context("target position lacks a retained opening request")?;
        let opening = journal
            .order(request)
            .context("target position was not opened by a retained cash order")?;
        anyhow::ensure!(
            command.order_init.order_side == OrderSide::Sell
                && position.trader_id == command.trader_id
                && position.strategy_id == command.strategy_id
                && position.account_id == account
                && position.instrument_id == command.instrument_id
                && opening.instrument() == command.instrument_id
                && position.signed_qty >= command.order_init.quantity.as_decimal(),
            "targeted cash sale exceeds the owned native position"
        );

        if command.order_init.reduce_only {
            anyhow::ensure!(
                opening.side() == OrderSide::Buy,
                "expected a long cash position"
            );

            if bracket {
                let initial = journal.submission_intent(request)?;
                anyhow::ensure!(
                    admission.release_id.is_some()
                        && (opening.instruction() == orders::OrderInstruction::Market
                            || (opening.instruction() == orders::OrderInstruction::LimitDay
                                && initial.bracket_submission.is_some()))
                        && cached.parent_order_id() == Some(position.opening_order_id),
                    "reduce-only sale requires a released sandbox bracket exit"
                );
                let parent = cache.try_order_owned(&position.opening_order_id)?;
                crate::recovery::verify_cash_submission(
                    initial,
                    &parent,
                    cache,
                    command.trader_id,
                    client,
                    account,
                )?;
                anyhow::ensure!(
                    parent.price().map(|price| price.as_decimal()) == opening.native_price()
                        && parent.quantity().as_decimal()
                            == opening.native_units(opening.lots())?.into(),
                    "bracket exit differs from confirmed entry terms"
                );

                if initial.request_id() != request {
                    let observed = journal
                        .latest(request)
                        .context("unconfirmed bracket revision")?;
                    let report = crate::reports::order_report(account, opening, observed)?;
                    crate::recovery::verify_order_report_identity(
                        &parent,
                        command.trader_id,
                        &report,
                    )?;
                    anyhow::ensure!(
                        parent.venue_order_id() == Some(report.venue_order_id)
                            && observed.status.is_terminal()
                            && parent.filled_qty() == report.filled_qty
                            && parent.filled_qty().is_positive(),
                        "bracket exit differs from confirmed entry revision"
                    );
                }
            } else {
                let entry = cache.try_order_owned(&position.opening_order_id)?;
                let observed = journal.latest(request).context("unconfirmed cash entry")?;
                anyhow::ensure!(
                    observed.status.is_terminal()
                        && observed.lots_executed > 0
                        && journal.matched_costs(request).is_some()
                        && entry.is_closed()
                        && entry.order_side() == OrderSide::Buy
                        && entry.account_id() == Some(account)
                        && entry.instrument_id() == command.instrument_id
                        && entry.trader_id() == command.trader_id
                        && entry.strategy_id() == command.strategy_id
                        && cache.client_id(&position.opening_order_id) == Some(&client)
                        && entry.position_id() == Some(position_id)
                        && entry.filled_qty().as_decimal()
                            == opening.native_units(observed.lots_executed)?.into(),
                    "cash reduction requires a settled native entry"
                );
            }
            // T-Bank has no reduce-only field. Native ownership, the single
            // active order rule and the broker own-lot check bound this sale.
            admission.reduction = Some((command.strategy_id, position_id));
            command.order_init.reduce_only = false;
        }
        // Keep the native position routing in the cache. The broker request
        // operates on fungible holdings in this cash account.
        command.position_id = None;
    }
    Ok(admission)
}

pub(crate) fn verify_bracket_amendment(
    journal: &OrderJournal,
    order: &OrderAny,
    cache: &Cache,
    client: ClientId,
    account: AccountId,
) -> anyhow::Result<()> {
    let request = journal
        .request_for_client(order.client_order_id())
        .context("missing bracket amendment target")?;
    let current = journal.order(request).context("missing working bracket")?;
    let observed = journal
        .latest(request)
        .context("missing bracket observation")?;
    let report = crate::reports::order_report(account, current, observed)?;
    crate::recovery::verify_order_report_identity(order, order.trader_id(), &report)?;
    let initial = journal.submission_intent(request)?;
    anyhow::ensure!(
        journal.production_instrument().is_none()
            && order.venue_order_id() == Some(report.venue_order_id)
            && observed.status == orders::BrokerOrderStatus::New
            && observed.lots_executed == 0
            && journal.pending() == [request]
            && journal.unconfirmed_replacement().is_none()
            && initial.instruction() == orders::OrderInstruction::LimitDay
            && order.filled_qty().is_zero()
            && order.quantity() <= order.init_event().quantity
            && matches!(
                order.status(),
                OrderStatus::Accepted | OrderStatus::PendingUpdate
            )
            && !order.has_pending_cancel_command(),
        "expected an exclusive unfilled sandbox bracket limit"
    );
    anyhow::ensure!(
        initial.bracket_submission.is_some(),
        "missing bracket protection"
    );
    crate::recovery::verify_retained_cash_submission(
        journal,
        request,
        order,
        cache,
        order.trader_id(),
        client,
        account,
    )
}

pub(crate) fn verify_held_protection(
    journal: &OrderJournal,
    request: UUID4,
    entry: &orders::BracketSubmission,
    order: &OrderAny,
    cache: &Cache,
) -> anyhow::Result<()> {
    // Only confirmed parent reductions can explain a local child resize.
    // Price-only replacements do not create a new eligible quantity.
    let mut reductions = Vec::new();
    let mut cursor = request;
    while let Some(previous) = journal.replacement_target(cursor) {
        let next = journal.order(cursor).context("missing bracket revision")?;
        let prior = journal
            .order(previous)
            .context("missing bracket predecessor")?;

        if next.lots() < prior.lots() {
            reductions.push(next.native_units(next.lots())?);
        }
        cursor = previous;
    }

    for exit in entry.exits {
        let child = cache.try_order_owned(&exit.id)?;
        // A restart may replay the parent before OrderManager has mirrored
        // every reduction. Match only an ordered subset, never a new size.
        let mut sizes = reductions.iter().rev();
        let mut quantity = order.init_event().quantity;

        for event in child.events_ref().iter().skip(1) {
            let OrderEventAny::Updated(update) = event else {
                anyhow::bail!("bracket protection no longer held");
            };
            anyhow::ensure!(
                update.trader_id == order.trader_id()
                    && update.strategy_id == order.strategy_id()
                    && update.instrument_id == order.instrument_id()
                    && update.client_order_id == exit.id
                    && update.account_id.is_none()
                    && update.venue_order_id.is_none()
                    && update.price.is_none()
                    && update.trigger_price.is_none()
                    && update.protection_price.is_none()
                    && !update.is_quote_quantity
                    && !update.reconciliation
                    && update.quantity < quantity
                    && sizes.any(|units| update.quantity.as_decimal() == (*units).into()),
                "unconfirmed bracket protection resize"
            );
            quantity = update.quantity;
        }
        anyhow::ensure!(
            child.status() == OrderStatus::Initialized
                && child.quantity() == quantity
                && child.is_reduce_only()
                && child.emulation_trigger() == child.init_event().emulation_trigger
                && child.trigger_price() == child.init_event().trigger_price
                && child.venue_order_id().is_none()
                && child.account_id().is_none(),
            "bracket protection no longer held"
        );
    }
    Ok(())
}

pub(crate) fn verify_bracket_entry(
    entry: &orders::BracketSubmission,
    order: &OrderAny,
    cache: &Cache,
    client: ClientId,
    account: AccountId,
) -> anyhow::Result<()> {
    // Validate the original instructions even after a fill. A child may have
    // been resized or released as a market order since initialization.
    let [first, second] = entry.exits;
    for (retained, sibling) in [(first, second.id), (second, first.id)] {
        let id = retained.id;
        let exit = cache.try_order_owned(&id)?;
        let init = exit.init_event();
        anyhow::ensure!(
            cache.client_id(&id) == Some(&client)
                && orders::BracketExit::from_order(&exit)? == retained
                && init.parent_order_id == Some(order.client_order_id())
                && init.order_list_id == Some(entry.list)
                && init.contingency_type == Some(ContingencyType::Oco)
                && init.linked_order_ids.as_deref() == Some(&[sibling][..])
                && init.order_side == OrderSide::Sell
                && init.quantity == order.init_event().quantity
                && init.time_in_force == TimeInForce::Day
                && init.reduce_only
                && !init.post_only
                && !init.quote_quantity
                && !init.reconciliation
                && init.expire_time.is_none()
                && init.exec_algorithm_id.is_none()
                && init.exec_spawn_id.is_none()
                && init.exec_algorithm_params.is_none()
                && init
                    .trigger_instrument_id
                    .is_none_or(|v| v == order.instrument_id())
                && exit.trader_id() == order.trader_id()
                && exit.strategy_id() == order.strategy_id()
                && exit.instrument_id() == order.instrument_id(),
            "retained bracket exit identity mismatch"
        );
    }

    // Before replaying a missing submission both children must still be held.
    // Later snapshots may already include a transformed or canceled exit.
    if order.status() == OrderStatus::Initialized {
        let mut command = SubmitOrder::from_order(
            order,
            order.trader_id(),
            Some(client),
            None,
            entry.event.event_id,
            entry.event.ts_init,
        );
        resolve_bracket(
            &mut command,
            order,
            cache,
            client,
            account,
            Environment::Sandbox,
        )?;
    }
    Ok(())
}

fn resolve_bracket(
    command: &mut SubmitOrder,
    cached: &OrderAny,
    cache: &Cache,
    client: ClientId,
    account: AccountId,
    environment: Environment,
) -> anyhow::Result<CashAdmission> {
    let entry = cached.contingency_type() == Some(ContingencyType::Oto);
    anyhow::ensure!(
        environment == Environment::Sandbox && command.client_id == Some(client),
        "cash brackets require an explicit sandbox route"
    );
    let parent_id = cached.parent_order_id().unwrap_or(cached.client_order_id());
    let parent = cache.try_order_owned(&parent_id)?;
    let list_id = parent.order_list_id().context("missing bracket list")?;
    let Some(&[a, b]) = parent.linked_order_ids() else {
        anyhow::bail!("cash bracket requires two exits");
    };
    anyhow::ensure!(
        a != b
            && a != parent_id
            && b != parent_id
            && cache.client_id(&parent_id) == Some(&client)
            && parent.parent_order_id().is_none()
            && parent.contingency_type() == Some(ContingencyType::Oto)
            && parent.trader_id() == command.trader_id
            && parent.strategy_id() == command.strategy_id
            && parent.instrument_id() == command.instrument_id
            && matches!(parent.order_type(), OrderType::Market | OrderType::Limit)
            && !parent.is_post_only()
            && parent.emulation_trigger().is_none()
            && parent.init_event().emulation_trigger.is_none()
            && parent.init_event().trigger_instrument_id.is_none()
            && (!entry || parent.price() == parent.init_event().price)
            && parent.order_side() == OrderSide::Buy
            && parent.time_in_force() == TimeInForce::Day
            && !parent.is_reduce_only()
            && !parent.is_quote_quantity()
            && parent.exec_algorithm_id().is_none()
            && parent.exec_spawn_id().is_none(),
        "unsupported cash bracket entry"
    );

    if let Some(list) = cache.order_list(&list_id) {
        anyhow::ensure!(
            list.len() == 3
                && list.strategy_id == command.strategy_id
                && list.instrument_id == command.instrument_id
                && [parent_id, a, b]
                    .iter()
                    .all(|id| list.client_order_ids.contains(id)),
            "cash bracket list mismatch"
        );
    }

    let mut stop = None;
    let mut take = None;

    let first = cache.try_order_owned(&a)?;
    let second = cache.try_order_owned(&b)?;
    for (id, sibling, leg) in [(a, b, &first), (b, a, &second)] {
        // Held children keep their original size until the parent fills.
        let init = leg.init_event();
        anyhow::ensure!(
            cache.client_id(&id) == Some(&client)
                && leg.parent_order_id() == Some(parent_id)
                && leg.order_list_id() == Some(list_id)
                && leg.contingency_type() == Some(ContingencyType::Oco)
                && leg.linked_order_ids() == Some(&[sibling][..])
                && leg.trader_id() == command.trader_id
                && leg.strategy_id() == command.strategy_id
                && leg.instrument_id() == command.instrument_id
                && leg.order_side() == OrderSide::Sell
                && leg.is_reduce_only()
                && !leg.is_quote_quantity()
                && !leg.is_post_only()
                && leg.time_in_force() == TimeInForce::Day
                && leg.exec_algorithm_id().is_none()
                && leg.exec_spawn_id().is_none()
                && leg.exec_algorithm_params().is_none()
                && !init.reconciliation
                && init.expire_time.is_none()
                && leg.account_id().is_none()
                && leg.venue_order_id().is_none()
                && leg.filled_qty().is_zero()
                && init.quantity == parent.init_event().quantity
                && parent.quantity() <= parent.init_event().quantity
                && matches!(
                    init.emulation_trigger,
                    Some(TriggerType::Default | TriggerType::BidAsk | TriggerType::LastPrice)
                )
                && init
                    .trigger_instrument_id
                    .is_none_or(|v| v == command.instrument_id),
            "unsupported or mismatched bracket exit"
        );
        let trigger = if id == command.client_order_id {
            init.trigger_price
        } else {
            anyhow::ensure!(
                leg.emulation_trigger().is_some()
                    && if entry {
                        leg.status() == OrderStatus::Initialized
                            && leg.events_ref().len() == 1
                            && leg.quantity() == parent.quantity()
                    } else {
                        leg.is_emulated() && leg.quantity() == cached.quantity()
                    },
                "bracket sibling already dispatched or incorrectly sized"
            );
            leg.trigger_price()
        };

        match init.order_type {
            OrderType::StopMarket => stop = trigger,
            OrderType::MarketIfTouched => take = trigger,
            _ => anyhow::bail!("bracket exits must release market orders"),
        }
    }
    anyhow::ensure!(
        stop.zip(take).is_some_and(|(sl, tp)| sl.is_positive()
            && sl < tp
            && parent.price().is_none_or(|price| sl < price && price < tp)),
        "invalid cash bracket trigger levels"
    );

    let admission = if entry {
        anyhow::ensure!(
            command.client_order_id == parent_id
                && parent.status() == OrderStatus::Initialized
                && parent.events_ref().len() == 1
                && parent.account_id().is_none()
                && parent.venue_order_id().is_none()
                && parent.filled_qty().is_zero()
                && parent.init_event() == &command.order_init
                && command.position_id.is_none()
                && cache
                    .positions_open(
                        None,
                        Some(&command.instrument_id),
                        None,
                        Some(&account),
                        None
                    )
                    .is_empty(),
            "cash bracket entry requires a flat instrument"
        );
        CashAdmission {
            entry: Some((
                list_id,
                [
                    orders::BracketExit::from_order(&first)?,
                    orders::BracketExit::from_order(&second)?,
                ],
            )),
            release_id: None,
            reduction: None,
        }
    } else {
        let release = orders::validate_local_release(command, cached)?;
        let position_id = command.position_id.context("missing bracket position")?;
        let position = cache
            .position(&position_id)
            .context("missing native bracket position")?;
        anyhow::ensure!(
            [a, b].contains(&command.client_order_id)
                && parent.is_closed()
                && parent.account_id() == Some(account)
                && parent.position_id() == Some(position_id)
                && position.opening_order_id == parent_id
                && position.signed_qty == cached.quantity().as_decimal()
                && cached.quantity() <= parent.filled_qty()
                && cached.order_type() == OrderType::Market,
            "unsettled entry or unowned bracket exit"
        );
        CashAdmission {
            entry: None,
            release_id: Some(release),
            reduction: None,
        }
    };
    command.order_init.contingency_type = None;
    command.order_init.order_list_id = None;
    command.order_init.linked_order_ids = None;
    command.order_init.parent_order_id = None;
    Ok(admission)
}

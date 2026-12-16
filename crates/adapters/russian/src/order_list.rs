//! Native order identity and durable dispatch evidence for independent DAY limits.

use std::sync::Arc;

use anyhow::Context;
use nautilus_common::{
    cache::Cache,
    messages::execution::{SubmitOrder, SubmitOrderList},
};
use nautilus_core::UUID4;
use nautilus_model::{
    enums::{OrderStatus, OrderType, TimeInForce},
    identifiers::{ClientId, ClientOrderId, InstrumentId, TraderId},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
};

use crate::{order_journal::OrderJournal, orders::PreparedOrder, tbank::Environment};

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
    let intent = journal
        .order(request)
        .context("missing retained list intent")?;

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

pub(crate) fn check_leg(cache: &Cache, client: ClientId, cmd: &SubmitOrder) -> anyhow::Result<()> {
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
    checked_commands(cache, client, trader, instrument, cmd)
}

pub(crate) fn cash_commands(
    cache: &Cache,
    owner: &crate::execution::SandboxOrderClient,
    client: ClientId,
    trader: TraderId,
    cmd: &SubmitOrderList,
) -> anyhow::Result<Vec<SubmitOrder>> {
    owner.verify_cash_list_scope(cmd.instrument_id, cmd.strategy_id, cmd.order_list.len())?;
    checked_commands(cache, client, trader, cmd.instrument_id, cmd)
}

fn checked_commands(
    cache: &Cache,
    client: ClientId,
    trader: TraderId,
    instrument: InstrumentId,
    cmd: &SubmitOrderList,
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
            && list.ts_init == cmd.ts_init
            && list.strategy_id == cmd.strategy_id
            && list.instrument_id == cmd.instrument_id
            && stored.instrument_id == list.instrument_id
            && stored.strategy_id == list.strategy_id
            && stored.ts_init == list.ts_init
            && stored.client_order_ids == list.client_order_ids,
        "unsupported or mismatched order list"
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
            "order list leg identity or direction conflict"
        );
        let mut leg = SubmitOrder::new(
            cmd.trader_id,
            Some(client),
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
        check_leg(cache, client, &leg)?;
        commands.push(leg);
    }
    Ok(commands)
}

#[cfg(test)]
pub(crate) mod tests {
    use nautilus_model::{
        enums::OrderSide,
        identifiers::OrderListId,
        orders::{OrderList, OrderTestBuilder},
        types::{Price, Quantity},
    };

    use super::*;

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
        let mut cache = Cache::default();
        let orders = ["first", "second"].map(|id| {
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
        });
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
        );

        for order in orders {
            cache.add_order(order, None, Some(client), true).unwrap();
        }
        cache.add_order_list(cmd.order_list.clone()).unwrap();
        (cache, cmd)
    }
}

// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Native position links for financially settled backtests.

use anyhow::Context;
use nautilus_common::{
    cache::{Cache, netting_position_id},
    messages::execution::SubmitOrder,
};
use nautilus_model::{
    events::OrderEventAny,
    identifiers::{ClientOrderId, InstrumentId, PositionId, StrategyId},
    orders::Order,
};

// Reserve and publish the same native identity. Independent list legs
// keep their own cycles, while single orders share the NETTING cycle.
fn implicit_position(
    instrument: InstrumentId,
    strategy: StrategyId,
    order: ClientOrderId,
    listed: bool,
) -> anyhow::Result<PositionId> {
    if listed {
        return Ok(PositionId::new_checked(format!("P-{order}"))?);
    }
    anyhow::ensure!(
        !strategy.is_external(),
        "external dated orders require an explicit position"
    );
    Ok(netting_position_id(instrument, strategy))
}

pub(super) fn resolve(
    cache: &Cache,
    command: &SubmitOrder,
    listed: bool,
) -> anyhow::Result<PositionId> {
    let position = implicit_position(
        command.instrument_id,
        command.strategy_id,
        command.client_order_id,
        listed,
    )?;
    let previous = cache.orders_for_position(&position);
    if listed {
        anyhow::ensure!(previous.is_empty(), "mixed list position already in use");
    } else {
        anyhow::ensure!(
            previous
                .iter()
                .all(|order| order.instrument_id() == command.instrument_id
                    && order.strategy_id() == command.strategy_id
                    && order.trader_id() == command.trader_id
                    && cache.client_id(&order.client_order_id()).copied() == command.client_id),
            "dated netting position owner mismatch"
        );
    }
    Ok(position)
}

pub(super) fn resolve_single(
    cache: &Cache,
    command: &SubmitOrder,
) -> anyhow::Result<Option<SubmitOrder>> {
    if command.position_id.is_some() {
        return Ok(None);
    }
    let position = resolve(cache, command, false)?;
    let mut resolved = command.clone();
    resolved.position_id = Some(position);
    Ok(Some(resolved))
}

// Commit the native link only after the ledger has accepted the order.
pub(super) fn publish(cache: &mut Cache, events: &[OrderEventAny]) -> anyhow::Result<()> {
    for event in events {
        if let OrderEventAny::Accepted(accepted) = event
            && cache.position_id(&accepted.client_order_id).is_none()
        {
            let listed = cache
                .order(&accepted.client_order_id)
                .context("missing accepted dated order")?
                .order_list_id()
                .is_some();
            let position = implicit_position(
                accepted.instrument_id,
                accepted.strategy_id,
                accepted.client_order_id,
                listed,
            )?;
            cache.add_position_id(
                &position,
                &accepted.instrument_id.venue,
                &accepted.client_order_id,
                &accepted.strategy_id,
            )?;
        }
    }
    Ok(())
}

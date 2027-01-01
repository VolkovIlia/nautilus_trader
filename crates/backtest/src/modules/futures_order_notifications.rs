// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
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

//! Native order-state observations for the dedicated futures lane.
//! These events must never be submitted to the generic immediate-fill engine.

use anyhow::Context;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderType},
    events::{
        OrderAccepted, OrderCanceled, OrderEventAny, OrderExpired, OrderFilled, OrderSubmitted,
        OrderUpdated,
    },
    financial::{ExactMoney, FinancialScope, FuturesOrderIntent, Side},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, TradeId,
        TraderId, VenueOrderId,
    },
    types::{Money, Price, Quantity},
};
use rust_decimal::Decimal;

/// A committed lifecycle observation, with a separate monotonic order-event
/// cursor (reservations do not advance the financial projection revision).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FuturesOrderNotification {
    pub sequence: u64,
    pub financial_revision: u64,
    pub event: OrderEventAny,
}

#[derive(Clone, Copy)]
pub(super) enum Transition<'a> {
    Submitted(UUID4),
    Accepted(UUID4),
    Updated {
        price: Price,
        quantity: Quantity,
        command_id: UUID4,
    },
    Canceled,
    CancelConfirmed(UUID4),
    Expired,
    Filled {
        trade: &'a str,
        price: Price,
        quantity: Quantity,
        commission: ExactMoney,
    },
}

fn stable_id<T: serde::Serialize>(value: &T) -> anyhow::Result<UUID4> {
    let digest = blake3::hash(&serde_json::to_vec(value)?);
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    Ok(UUID4::from_bytes(bytes))
}

pub(super) fn notification(
    scope: &FinancialScope,
    account: AccountId,
    order: &FuturesOrderIntent,
    sequence: u64,
    financial_revision: u64,
    at: UnixNanos,
    transition: Transition<'_>,
) -> anyhow::Result<FuturesOrderNotification> {
    let (trader, strategy, client, instrument, id): (
        TraderId,
        StrategyId,
        Option<ClientId>,
        InstrumentId,
        ClientOrderId,
    ) = serde_json::from_str(&order.id).context("invalid futures order key")?;
    let (pt, ps, pc, pi, position): (
        TraderId,
        StrategyId,
        Option<ClientId>,
        InstrumentId,
        PositionId,
    ) = serde_json::from_str(&order.position_id).context("invalid futures position key")?;
    anyhow::ensure!(
        (trader, strategy, client, instrument) == (pt, ps, pc, pi)
            && instrument == order.instrument
            && scope.account == account.to_string()
            && scope.environment == "backtest"
            && sequence > 0
            && at >= order.at,
        "futures notification identity mismatch"
    );
    let venue = VenueOrderId::new_checked(format!(
        "FUT-{}",
        stable_id(&("futures-venue-order-v1", scope, &order.id))?
    ))?;
    let event_id = stable_id(&("futures-order-event-v1", scope, &order.id, sequence))?;
    let event = match transition {
        Transition::Submitted(command_id) => OrderEventAny::Submitted(OrderSubmitted::new(
            trader,
            strategy,
            instrument,
            id,
            account,
            event_id,
            at,
            at,
            Some(command_id),
        )),
        Transition::Accepted(command_id) => OrderEventAny::Accepted(OrderAccepted::new(
            trader,
            strategy,
            instrument,
            id,
            venue,
            account,
            event_id,
            at,
            at,
            false,
            Some(command_id),
        )),
        Transition::Updated {
            price,
            quantity,
            command_id,
        } => {
            anyhow::ensure!(
                quantity.as_decimal() == order.quantity && price.as_decimal() == order.limit,
                "modification differs from accepted reservation"
            );
            let update = OrderUpdated::new(
                trader,
                strategy,
                instrument,
                id,
                quantity,
                event_id,
                at,
                at,
                false,
                Some(venue),
                Some(account),
                Some(price),
                None,
                None,
                false,
                Some(command_id),
            );
            OrderEventAny::Updated(update)
        }
        Transition::Canceled | Transition::CancelConfirmed(_) => {
            let mut canceled = OrderCanceled::new(
                trader,
                strategy,
                instrument,
                id,
                event_id,
                at,
                at,
                false,
                Some(venue),
                Some(account),
                None,
                None,
            );

            if let Transition::CancelConfirmed(command_id) = transition {
                canceled.causation_id = Some(command_id);
            }
            OrderEventAny::Canceled(canceled)
        }
        Transition::Expired => OrderEventAny::Expired(OrderExpired::new(
            trader,
            strategy,
            instrument,
            id,
            event_id,
            at,
            at,
            false,
            Some(venue),
            Some(account),
            None,
        )),
        Transition::Filled {
            trade,
            price,
            quantity,
            commission,
        } => {
            anyhow::ensure!(
                quantity.is_positive()
                    && quantity.as_decimal() <= order.quantity
                    && commission.currency == order.fee_bound.currency,
                "futures notification exceeds remaining reservation"
            );
            let fee = Decimal::try_from_i128_with_scale(commission.amount_nanos, 9)?;
            let money = Money::from_decimal_exact(fee, commission.currency)?;
            anyhow::ensure!(
                money.as_decimal() == fee,
                "inexact native futures commission"
            );
            OrderEventAny::Filled(OrderFilled::new(
                trader,
                strategy,
                instrument,
                id,
                venue,
                account,
                TradeId::new_checked(trade)?,
                if order.side == Side::Buy {
                    OrderSide::Buy
                } else {
                    OrderSide::Sell
                },
                OrderType::Limit,
                quantity,
                price,
                commission.currency,
                LiquiditySide::Taker,
                event_id,
                at,
                at,
                false,
                Some(position),
                Some(money),
                None,
                None,
            ))
        }
    };
    Ok(FuturesOrderNotification {
        sequence,
        financial_revision,
        event,
    })
}

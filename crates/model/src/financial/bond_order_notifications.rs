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

//! Replayable native order notifications for the dedicated bond financial lane.
//! These are observations only. Do not send the contained events to the generic
//! execution engine: it treats `OrderFilled` as an immediate monetary fill.

use std::collections::HashMap;

use anyhow::Context;
use nautilus_core::UUID4;
use rust_decimal::Decimal;

use crate::{
    enums::{LiquiditySide, OrderSide, OrderType},
    events::{
        OrderAccepted, OrderCanceled, OrderEventAny, OrderExpired, OrderFilled, OrderUpdated,
    },
    financial::{
        CashAuthority, ExactMoney, FinancialAction, FinancialProjection, FinancialScope,
        PublishedBondQuote, QuantityUnit, TermsBook,
    },
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, TradeId,
        TraderId, VenueOrderId,
    },
    types::{Money, Price, Quantity},
};

/// A native order event with financial-journal provenance. The fill price is
/// the clean percentage, not currency per unit. The explicit quote and dirty
/// consideration accompany fills, and cash/title are settled separately.
#[derive(Clone, Debug, PartialEq)]
pub struct BondOrderNotification {
    pub revision: u64,
    pub financial_event_id: String,
    pub event: OrderEventAny,
    pub quote: Option<PublishedBondQuote>,
    pub dirty_consideration: Option<ExactMoney>,
}

type OrderKey = (
    TraderId,
    StrategyId,
    Option<ClientId>,
    InstrumentId,
    ClientOrderId,
);
type PositionKey = (
    TraderId,
    StrategyId,
    Option<ClientId>,
    InstrumentId,
    PositionId,
);

struct OpenOrder {
    key: OrderKey,
    position: PositionId,
    venue_order: VenueOrderId,
    delta: Decimal,
    filled: Decimal,
    precision: u8,
}

fn stable_id<T: serde::Serialize>(value: &T) -> anyhow::Result<UUID4> {
    let digest = blake3::hash(&serde_json::to_vec(value)?);
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    Ok(UUID4::from_bytes(bytes))
}

/// Deterministically derive the simulated venue identity for a dated reservation.
///
/// # Errors
/// Returns an error if serialization or venue identity validation fails.
pub fn native_venue_order_id(
    scope: &FinancialScope,
    order_id: &str,
) -> anyhow::Result<VenueOrderId> {
    Ok(VenueOrderId::new_checked(format!(
        "BOND-{}",
        stable_id(&("bond-venue-order-v1", scope, order_id))?
    ))?)
}

/// Reconstruct order-state observations strictly from committed events.
/// Only reservations originating in `BondCommandLane` (bond-command prefix and
/// typed tuple identity) participate. Historical imports remain silent.
///
/// # Errors
/// Returns an error if it encounters invalid cursor, scope, native identity, chronology or
/// financial values that cannot be represented in native event types.
pub fn reconstruct(
    projection: &FinancialProjection,
    book: &TermsBook,
    account: AccountId,
    after: u64,
) -> anyhow::Result<Vec<BondOrderNotification>> {
    anyhow::ensure!(
        projection.cash_authority() == CashAuthority::Calculated
            && matches!(
                projection.scope().environment.as_str(),
                "backtest" | "sandbox"
            )
            && projection.scope().account == account.to_string(),
        "expected calculated bond simulation ledger"
    );
    anyhow::ensure!(
        after <= projection.revision(),
        "bond notification cursor is ahead of ledger"
    );
    let mut open: HashMap<String, OpenOrder> = HashMap::new();
    let mut result = Vec::new();

    for (record, receipt) in projection.committed_events() {
        anyhow::ensure!(
            matches!(record.scope.environment.as_str(), "backtest" | "sandbox")
                && record.scope.account == account.to_string(),
            "bond notification scope mismatch"
        );
        let at = record.effective_at;
        let event_id = stable_id(&("bond-native-event-v1", &record.scope, &record.event_id))?;
        let causation_id = record
            .event_id
            .strip_prefix("bond-command:")
            .and_then(|id| id.parse::<UUID4>().ok());
        let (event, quote, dirty_consideration) = match &record.action {
            FinancialAction::ReserveBondOrder {
                order_id,
                position_id,
                bond,
                delta,
                ..
            } if record.event_id.starts_with("bond-command:") => {
                let key: OrderKey =
                    serde_json::from_str(order_id).context("invalid native bond order key")?;
                let position: PositionKey = serde_json::from_str(position_id)
                    .context("invalid native bond position key")?;
                anyhow::ensure!(
                    (key.0, key.1, key.2, key.3)
                        == (position.0, position.1, position.2, position.3)
                        && key.3 == bond.id()
                        && (record.scope.environment != "sandbox" || key.2.is_some()),
                    "native bond position ownership mismatch"
                );
                let venue_order = native_venue_order_id(&record.scope, order_id)?;
                let event = OrderAccepted::new(
                    key.0,
                    key.1,
                    key.3,
                    key.4,
                    venue_order,
                    account,
                    event_id,
                    at,
                    record.available_at,
                    false,
                    causation_id,
                );
                anyhow::ensure!(
                    open.insert(
                        order_id.clone(),
                        OpenOrder {
                            key,
                            position: position.4,
                            venue_order,
                            delta: *delta,
                            filled: Decimal::ZERO,
                            precision: bond.price_increment().precision,
                        }
                    )
                    .is_none(),
                    "duplicate native bond acceptance"
                );
                (OrderEventAny::Accepted(event), None, None)
            }
            FinancialAction::ReplaceBondOrder {
                order_id,
                limit,
                quantity,
                ..
            } => {
                let Some(order) = open.get_mut(order_id) else {
                    continue;
                };
                let (trader, strategy, _, instrument, client_order) = order.key;
                let command =
                    causation_id.context("missing or invalid native bond replacement identity")?;
                let total = order
                    .filled
                    .checked_add(*quantity)
                    .context("bond quantity overflow")?;
                let qty = Quantity::from_decimal_dp(total, 0)?;
                let price = Price::from_decimal_dp(limit.clean_percent, order.precision)?;
                anyhow::ensure!(
                    limit.instrument == instrument
                        && qty.as_decimal() == total
                        && price.as_decimal() == limit.clean_percent,
                    "invalid native bond replacement"
                );
                order.delta = if order.delta.is_sign_negative() {
                    -*quantity
                } else {
                    *quantity
                };
                let event = OrderUpdated::new(
                    trader,
                    strategy,
                    instrument,
                    client_order,
                    qty,
                    event_id,
                    at,
                    record.available_at,
                    false,
                    Some(order.venue_order),
                    Some(account),
                    Some(price),
                    None,
                    None,
                    false,
                    Some(command),
                );
                (OrderEventAny::Updated(event), None, None)
            }
            FinancialAction::CancelBondOrder { order_id }
            | FinancialAction::ExpireBondOrder { order_id } => {
                let Some(order) = open.remove(order_id) else {
                    continue;
                };
                let (trader, strategy, _, instrument, client_order) = order.key;
                let event = if matches!(&record.action, FinancialAction::ExpireBondOrder { .. }) {
                    OrderEventAny::Expired(OrderExpired::new(
                        trader,
                        strategy,
                        instrument,
                        client_order,
                        event_id,
                        at,
                        record.available_at,
                        false,
                        Some(order.venue_order),
                        Some(account),
                        causation_id,
                    ))
                } else {
                    OrderEventAny::Canceled(OrderCanceled::new(
                        trader,
                        strategy,
                        instrument,
                        client_order,
                        event_id,
                        at,
                        record.available_at,
                        false,
                        Some(order.venue_order),
                        Some(account),
                        None,
                        causation_id,
                    ))
                };
                (event, None, None)
            }
            FinancialAction::ExecuteReservedBondOrder {
                order_id,
                trade_id,
                quote,
                commission,
            }
            | FinancialAction::PartiallyExecuteReservedBondOrder {
                order_id,
                trade_id,
                quote,
                commission,
                ..
            } => {
                let partial = match &record.action {
                    FinancialAction::PartiallyExecuteReservedBondOrder { quantity, .. } => {
                        Some(*quantity)
                    }
                    _ => None,
                };
                let Some(order) = open.get_mut(order_id) else {
                    continue;
                };
                let remaining = order.delta.abs();
                let quantity = partial.unwrap_or(remaining);
                anyhow::ensure!(
                    quantity > Decimal::ZERO && partial.is_none_or(|qty| qty < remaining),
                    "invalid partial bond notification quantity"
                );
                let (trader, strategy, _, instrument, client_order) = order.key;
                anyhow::ensure!(
                    quote.instrument == instrument,
                    "native bond execution identity mismatch"
                );
                let qty = Quantity::from_decimal_dp(quantity, 0)?;
                let price = Price::from_decimal_dp(quote.clean_percent, order.precision)?;
                anyhow::ensure!(
                    qty.as_decimal() == quantity && price.as_decimal() == quote.clean_percent,
                    "inexact native bond execution notification"
                );
                let fee = Decimal::try_from_i128_with_scale(commission.amount_nanos, 9)?;
                let money = Money::from_decimal_exact(fee, commission.currency)?;
                anyhow::ensure!(money.as_decimal() == fee, "inexact native bond commission");
                let dirty = quote
                    .consideration(book, quantity, QuantityUnit::Native)?
                    .dirty()?;
                anyhow::ensure!(
                    dirty.currency == commission.currency,
                    "native bond execution currency mismatch"
                );
                // Liquidity ownership is not available in a generic journal entry.
                // NoLiquiditySide preserves that uncertainty instead of inventing a maker/taker flag.
                let event = OrderFilled::new(
                    trader,
                    strategy,
                    instrument,
                    client_order,
                    order.venue_order,
                    account,
                    TradeId::new_checked(trade_id)?,
                    if order.delta > Decimal::ZERO {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    },
                    OrderType::Limit,
                    qty,
                    price,
                    dirty.currency,
                    LiquiditySide::NoLiquiditySide,
                    event_id,
                    at,
                    record.available_at,
                    false,
                    Some(order.position),
                    Some(money),
                    None,
                    causation_id,
                );

                if partial.is_some() {
                    order.filled = order
                        .filled
                        .checked_add(quantity)
                        .context("bond fill overflow")?;
                    let signed = if order.delta > Decimal::ZERO {
                        quantity
                    } else {
                        -quantity
                    };
                    order.delta = order
                        .delta
                        .checked_sub(signed)
                        .context("partial bond notification overflow")?;
                } else {
                    open.remove(order_id);
                }
                (
                    OrderEventAny::Filled(event),
                    Some(quote.clone()),
                    Some(dirty),
                )
            }
            _ => continue,
        };

        if receipt.revision > after {
            result.push(BondOrderNotification {
                revision: receipt.revision,
                financial_event_id: record.event_id.clone(),
                event,
                quote,
                dirty_consideration,
            });
        }
    }
    Ok(result)
}

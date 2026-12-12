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
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderType},
    events::{OrderAccepted, OrderCanceled, OrderEventAny, OrderExpired, OrderFilled},
    financial::{
        ExactMoney, FinancialAction, FinancialProjection, FinancialScope, PublishedBondQuote,
        QuantityUnit, TermsBook,
    },
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, TradeId,
        TraderId, VenueOrderId,
    },
    types::{Money, Price, Quantity},
};
use rust_decimal::Decimal;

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
    precision: u8,
}

fn stable_id<T: serde::Serialize>(value: &T) -> anyhow::Result<UUID4> {
    let digest = blake3::hash(&serde_json::to_vec(value)?);
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    Ok(UUID4::from_bytes(bytes))
}

pub(super) fn native_venue_order_id(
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
        after <= projection.revision(),
        "bond notification cursor is ahead of ledger"
    );
    let mut open: HashMap<String, OpenOrder> = HashMap::new();
    let mut result = Vec::new();

    for (record, receipt) in projection.committed_events() {
        anyhow::ensure!(
            record.scope.environment == "backtest" && record.scope.account == account.to_string(),
            "bond notification scope mismatch"
        );
        let at = record.effective_at;
        let event_id = stable_id(&("bond-native-event-v1", &record.scope, &record.event_id))?;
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
                        && key.3 == bond.id(),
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
                );
                anyhow::ensure!(
                    open.insert(
                        order_id.clone(),
                        OpenOrder {
                            key,
                            position: position.4,
                            venue_order,
                            delta: *delta,
                            precision: bond.price_increment().precision,
                        }
                    )
                    .is_none(),
                    "duplicate native bond acceptance"
                );
                (OrderEventAny::Accepted(event), None, None)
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
                );

                if partial.is_some() {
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

#[cfg(test)]
mod tests {
    use nautilus_core::UnixNanos;
    use nautilus_model::{
        financial::{
            CashAuthority, DatedTerms, FinancialEvent, FinancialScope, MarginRates, MoneyTerms,
            QuoteConvention,
        },
        identifiers::Symbol,
        instruments::Bond,
    };

    use super::*;

    #[rstest::rstest]
    fn moex_cash_schedule_native_bond_notifications_are_committed_replay_observations() {
        let currency = "RUB".parse().unwrap();
        let instrument: InstrumentId = "OFZ.MOEX".parse().unwrap();
        let book = TermsBook::new(vec![DatedTerms {
            id: "bond".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800),
                    nominal_currency: currency,
                    nominal_fx: None,
                },
            },
        }])
        .unwrap();
        let bond = Bond::new(
            instrument,
            Symbol::from("OFZ"),
            1_u64.into(),
            100_u64.into(),
            1_u64.into(),
            1_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let account = AccountId::from("MOEX-001");
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let trader = TraderId::from("TRADER-001");
        let strategy = StrategyId::from("STRATEGY-001");
        let client: Option<ClientId> = None;
        let key = |n: &str| {
            serde_json::to_string(&(trader, strategy, client, instrument, ClientOrderId::from(n)))
                .unwrap()
        };
        let pos = |n: &str| {
            serde_json::to_string(&(trader, strategy, client, instrument, PositionId::from(n)))
                .unwrap()
        };
        let fee = ExactMoney {
            currency,
            amount_nanos: 1_000_000_000,
        };
        let quote = PublishedBondQuote {
            instrument,
            terms_id: "bond".into(),
            trade_at: 2_u64.into(),
            settlement_at: 6_u64.into(),
            available_at: 2_u64.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let mut projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 3_000_000_000_000,
            }],
        )
        .unwrap();
        let event = |id: &str, rev: u64, at: u64, action: FinancialAction| FinancialEvent {
            scope: scope.clone(),
            event_id: id.into(),
            source_sha256: "c".repeat(64),
            effective_at: UnixNanos::from(at),
            available_at: UnixNanos::from(at),
            sequence: rev + 1,
            expected_revision: rev,
            action,
        };

        for (i, n) in ["fill", "cancel", "expire"].iter().enumerate() {
            projection
                .apply(
                    &book,
                    event(
                        &format!("bond-command:{n}"),
                        i as u64,
                        2,
                        FinancialAction::ReserveBondOrder {
                            order_id: key(n),
                            position_id: pos(n),
                            bond: bond.clone(),
                            limit: quote.clone(),
                            delta: Decimal::ONE,
                            fee_bound: fee,
                            expires_at: Some(5_u64.into()),
                        },
                    ),
                )
                .unwrap();
        }
        let fill = FinancialAction::ExecuteReservedBondOrder {
            order_id: key("fill"),
            trade_id: "trade-1".into(),
            quote: PublishedBondQuote {
                trade_at: 3_u64.into(),
                available_at: 3_u64.into(),
                clean_percent: Decimal::from(98),
                ..quote
            },
            commission: fee,
        };
        assert!(
            projection
                .apply(&book, event("stale", 0, 3, fill.clone()))
                .is_err()
        );
        projection
            .apply(&book, event("execution", 3, 3, fill))
            .unwrap();
        projection
            .apply(
                &book,
                event(
                    "cancellation",
                    4,
                    4,
                    FinancialAction::CancelBondOrder {
                        order_id: key("cancel"),
                    },
                ),
            )
            .unwrap();
        projection
            .advance_bond_deadline(&book, 5_u64.into())
            .unwrap();
        let observed = reconstruct(&projection, &book, account, 0).unwrap();
        assert_eq!(observed.len(), 6);
        assert!(matches!(observed[0].event, OrderEventAny::Accepted(_)));
        let OrderEventAny::Filled(fill) = &observed[3].event else {
            panic!("missing fill");
        };
        assert_eq!(fill.last_px.as_decimal(), Decimal::from(98));
        assert_eq!(fill.last_qty, Quantity::from(1));
        assert_eq!(
            observed[3].dirty_consideration.unwrap().amount_nanos,
            796_340_000_000
        );
        assert_eq!(
            observed[3].quote.as_ref().unwrap().settlement_at,
            UnixNanos::from(6_u64)
        );
        assert!(matches!(observed[4].event, OrderEventAny::Canceled(_)));
        assert!(matches!(observed[5].event, OrderEventAny::Expired(_)));
        assert_eq!(
            reconstruct(&projection, &book, account, 3).unwrap(),
            observed[3..]
        );
        assert_eq!(projection.balance(currency), Some(3_000_000_000_000));
        projection
            .advance_bond_deadline(&book, 6_u64.into())
            .unwrap();
        assert_eq!(projection.balance(currency), Some(2_202_660_000_000));
        assert_eq!(
            reconstruct(&projection, &book, account, 0).unwrap(),
            observed
        );
        let archive =
            nautilus_model::financial::capture_financial_archive(&projection, &book).unwrap();
        let (restored, restored_book) = nautilus_model::financial::restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope,
            CashAuthority::Calculated,
            projection.revision(),
        )
        .unwrap();
        assert_eq!(
            reconstruct(&restored, &restored_book, account, 0).unwrap(),
            observed
        );
    }
}

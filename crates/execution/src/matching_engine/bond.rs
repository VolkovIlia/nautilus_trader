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

//! Bond execution preflight and atomic simulated L3 liquidity consumption.
//! The caller must exclusively own the simulation book and financial ledger.
//! No live venue book mutation or native order events are authorized.

use anyhow::{Context, ensure};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::order::BookOrder,
    enums::{BookType, OrderSide},
    financial::{ExactMoney, FinancialAction, FinancialEvent, FinancialProjection, FinancialReceipt,
        PublishedBondQuote, QuantityUnit, ReservedBondOrder, TermsBook},
    identifiers::InstrumentId,
    orderbook::OrderBook,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

/// A snapshot observation, not an accepted or executed order.
#[derive(Clone, Debug, PartialEq)]
pub struct BondFillPreview {
    pub instrument: InstrumentId,
    pub side: OrderSide,
    pub clean_price: Price,
    pub quantity: Quantity,
    pub dirty_consideration: ExactMoney,
    pub commission: ExactMoney,
    pub observed_at: UnixNanos,
    pub book_timestamp: UnixNanos,
    pub book_sequence: u64,
    pub book_update_count: u64,
}

/// Preview a marketable, fully fillable, single-price limit order using native
/// OrderBook::simulate_fills. Multiple orders at one level may contribute;
/// multiple price levels and partial fills are not yet supported by the ledger.
///
/// # Errors
/// Rejects invalid identity, timestamps, book type, quote, lot, fee or collateral.
/// A lack of sufficient single-price liquidity returns None. Never changes the
/// book, the order, or the financial projection.
pub fn preview_limit_execution(
    depth: &OrderBook,
    order: &ReservedBondOrder,
    terms: &TermsBook,
    quote: &PublishedBondQuote,
    commission: ExactMoney,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<BondFillPreview>> {
    ensure!(depth.instrument_id == order.bond.id() && quote.instrument == depth.instrument_id
        && order.limit.instrument == depth.instrument_id, "bond book identity mismatch");
    ensure!(matches!(depth.book_type, BookType::L2_MBP | BookType::L3_MBO)
        && depth.update_count > 0 && !depth.ts_last.is_zero(), "published bond depth required");
    let age = now.as_u64().checked_sub(depth.ts_last.as_u64())
        .context("bond depth is from the future")?;
    ensure!(age <= max_age_ns, "stale bond book depth");
    if let (Some(bid), Some(ask)) = (depth.best_bid_price(), depth.best_ask_price()) {
        ensure!(bid < ask, "locked or crossed bond book");
    }
    ensure!(quote.trade_at == now && quote.available_at <= now && now >= order.limit.trade_at
        && order.expires_at.is_none_or(|at| now < at)
        && quote.trade_at < quote.settlement_at
        && quote.settlement_at == order.limit.settlement_at && quote.terms_id == order.limit.terms_id,
        "bond quote outside reserved order clocks or terms");
    ensure!(commission.currency == order.fee_bound.currency
        && commission.amount_nanos <= order.fee_bound.amount_nanos,
        "bond commission exceeds reservation");
    let side = if order.delta > Decimal::ZERO { OrderSide::Buy } else { OrderSide::Sell };
    let qty = order.delta.abs();
    order.bond.order_economics(terms, &order.limit, side, qty, order.fee_bound)?;
    let precision = order.bond.price_increment().precision;
    let limit = Price::from_decimal_dp(order.limit.clean_percent, precision)?;
    let quantity = Quantity::from_decimal_dp(qty, 0)?;
    ensure!(limit.as_decimal() == order.limit.clean_percent && quantity.as_decimal() == qty,
        "bond order precision mismatch");
    let fills = depth.simulate_fills(&BookOrder::new(side, limit, quantity, 1));
    let Some(&(price, _)) = fills.first() else { return Ok(None); };
    if fills.iter().any(|(px, _)| *px != price) {
        return Ok(None);
    }
    let total = fills.iter().try_fold(Decimal::ZERO, |sum, (_, size)| {
        sum.checked_add(size.as_decimal()).context("bond preview quantity overflow")
    })?;
    if total != qty { return Ok(None); }
    ensure!(quote.clean_percent == price.as_decimal(),
        "published execution quote differs from native book price");
    let dirty = order.bond.consideration(terms, quote, qty, QuantityUnit::Native)?.dirty()?;
    let required = if side == OrderSide::Buy { dirty.amount_nanos } else { 0 }
        .checked_add(commission.amount_nanos.max(0)).context("bond preview collateral overflow")?;
    ensure!(dirty.currency == order.reserved_cash.currency && required <= order.reserved_cash.amount_nanos,
        "bond preview exceeds reserved cash");
    Ok(Some(BondFillPreview {
        instrument: depth.instrument_id, side, clean_price: price, quantity,
        dirty_consideration: dirty, commission, observed_at: now,
        book_timestamp: depth.ts_last, book_sequence: depth.sequence,
        book_update_count: depth.update_count,
    }))
}

/// Commits one full-fill execution against an exclusively owned simulated L3
/// book and its calculated financial projection. L2 replay cannot distinguish
/// consumed individual orders from feed updates, so it is deliberately refused.
/// The caller must maintain the simulation book's source-update ownership; do
/// not use this with the authoritative historical feed or live order book.
///
/// # Errors
/// Any invalid execution, stale evidence, insufficient liquidity, or financial
/// admission error leaves both book and projection unchanged. Retrying an
/// already executed order is rejected without consuming additional liquidity.
pub fn execute_reserved_limit(
    depth: &mut OrderBook,
    projection: &mut FinancialProjection,
    terms: &TermsBook,
    event: FinancialEvent,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<(BondFillPreview, FinancialReceipt)>> {
    ensure!(event.scope.environment == "backtest" && depth.book_type == BookType::L3_MBO
        && event.effective_at == now && event.available_at == now,
        "bond execution requires an owned L3 simulation book on the current clock");
    let FinancialAction::ExecuteReservedBondOrder { order_id, quote, commission, .. } = &event.action
        else { anyhow::bail!("expected reserved bond execution event"); };
    let order = projection.reserved_bond_order(order_id).context("unknown reserved bond order")?;
    let Some(preview) = preview_limit_execution(depth, order, terms, quote, *commission,
        now, max_age_ns)? else { return Ok(None); };

    // Stage the exact FIFO reductions using the same native price-level order
    // iteration as simulate_fills. Never advance the source timestamp or
    // sequence: a simulated consumption must not make stale market data fresh.
    let mut remaining = preview.quantity.as_decimal();
    let mut changes = Vec::new();
    for resting in depth.get_orders_at_level(preview.clean_price, preview.side) {
        if remaining.is_zero() { break; }
        ensure!(resting.side == Some(preview.side.opposite())
            && resting.price == preview.clean_price && resting.size.is_positive()
            && resting.size.as_decimal().fract().is_zero(),
            "invalid bond resting depth");
        let taken = remaining.min(resting.size.as_decimal());
        let left = resting.size.as_decimal().checked_sub(taken).context("bond depth underflow")?;
        let size = Quantity::from_decimal_dp(left, resting.size.precision)?;
        ensure!(size.as_decimal() == left, "inexact remaining bond depth");
        changes.push(BookOrder { size, ..resting });
        remaining = remaining.checked_sub(taken).context("bond execution underflow")?;
    }
    ensure!(remaining.is_zero(), "bond FIFO depth differs from preview");
    let count = u64::try_from(changes.len()).context("bond depth change count overflow")?;
    depth.update_count.checked_add(count).context("bond book update count overflow")?;
    let mut staged = depth.clone();
    for resting in changes {
        if resting.size.is_zero() {
            staged.delete(resting, 0, depth.sequence, depth.ts_last);
        } else {
            staged.update(resting, 0, depth.sequence, depth.ts_last);
        }
    }
    // FinancialProjection::apply is transactional. Once it succeeds the only
    // remaining operation is an infallible move of the staged book.
    let receipt = projection.apply(terms, event)?;
    *depth = staged;
    Ok(Some((preview, receipt)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        financial::{CashAuthority, DatedTerms, FinancialScope, MarginRates, MoneyTerms, QuoteConvention},
        identifiers::Symbol, instruments::Bond,
    };

    #[test]
    fn everdeep_bond_matching_preview_uses_native_depth_without_consuming_it() {
        let currency = "RUB".parse().unwrap();
        let instrument: InstrumentId = "OFZ.MOEX".parse().unwrap();
        let terms = TermsBook::new(vec![DatedTerms {
            id: "bond".into(), instrument, effective_from: 1_u64.into(), effective_to: None,
            available_at: 1_u64.into(), source_sha256: "a".repeat(64), supersedes: None,
            money: MoneyTerms {
                currency, lot_size: Decimal::ONE, quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2), margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800), nominal_currency: currency, nominal_fx: None,
                },
            },
        }]).unwrap();
        let bond = Bond::new(instrument, Symbol::from("OFZ"), 1_u64.into(), 100_u64.into(),
            1_u64.into(), 1_u64.into(), 2, &terms).unwrap();
        let fee = ExactMoney { currency, amount_nanos: 1_000_000_000 };
        let limit = PublishedBondQuote {
            instrument, terms_id: "bond".into(), trade_at: 2_u64.into(),
            settlement_at: 6_u64.into(), available_at: 2_u64.into(),
            accrual_source_sha256: "b".repeat(64), clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let scope = FinancialScope { dataset: "fixture".into(), environment: "backtest".into(),
            account: "MOEX-001".into() };
        let mut projection = FinancialProjection::new(scope.clone(), CashAuthority::Calculated,
            vec![ExactMoney { currency, amount_nanos: 2_000_000_000_000 }]).unwrap();
        projection.apply(&terms, FinancialEvent {
            scope: scope.clone(), event_id: "order".into(), source_sha256: "c".repeat(64),
            effective_at: 2_u64.into(), available_at: 2_u64.into(), sequence: 1,
            expected_revision: 0, action: FinancialAction::ReserveBondOrder {
                order_id: "o".into(), position_id: "p".into(), bond: bond.clone(), limit: limit.clone(),
                delta: Decimal::from(2), fee_bound: fee, expires_at: Some(5_u64.into()),
            },
        }).unwrap();
        let order = projection.reserved_bond_order("o").unwrap();
        let mut depth = OrderBook::new(instrument, BookType::L3_MBO);
        depth.add(BookOrder::new(OrderSide::Buy, Price::from("97.00"), Quantity::from(3), 1),
            0, 1, 3_u64.into());
        depth.add(BookOrder::new(OrderSide::Sell, Price::from("98.00"), Quantity::from(1), 2),
            0, 2, 3_u64.into());
        let quote = PublishedBondQuote { trade_at: 3_u64.into(), available_at: 3_u64.into(),
            clean_percent: Decimal::from(98), ..limit };
        let now = UnixNanos::from(3_u64);
        assert!(preview_limit_execution(&depth, order, &terms, &quote, fee, now, 0).unwrap().is_none());
        depth.add(BookOrder::new(OrderSide::Sell, Price::from("99.00"), Quantity::from(1), 3),
            0, 3, now);
        assert!(preview_limit_execution(&depth, order, &terms, &quote, fee, now, 0).unwrap().is_none());
        depth.add(BookOrder::new(OrderSide::Sell, Price::from("98.00"), Quantity::from(3), 4),
            0, 4, now);
        // In L3, best_ask_size is the first resting order, not the level total.
        let level = Price::from("98.00");
        // BookOrder equality only compares IDs, so snapshot all economic fields.
        let snapshot = |book: &OrderBook| {
            book.get_orders_at_level(level, OrderSide::Buy).into_iter()
                .map(|o| (o.order_id, o.side, o.price, o.size)).collect::<Vec<_>>()
        };
        let before = snapshot(&depth);
        assert_eq!(before, vec![
            (2, Some(OrderSide::Sell), level, Quantity::from(1)),
            (4, Some(OrderSide::Sell), level, Quantity::from(3)),
        ]);
        let preview = preview_limit_execution(&depth, order, &terms, &quote, fee, now, 0)
            .unwrap().unwrap();
        assert_eq!(preview.clean_price, Price::from("98.00"));
        assert_eq!(preview.quantity, Quantity::from(2));
        assert_eq!(preview.dirty_consideration.amount_nanos, 1_592_680_000_000);
        assert_eq!(preview.book_sequence, 4);
        assert_eq!(depth.best_ask_size(), Some(Quantity::from(1)));
        assert_eq!(depth.get_quantity_at_level(level, OrderSide::Buy, 0), Quantity::from(4));
        assert_eq!(snapshot(&depth), before);
        assert_eq!(projection.revision(), 1);
        assert_eq!(projection.reserved_bond_order_cash(currency).unwrap(), 1_609_680_000_000);
        let incorrect = PublishedBondQuote { clean_percent: Decimal::from(99), ..quote.clone() };
        assert!(preview_limit_execution(&depth, order, &terms, &incorrect, fee, now, 0).is_err());
        let later = PublishedBondQuote { trade_at: 4_u64.into(), available_at: 4_u64.into(), ..quote.clone() };
        assert!(preview_limit_execution(&depth, order, &terms, &later, fee, 4_u64.into(), 0).is_err());
        let expired = PublishedBondQuote { trade_at: 5_u64.into(), available_at: 5_u64.into(), ..quote.clone() };
        assert!(preview_limit_execution(&depth, order, &terms, &expired, fee, 5_u64.into(), 2).is_err());
        let execution = FinancialEvent {
            scope: FinancialScope { dataset: "fixture".into(), environment: "backtest".into(),
                account: "MOEX-001".into() },
            event_id: "execute".into(), source_sha256: "d".repeat(64),
            effective_at: now, available_at: now, sequence: 2, expected_revision: 1,
            action: FinancialAction::ExecuteReservedBondOrder {
                order_id: "o".into(), trade_id: "trade".into(), quote, commission: fee,
            },
        };
        let stale = FinancialEvent { expected_revision: 0, ..execution.clone() };
        assert!(execute_reserved_limit(&mut depth, &mut projection, &terms, stale, now, 0).is_err());
        assert_eq!(projection.revision(), 1);
        assert_eq!(depth.best_ask_size(), Some(Quantity::from(1)));
        assert_eq!(depth.get_quantity_at_level(level, OrderSide::Buy, 0), Quantity::from(4));
        assert_eq!(snapshot(&depth), before);
        assert_eq!(depth.update_count, 4);
        let (_, receipt) = execute_reserved_limit(&mut depth, &mut projection, &terms,
            execution.clone(), now, 0).unwrap().unwrap();
        assert_eq!(receipt.revision, 2);
        assert!(projection.reserved_bond_order("o").is_none());
        assert_eq!(projection.reserved_bond_cash(currency).unwrap(), 1_593_680_000_000);
        assert_eq!(projection.balance(currency), Some(2_000_000_000_000));
        assert_eq!(depth.best_ask_size(), Some(Quantity::from(2)));
        assert_eq!(depth.get_quantity_at_level(level, OrderSide::Buy, 0), Quantity::from(2));
        assert_eq!(depth.get_quantity_at_level(Price::from("99.00"), OrderSide::Buy, 0), Quantity::from(1));
        let rest = depth.get_orders_at_level(Price::from("98.00"), OrderSide::Buy);
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].order_id, 4);
        assert_eq!(rest[0].size, Quantity::from(2));
        assert_eq!(depth.ts_last, now);
        assert_eq!(depth.sequence, 4);
        assert!(execute_reserved_limit(&mut depth, &mut projection, &terms,
            execution, now, 0).is_err());
        assert_eq!(depth.best_ask_size(), Some(Quantity::from(2)));
        assert_eq!(depth.get_quantity_at_level(level, OrderSide::Buy, 0), Quantity::from(2));
        assert_eq!(depth.get_quantity_at_level(Price::from("99.00"), OrderSide::Buy, 0), Quantity::from(1));
        projection.advance_bond_deadline(&terms, 6_u64.into()).unwrap();
        assert_eq!(projection.balance(currency), Some(406_320_000_000));
        assert_eq!(projection.position("p").unwrap().quantity(), Decimal::from(2));

        // Round trip: sell settled title against bid-side depth, not the asks.
        // An oversized sell must fail without reserving or consuming anything.
        let now = UnixNanos::from(7_u64);
        let settlement = UnixNanos::from(9_u64);
        let sell_limit = PublishedBondQuote {
            instrument, terms_id: "bond".into(), trade_at: now,
            settlement_at: settlement, available_at: now,
            accrual_source_sha256: "b".repeat(64), clean_percent: Decimal::from(96),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let reserve = |delta| FinancialEvent {
            scope: scope.clone(), event_id: "sell-order".into(),
            source_sha256: "e".repeat(64), effective_at: now, available_at: now,
            sequence: 4, expected_revision: 3,
            action: FinancialAction::ReserveBondOrder {
                order_id: "sell".into(), position_id: "p".into(), bond: bond.clone(),
                limit: sell_limit.clone(), delta, fee_bound: fee, expires_at: None,
            },
        };
        assert!(projection.apply(&terms, reserve(Decimal::from(-3))).is_err());
        assert_eq!(projection.revision(), 3);
        assert!(projection.reserved_bond_order("sell").is_none());
        projection.apply(&terms, reserve(Decimal::from(-1))).unwrap();
        let mut sell_depth = OrderBook::new(instrument, BookType::L3_MBO);
        sell_depth.add(BookOrder::new(OrderSide::Buy, Price::from("97.00"), Quantity::from(3), 10),
            0, 1, now);
        sell_depth.add(BookOrder::new(OrderSide::Sell, Price::from("98.00"), Quantity::from(1), 11),
            0, 2, now);
        let sale = FinancialEvent {
            scope, event_id: "sell-execution".into(), source_sha256: "f".repeat(64),
            effective_at: now, available_at: now, sequence: 5, expected_revision: 4,
            action: FinancialAction::ExecuteReservedBondOrder {
                order_id: "sell".into(), trade_id: "sell-trade".into(),
                quote: PublishedBondQuote { clean_percent: Decimal::from(97), ..sell_limit },
                commission: fee,
            },
        };
        let (preview, receipt) = execute_reserved_limit(&mut sell_depth, &mut projection,
            &terms, sale, now, 0).unwrap().unwrap();
        assert_eq!(receipt.revision, 5);
        assert_eq!(preview.side, OrderSide::Sell);
        assert_eq!(preview.dirty_consideration.amount_nanos, 788_340_000_000);
        assert_eq!(sell_depth.best_bid_size(), Some(Quantity::from(2)));
        assert_eq!(sell_depth.best_ask_size(), Some(Quantity::from(1)));
        assert_eq!(projection.position("p").unwrap().quantity(), Decimal::from(2));
        assert_eq!(projection.balance(currency), Some(406_320_000_000));
        projection.advance_bond_deadline(&terms, settlement).unwrap();
        assert_eq!(projection.position("p").unwrap().quantity(), Decimal::ONE);
        assert_eq!(projection.balance(currency), Some(1_193_660_000_000));
    }
}

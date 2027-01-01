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

//! Bond execution preflight and atomic simulated L1 and L3 liquidity consumption.
//! The caller must exclusively own the simulation book and financial ledger.
//! No live venue book mutation or native order events are authorized.

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{OrderBookDelta, QuoteTick, order::BookOrder},
    enums::{AccountType, BookAction, BookType, MarketStatus, OrderSide, RecordFlag},
    financial::{
        CashAuthority, CashOrderIntent, ExactMoney, FinancialAction, FinancialEvent,
        FinancialProjection, FinancialReceipt, FinancialScope, FuturesOrderIntent,
        FuturesOrderReservations, PublishedBondQuote, QuantityUnit, ReservedBondOrder, TermsBook,
    },
    identifiers::InstrumentId,
    instruments::{Bond, Instrument, InstrumentAny},
    orderbook::OrderBook,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

use super::OrderMatchingEngine;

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
/// `OrderBook::simulate_fills`. Multiple orders at one level may contribute;
/// this public preview requires the entire remaining order at one price.
///
/// # Errors
/// Returns an error if it encounters invalid identity, timestamps, book type, quote, lot, fee or
/// collateral. A lack of sufficient single-price liquidity returns None. Never changes the book,
/// the order, or the financial projection.
pub fn preview_limit_execution(
    depth: &OrderBook,
    order: &ReservedBondOrder,
    terms: &TermsBook,
    quote: &PublishedBondQuote,
    commission: ExactMoney,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<BondFillPreview>> {
    anyhow::ensure!(
        matches!(depth.book_type, BookType::L2_MBP | BookType::L3_MBO),
        "published bond depth required"
    );
    preview_limit_quantity(
        depth,
        order,
        terms,
        quote,
        commission,
        order.delta.abs(),
        now,
        max_age_ns,
    )
}

#[expect(clippy::too_many_arguments)]
fn preview_limit_quantity(
    depth: &OrderBook,
    order: &ReservedBondOrder,
    terms: &TermsBook,
    quote: &PublishedBondQuote,
    commission: ExactMoney,
    qty: Decimal,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<BondFillPreview>> {
    anyhow::ensure!(
        qty > Decimal::ZERO && qty <= order.delta.abs(),
        "invalid bond execution quantity"
    );
    anyhow::ensure!(
        depth.instrument_id == order.bond.id()
            && quote.instrument == depth.instrument_id
            && order.limit.instrument == depth.instrument_id,
        "bond book identity mismatch"
    );
    anyhow::ensure!(
        depth.update_count > 0 && !depth.ts_last.is_zero(),
        "published bond depth required"
    );
    let age = now
        .as_u64()
        .checked_sub(depth.ts_last.as_u64())
        .context("bond depth is from the future")?;
    anyhow::ensure!(age <= max_age_ns, "stale bond book depth");
    if let (Some(bid), Some(ask)) = (depth.best_bid_price(), depth.best_ask_price()) {
        anyhow::ensure!(bid < ask, "locked or crossed bond book");
    }
    anyhow::ensure!(
        quote.trade_at == now
            && quote.available_at <= now
            && now >= order.limit.trade_at
            && order.expires_at.is_none_or(|at| now < at)
            && quote.trade_at < quote.settlement_at
            && quote.settlement_at == order.limit.settlement_at
            && quote.terms_id == order.limit.terms_id,
        "bond quote outside reserved order clocks or terms"
    );
    anyhow::ensure!(
        commission.currency == order.fee_bound.currency
            && commission.amount_nanos <= order.fee_bound.amount_nanos,
        "bond commission exceeds reservation"
    );
    let side = if order.delta > Decimal::ZERO {
        OrderSide::Buy
    } else {
        OrderSide::Sell
    };
    order
        .bond
        .order_economics(terms, &order.limit, side, qty, order.fee_bound)?;
    let precision = order.bond.price_increment().precision;
    let limit = Price::from_decimal_dp(order.limit.clean_percent, precision)?;
    let quantity = Quantity::from_decimal_dp(qty, 0)?;
    anyhow::ensure!(
        limit.as_decimal() == order.limit.clean_percent && quantity.as_decimal() == qty,
        "bond order precision mismatch"
    );
    let fills = depth.simulate_fills(&BookOrder::new(side, limit, quantity, 1));
    let Some(&(price, _)) = fills.first() else {
        return Ok(None);
    };

    if fills.iter().any(|(px, _)| *px != price) {
        return Ok(None);
    }
    let total = fills.iter().try_fold(Decimal::ZERO, |sum, (_, size)| {
        sum.checked_add(size.as_decimal())
            .context("bond preview quantity overflow")
    })?;

    if total != qty {
        return Ok(None);
    }
    anyhow::ensure!(
        quote.clean_percent == price.as_decimal(),
        "published execution quote differs from native book price"
    );
    let dirty = order
        .bond
        .consideration(terms, quote, qty, QuantityUnit::Native)?
        .dirty()?;
    let required = if side == OrderSide::Buy {
        dirty.amount_nanos
    } else {
        0
    }
    .checked_add(commission.amount_nanos.max(0))
    .context("bond preview collateral overflow")?;
    anyhow::ensure!(
        dirty.currency == order.reserved_cash.currency
            && required <= order.reserved_cash.amount_nanos,
        "bond preview exceeds reserved cash"
    );
    Ok(Some(BondFillPreview {
        instrument: depth.instrument_id,
        side,
        clean_price: price,
        quantity,
        dirty_consideration: dirty,
        commission,
        observed_at: now,
        book_timestamp: depth.ts_last,
        book_sequence: depth.sequence,
        book_update_count: depth.update_count,
    }))
}

/// Commits one full or explicitly sized partial execution against an owned simulated L3
/// book and its calculated financial projection. L2 replay cannot distinguish
/// consumed individual orders from feed updates, so it is deliberately refused.
/// The caller must maintain the simulation book's source-update ownership; do
/// not use this with the authoritative historical feed or live order book.
///
/// # Errors
/// Returns an error if the execution is invalid, evidence is stale, liquidity is insufficient, or
/// financial admission error leaves both book and projection unchanged. Retrying an already
/// executed order is rejected without consuming additional liquidity.
pub fn execute_reserved_limit(
    depth: &mut OrderBook,
    projection: &mut FinancialProjection,
    terms: &TermsBook,
    event: FinancialEvent,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<(BondFillPreview, FinancialReceipt)>> {
    anyhow::ensure!(
        event.scope.environment == "backtest"
            && depth.book_type == BookType::L3_MBO
            && event.effective_at == now
            && event.available_at == now,
        "bond execution requires an owned L3 simulation book on the current clock"
    );
    let Some(preview) =
        preview_reserved_execution(depth, projection, terms, &event, now, max_age_ns)?
    else {
        return Ok(None);
    };
    let staged =
        stage_fifo_consumption(depth, preview.side, preview.clean_price, preview.quantity)?;
    // FinancialProjection::apply is transactional. Once it succeeds the only
    // remaining operation is an infallible move of the staged book.
    let revision = projection.revision();
    let receipt = projection.apply(terms, event)?;
    anyhow::ensure!(
        receipt.revision > revision,
        "duplicate bond execution cannot consume liquidity"
    );
    *depth = staged;
    Ok(Some((preview, receipt)))
}

fn preview_reserved_execution(
    depth: &OrderBook,
    projection: &FinancialProjection,
    terms: &TermsBook,
    event: &FinancialEvent,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<BondFillPreview>> {
    let (order_id, quote, commission, partial) = match &event.action {
        FinancialAction::ExecuteReservedBondOrder {
            order_id,
            quote,
            commission,
            ..
        } => (order_id, quote, commission, None),
        FinancialAction::PartiallyExecuteReservedBondOrder {
            order_id,
            quote,
            commission,
            quantity,
            ..
        } => (order_id, quote, commission, Some(*quantity)),
        _ => anyhow::bail!("expected reserved bond execution event"),
    };
    let order = projection
        .reserved_bond_order(order_id)
        .context("unknown reserved bond order")?;
    anyhow::ensure!(
        partial.is_none_or(|qty| qty < order.delta.abs()),
        "partial quantity must leave a remainder"
    );

    if depth.book_type == BookType::L1_MBP {
        anyhow::ensure!(
            commission.amount_nanos >= 0
                && order.limit.accrued_per_bond == quote.accrued_per_bond
                && order.limit.accrual_source_sha256 == quote.accrual_source_sha256,
            "sandbox bond fee or accrual mismatch"
        );
    }
    preview_limit_quantity(
        depth,
        order,
        terms,
        quote,
        *commission,
        partial.unwrap_or(order.delta.abs()),
        now,
        max_age_ns,
    )
}

// Only real quote updates can authorize a sandbox fill. Trade ticks and
// synthetic bar updates may also change the engine's public L1 book.
#[derive(Clone, Debug, Default)]
pub(super) struct BondQuoteLiquidity {
    last: Option<QuoteTick>,
    update: Option<u64>,
    bid_used: Decimal,
    ask_used: Decimal,
    owner: Option<FinancialScope>,
}

impl BondQuoteLiquidity {
    fn observe(&mut self, quote: &QuoteTick, update: u64) {
        if let Some(last) = self.last {
            if quote.ts_event <= last.ts_event {
                return;
            }
            // A refresh at the same price does not prove replenishment.
            if quote.bid_price != last.bid_price {
                self.bid_used = Decimal::ZERO;
            }

            if quote.ask_price != last.ask_price {
                self.ask_used = Decimal::ZERO;
            }
        }
        self.last = Some(*quote);
        self.update = Some(update);
    }

    pub(super) fn invalidate(&mut self) {
        self.update = None;
    }
}

/// Executable L1 bond liquidity for a single backtest route.
/// Repeated prices retain consumption independently on each side.
#[derive(Clone, Debug)]
pub struct BondQuoteReplay {
    bond: Bond,
    book: OrderBook,
    liquidity: BondQuoteLiquidity,
}

impl BondQuoteReplay {
    #[must_use]
    pub fn new(bond: Bond) -> Self {
        Self {
            book: OrderBook::new(bond.id(), BookType::L1_MBP),
            bond,
            liquidity: BondQuoteLiquidity::default(),
        }
    }

    #[must_use]
    pub const fn book(&self) -> &OrderBook {
        &self.book
    }

    #[must_use]
    pub fn last_available(&self) -> Option<UnixNanos> {
        self.liquidity.last.map(|tick| tick.ts_init)
    }

    /// # Errors
    /// Returns an error if identity, contract, grid or source chronology is invalid.
    pub fn apply_quote(&mut self, tick: &QuoteTick, now: UnixNanos) -> anyhow::Result<()> {
        self.bond.validate_quote(tick)?;
        anyhow::ensure!(
            self.bond.ts_init() <= tick.ts_init
                && tick.ts_init <= now
                && self.liquidity.last.is_none_or(
                    |last| tick.ts_event > last.ts_event && tick.ts_init >= last.ts_init
                ),
            "invalid bond quote replay chronology"
        );
        let update = self
            .book
            .update_count
            .checked_add(1)
            .context("bond quote count overflow")?;
        let mut next = self.liquidity.clone();
        next.observe(tick, update);
        self.install(next)
    }

    /// Clear observations and consumption for a new run.
    pub fn reset(&mut self) {
        *self = Self::new(self.bond.clone());
    }

    fn install(&mut self, next: BondQuoteLiquidity) -> anyhow::Result<()> {
        let mut tick = next.last.context("missing bond quote")?;
        let remaining = |size: Quantity, used: Decimal| {
            Quantity::from_decimal_dp(
                (size.as_decimal() - used).max(Decimal::ZERO),
                size.precision,
            )
        };
        tick.bid_size = remaining(tick.bid_size, next.bid_used)?;
        tick.ask_size = remaining(tick.ask_size, next.ask_used)?;
        let mut book = OrderBook::new(self.bond.id(), BookType::L1_MBP);
        book.update_quote_tick(&tick)?;
        // Consumption changes executable quantities without advancing source metadata.
        book.sequence = next.update.context("missing bond quote sequence")?;
        book.update_count = book.sequence;
        self.book = book;
        self.liquidity = next;
        Ok(())
    }

    /// Execute against the current observation and commit the ledger and volume together.
    ///
    /// # Errors
    /// Returns an error if the scope, clock, quote or financial evidence is inconsistent.
    pub fn execute(
        &mut self,
        projection: &mut FinancialProjection,
        terms: &TermsBook,
        event: FinancialEvent,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<(BondFillPreview, FinancialReceipt)>> {
        anyhow::ensure!(
            event.scope.environment == "backtest"
                && projection.scope() == &event.scope
                && projection.cash_authority() == CashAuthority::Calculated
                && self
                    .liquidity
                    .owner
                    .as_ref()
                    .is_none_or(|scope| scope == &event.scope)
                && self.last_available() == Some(now)
                && event.effective_at == now
                && event.available_at == now
                && max_age_ns <= 120_000_000_000,
            "invalid bond quote replay scope or clock"
        );
        let order_id = match &event.action {
            FinancialAction::ExecuteReservedBondOrder { order_id, .. }
            | FinancialAction::PartiallyExecuteReservedBondOrder { order_id, .. } => order_id,
            _ => anyhow::bail!("expected reserved bond execution event"),
        };
        let reservation = projection
            .reserved_bond_order(order_id)
            .context("missing bond quote reservation")?;
        anyhow::ensure!(
            reservation.bond == self.bond,
            "bond quote replay contract mismatch"
        );

        if reservation.limit.trade_at >= now {
            return Ok(None);
        }
        let Some(preview) =
            preview_reserved_execution(&self.book, projection, terms, &event, now, max_age_ns)?
        else {
            return Ok(None);
        };
        let mut staged = self.clone();
        let mut next = self.liquidity.clone();
        next.owner = Some(event.scope.clone());
        let used = match preview.side {
            OrderSide::Buy => &mut next.ask_used,
            OrderSide::Sell => &mut next.bid_used,
        };
        *used = used
            .checked_add(preview.quantity.as_decimal())
            .context("bond quote quantity overflow")?;
        staged.install(next)?;
        let revision = projection.revision();
        let receipt = projection.apply(terms, event)?;
        anyhow::ensure!(
            receipt.revision > revision,
            "duplicate bond quote execution"
        );
        *self = staged;
        Ok(Some((preview, receipt)))
    }
}

impl OrderMatchingEngine {
    /// Refresh the observation times of an unchanged sandbox bond contract.
    /// Keep consumed volume and the financial owner across republication.
    ///
    /// # Errors
    /// Returns an error if the engine, contract or publication time is incompatible.
    pub fn refresh_sandbox_bond(&mut self, next: Bond) -> anyhow::Result<()> {
        let InstrumentAny::Bond(current) = &self.instrument else {
            anyhow::bail!("expected bond engine");
        };
        anyhow::ensure!(
            self.account_type == AccountType::Cash
                && self.book_type == BookType::L1_MBP
                && next.is_republication_of(current)
                && next.ts_init() <= self.clock.borrow().timestamp_ns(),
            "incompatible sandbox bond refresh"
        );

        if next != *current {
            self.instrument = InstrumentAny::Bond(next);

            if let Some(state) = self.bond_liquidity.as_mut() {
                state.invalidate();
            }
        }
        Ok(())
    }

    pub(super) fn observe_bond_quote(&mut self, quote: &QuoteTick) {
        let InstrumentAny::Bond(bond) = &self.instrument else {
            return;
        };

        if bond.validate_quote(quote).is_err() {
            return;
        }
        let state = self.bond_liquidity.get_or_insert_default();
        state.observe(quote, self.book.update_count);
    }

    /// Return the current executable L1 source while the market and book still match.
    #[must_use]
    pub fn sandbox_bond_quote(&self) -> Option<QuoteTick> {
        let state = self.bond_liquidity.as_ref()?;
        if self.market_status == MarketStatus::Open && state.update == Some(self.book.update_count)
        {
            state.last
        } else {
            None
        }
    }

    /// Unconsumed units on the executable side of this exact L1 observation.
    /// A smaller refresh at the same price cannot replenish used liquidity.
    #[must_use]
    pub fn sandbox_bond_available_quantity(
        &self,
        tick: &QuoteTick,
        side: OrderSide,
    ) -> Option<Decimal> {
        if self.sandbox_bond_quote().as_ref() != Some(tick) {
            return None;
        }
        let state = self.bond_liquidity.as_ref()?;
        let (size, used) = match side {
            OrderSide::Buy => (tick.ask_size, state.ask_used),
            OrderSide::Sell => (tick.bid_size, state.bid_used),
        };
        Some(size.as_decimal().checked_sub(used)?.max(Decimal::ZERO))
    }

    /// Matches a reserved sandbox order against the latest observed L1 quote.
    /// The caller owns a single calculated ledger and advances its settlement
    /// deadlines. This leaves public market data untouched.
    ///
    /// # Errors
    /// Returns an error if scope, clock, quote provenance or reservation is invalid.
    pub fn execute_sandbox_bond_limit(
        &mut self,
        projection: &mut FinancialProjection,
        terms: &TermsBook,
        event: FinancialEvent,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<(BondFillPreview, FinancialReceipt)>> {
        let InstrumentAny::Bond(bond) = &self.instrument else {
            anyhow::bail!("expected bond engine");
        };
        let clock = self.clock.borrow().timestamp_ns();
        let now = event.effective_at;
        let state = self
            .bond_liquidity
            .as_mut()
            .context("missing sandbox bond quote")?;
        let tick = state.last.context("missing sandbox bond tick")?;
        anyhow::ensure!(
            event.scope.environment == "sandbox"
                && projection.scope() == &event.scope
                && state
                    .owner
                    .as_ref()
                    .is_none_or(|scope| scope == &event.scope)
                && projection.cash_authority() == CashAuthority::Calculated
                && self.account_type == AccountType::Cash
                && self.market_status == MarketStatus::Open
                && self.book_type == BookType::L1_MBP
                && state.update == Some(self.book.update_count)
                && tick.ts_init <= now
                && now == event.available_at
                && now <= clock
                && (1..=120_000_000_000).contains(&max_age_ns)
                && clock.as_u64().saturating_sub(tick.ts_event.as_u64()) <= max_age_ns,
            "invalid sandbox bond scope, clock or quote"
        );
        let order_id = match &event.action {
            FinancialAction::ExecuteReservedBondOrder { order_id, .. }
            | FinancialAction::PartiallyExecuteReservedBondOrder { order_id, .. } => order_id,
            _ => anyhow::bail!("expected reserved bond execution event"),
        };
        let order = projection
            .reserved_bond_order(order_id)
            .context("unknown sandbox bond order")?;
        anyhow::ensure!(
            bond.is_republication_of(&order.bond)
                && bond.ts_init() <= now
                && projection.is_single_currency_bond_book(order.reserved_cash.currency)
                && order.expires_at.is_none_or(|at| clock < at),
            "sandbox bond reservation mismatch"
        );
        bond.validate_definition(terms)?;
        let Some(preview) =
            preview_reserved_execution(&self.book, projection, terms, &event, now, max_age_ns)?
        else {
            return Ok(None);
        };
        let (used, displayed) = if preview.side == OrderSide::Buy {
            (&mut state.ask_used, tick.ask_size)
        } else {
            (&mut state.bid_used, tick.bid_size)
        };
        let total = used
            .checked_add(preview.quantity.as_decimal())
            .context("sandbox bond quantity overflow")?;

        if total > displayed.as_decimal() {
            return Ok(None);
        }
        // Preview can span a deadline on another reservation in this wallet.
        // Leave both displayed quantity and collateral intact until it is processed.
        let commit_at = self.clock.borrow().timestamp_ns();
        anyhow::ensure!(
            clock <= commit_at
                && projection
                    .next_bond_deadline()
                    .is_none_or(|at| commit_at < at),
            "sandbox bond deadline elapsed before execution"
        );
        anyhow::ensure!(
            commit_at.as_u64().saturating_sub(tick.ts_event.as_u64()) <= max_age_ns,
            "sandbox bond quote expired before execution"
        );
        let revision = projection.revision();
        let receipt = projection.apply(terms, event)?;
        anyhow::ensure!(
            receipt.revision > revision,
            "duplicate sandbox bond execution"
        );
        *used = total;
        state
            .owner
            .get_or_insert_with(|| projection.scope().clone());
        Ok(Some((preview, receipt)))
    }
}

// Shared by bond and futures execution. This never updates the original book
// or source clock; the financial admission must succeed before the swap.
fn stage_fifo_consumption(
    depth: &OrderBook,
    side: OrderSide,
    price: Price,
    quantity: Quantity,
) -> anyhow::Result<OrderBook> {
    // Stage the exact FIFO reductions using the same native price-level order
    // iteration as simulate_fills. Never advance the source timestamp or
    // sequence: a simulated consumption must not make stale market data fresh.
    let mut remaining = quantity.as_decimal();
    let mut changes = Vec::new();

    for resting in depth.get_orders_at_level(price, side) {
        if remaining.is_zero() {
            break;
        }
        anyhow::ensure!(
            resting.side == Some(side.opposite())
                && resting.price == price
                && resting.size.is_positive()
                && resting.size.as_decimal().fract().is_zero(),
            "invalid L3 resting depth"
        );
        let taken = remaining.min(resting.size.as_decimal());
        let left = resting
            .size
            .as_decimal()
            .checked_sub(taken)
            .context("L3 depth underflow")?;
        let size = Quantity::from_decimal_dp(left, resting.size.precision)?;
        anyhow::ensure!(size.as_decimal() == left, "inexact remaining L3 depth");
        changes.push(BookOrder { size, ..resting });
        remaining = remaining
            .checked_sub(taken)
            .context("L3 execution underflow")?;
    }
    anyhow::ensure!(remaining.is_zero(), "L3 FIFO depth differs from preview");
    let count = u64::try_from(changes.len()).context("L3 depth change count overflow")?;
    depth
        .update_count
        .checked_add(count)
        .context("L3 book update count overflow")?;
    let mut staged = depth.clone();

    for resting in changes {
        if resting.size.is_zero() {
            staged.delete(resting, 0, depth.sequence, depth.ts_last);
        } else {
            staged.update(resting, 0, depth.sequence, depth.ts_last);
        }
    }
    Ok(staged)
}

/// Native futures match observation in quotation points, not monetary notional.
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesFillPreview {
    pub instrument: InstrumentId,
    pub price: Price,
    pub quantity: Quantity,
    pub side: OrderSide,
    pub source_sequence: u64,
}

/// Full-fill, single-level futures execution. Stage both depth and the
/// financial reservation owner; a failed collateral or evidence check cannot
/// consume historical liquidity. No native `OrderFilled` is dispatched here.
///
/// # Errors
/// Returns an error if it encounters stale depth, invalid price/quantity, non-isolated ledger,
/// incorrect execution evidence and insufficient collateral.
#[expect(
    clippy::too_many_arguments,
    reason = "the reservation, book, terms, clearing evidence, and clock are independently scoped"
)]
pub fn execute_reserved_futures_limit(
    depth: &mut OrderBook,
    reservations: &mut FuturesOrderReservations,
    projection: &mut FinancialProjection,
    terms: &TermsBook,
    order_id: &str,
    event: FinancialEvent,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<(FuturesFillPreview, FinancialReceipt)>> {
    execute_futures_quantity(
        depth,
        reservations,
        projection,
        terms,
        order_id,
        event,
        now,
        max_age_ns,
        false,
    )
}

/// Execute the best available single-level slice, retaining the remaining order.
///
/// # Errors
/// Returns an error if the operation encounters invalid quotes, reservation terms, fill quantities,
/// or clearing evidence.
#[expect(
    clippy::too_many_arguments,
    reason = "the reservation, book, terms, clearing evidence, and clock are independently scoped"
)]
pub fn execute_reserved_futures_slice(
    depth: &mut OrderBook,
    reservations: &mut FuturesOrderReservations,
    projection: &mut FinancialProjection,
    terms: &TermsBook,
    order_id: &str,
    event: FinancialEvent,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<(FuturesFillPreview, FinancialReceipt)>> {
    execute_futures_quantity(
        depth,
        reservations,
        projection,
        terms,
        order_id,
        event,
        now,
        max_age_ns,
        true,
    )
}

#[expect(clippy::too_many_arguments)]
fn execute_futures_quantity(
    depth: &mut OrderBook,
    reservations: &mut FuturesOrderReservations,
    projection: &mut FinancialProjection,
    terms: &TermsBook,
    order_id: &str,
    event: FinancialEvent,
    now: UnixNanos,
    max_age_ns: u64,
    partial: bool,
) -> anyhow::Result<Option<(FuturesFillPreview, FinancialReceipt)>> {
    let order = reservations
        .order(order_id)
        .context("unknown futures reservation")?;
    let Some(preview) = preview_futures_quantity(depth, order, now, max_age_ns, partial, None)?
    else {
        return Ok(None);
    };
    let FinancialAction::Fill {
        price: event_price, ..
    } = &event.action
    else {
        anyhow::bail!("expected futures fill evidence");
    };
    anyhow::ensure!(
        *event_price == preview.price.as_decimal(),
        "futures fill evidence differs from executable price"
    );
    let staged = stage_fifo_consumption(depth, preview.side, preview.price, preview.quantity)?;
    let FinancialAction::Fill { delta, .. } = &event.action else {
        unreachable!()
    };
    anyhow::ensure!(
        delta.abs() == preview.quantity.as_decimal(),
        "futures evidence quantity differs from preview"
    );
    let is_slice = preview.quantity.as_decimal() < order.quantity;
    let receipt = if is_slice {
        reservations.execute_partial(projection, terms, order_id, event, now)?
    } else {
        reservations.execute(projection, terms, order_id, event, now)?
    };
    *depth = staged;
    Ok(Some((preview, receipt)))
}

/// Read-only native futures preflight, without soliciting fee evidence or consuming liquidity.
/// # Errors
/// Returns an error if it encounters invalid depth, order precision, clock or arithmetic.
pub fn preview_reserved_futures_limit(
    depth: &OrderBook,
    order: &FuturesOrderIntent,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<FuturesFillPreview>> {
    preview_futures_quantity(depth, order, now, max_age_ns, false, None)
}

/// Best-level marketable slice, without requiring full order liquidity.
///
/// # Errors
/// Returns an error if the operation encounters invalid depth, quotes, fees, or quantities outside
/// the reservation.
pub fn preview_reserved_futures_slice(
    depth: &OrderBook,
    order: &FuturesOrderIntent,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<FuturesFillPreview>> {
    preview_futures_quantity(depth, order, now, max_age_ns, true, None)
}

fn preview_futures_quantity(
    depth: &OrderBook,
    order: &FuturesOrderIntent,
    now: UnixNanos,
    max_age_ns: u64,
    partial: bool,
    require_full_lots: Option<Decimal>,
) -> anyhow::Result<Option<FuturesFillPreview>> {
    use nautilus_model::financial::Side;
    anyhow::ensure!(
        depth.instrument_id == order.instrument
            && depth.book_type == BookType::L3_MBO
            && depth.update_count > 0
            && !depth.ts_last.is_zero()
            && now < order.expires_at,
        "invalid futures executable depth or order clock"
    );
    let age = now
        .as_u64()
        .checked_sub(depth.ts_last.as_u64())
        .context("future-dated depth")?;
    anyhow::ensure!(age <= max_age_ns, "stale futures depth");
    if let (Some(bid), Some(ask)) = (depth.best_bid_price(), depth.best_ask_price()) {
        anyhow::ensure!(bid < ask, "locked or crossed futures book");
    }
    let side = match order.side {
        Side::Buy => OrderSide::Buy,
        Side::Sell => OrderSide::Sell,
    };
    let best = if side == OrderSide::Buy {
        depth.best_ask_price()
    } else {
        depth.best_bid_price()
    };
    let Some(price) = best else {
        return Ok(None);
    };

    if (side == OrderSide::Buy && price.as_decimal() > order.limit)
        || (side == OrderSide::Sell && price.as_decimal() < order.limit)
    {
        return Ok(None);
    }
    let quantity = Quantity::from_decimal_dp(order.quantity, 0)?;
    anyhow::ensure!(
        quantity.as_decimal() == order.quantity && quantity.is_positive(),
        "futures matching requires whole native contracts"
    );
    let limit = Price::from_decimal_dp(order.limit, price.precision)?;
    anyhow::ensure!(limit.as_decimal() == order.limit, "inexact futures limit");
    let fills = depth.simulate_fills(&BookOrder::new(side, limit, quantity, 1));
    if fills.is_empty() || (!partial && fills.iter().any(|(px, _)| *px != price)) {
        return Ok(None);
    }

    if let Some(lot) = require_full_lots {
        // Depth is consumed FIFO at one price at a time. A fractional lot
        // left at a better price cannot be skipped to reach a worse price.
        let mut available = Decimal::ZERO;

        for level in fills.chunk_by(|a, b| a.0 == b.0) {
            for (_, size) in level {
                available = available
                    .checked_add(size.as_decimal())
                    .context("bond FOK depth overflow")?;
            }

            if !available
                .checked_rem(lot)
                .context("invalid bond lot size")?
                .is_zero()
            {
                return Ok(None);
            }
        }

        if available != order.quantity {
            return Ok(None);
        }
    }
    let total = fills.iter().take_while(|(px, _)| *px == price).try_fold(
        Decimal::ZERO,
        |sum, (_, size)| {
            sum.checked_add(size.as_decimal())
                .context("futures fill quantity overflow")
        },
    )?;

    if total.is_zero() || (!partial && total != order.quantity) {
        return Ok(None);
    }
    anyhow::ensure!(
        total <= order.quantity && total.fract().is_zero(),
        "invalid futures best-level slice"
    );
    let quantity = Quantity::from_decimal_dp(total, 0)?;
    anyhow::ensure!(
        quantity.as_decimal() == total,
        "inexact futures slice quantity"
    );
    Ok(Some(FuturesFillPreview {
        instrument: order.instrument,
        price,
        quantity,
        side,
        source_sequence: depth.sequence,
    }))
}

/// Preview a forced reduction of a retained futures cycle against the best
/// executable level. A preview is not permission to liquidate: the financial
/// owner must independently validate the cash maintenance breach.
///
/// # Errors
/// Returns an error if it encounters invalid depth, chronology, position, or native quantity.
pub fn preview_cash_futures_liquidation(
    depth: &OrderBook,
    projection: &FinancialProjection,
    terms: &TermsBook,
    position_id: &str,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<FuturesFillPreview>> {
    use nautilus_model::financial::PositionTreatment;
    let position = projection
        .position(position_id)
        .context("missing liquidation position")?;
    anyhow::ensure!(
        position.instrument() == depth.instrument_id
            && matches!(
                position.treatment(),
                PositionTreatment::Futures(_)
                    | PositionTreatment::MarginedOption(_)
                    | PositionTreatment::Spot
                    | PositionTreatment::PremiumOption
                    | PositionTreatment::Bond
            ),
        "liquidation position differs from supported depth"
    );
    let remaining = if position.treatment() == PositionTreatment::Bond {
        projection.available_bond_title(position_id)?
    } else {
        position.quantity()
    };

    if remaining.is_zero() {
        return Ok(None);
    }
    anyhow::ensure!(
        depth.book_type == BookType::L3_MBO && depth.update_count > 0 && !depth.ts_last.is_zero(),
        "published futures liquidation depth required"
    );
    let age = now
        .as_u64()
        .checked_sub(depth.ts_last.as_u64())
        .context("future-dated depth")?;
    anyhow::ensure!(age <= max_age_ns, "stale futures liquidation depth");
    if let (Some(bid), Some(ask)) = (depth.best_bid_price(), depth.best_ask_price()) {
        anyhow::ensure!(bid < ask, "locked or crossed futures book");
    }
    let side = if remaining.is_sign_negative() {
        OrderSide::Buy
    } else {
        OrderSide::Sell
    };
    let best = if side == OrderSide::Buy {
        depth.best_ask_price()
    } else {
        depth.best_bid_price()
    };
    let Some(price) = best else {
        return Ok(None);
    };
    let dated = terms.resolve(depth.instrument_id, now, now)?;
    let lot = dated.money.lot_size;
    anyhow::ensure!(
        lot > Decimal::ZERO && lot.fract().is_zero() && remaining.abs().fract().is_zero(),
        "invalid whole-contract liquidation lot"
    );
    let remaining = if position.treatment() == PositionTreatment::Bond {
        remaining
            .checked_sub(
                remaining
                    .checked_rem(lot)
                    .context("free bond lot remainder")?,
            )
            .context("free bond lot rounding")?
    } else {
        anyhow::ensure!(
            remaining
                .abs()
                .checked_rem(lot)
                .is_some_and(|r| r.is_zero()),
            "invalid whole-contract liquidation lot"
        );
        remaining
    };

    if remaining.is_zero() {
        return Ok(None);
    }
    let requested = Quantity::from_decimal_dp(remaining.abs(), 0)?;
    anyhow::ensure!(
        requested.as_decimal() == remaining.abs() && requested.is_positive(),
        "inexact futures liquidation quantity"
    );
    let fills = depth.simulate_fills(&BookOrder::new(side, price, requested, 1));
    let total = fills.iter().take_while(|(px, _)| *px == price).try_fold(
        Decimal::ZERO,
        |sum, (_, size)| {
            sum.checked_add(size.as_decimal())
                .context("liquidation depth overflow")
        },
    )?;
    anyhow::ensure!(
        total <= remaining.abs() && total.fract().is_zero(),
        "invalid futures liquidation depth quantity"
    );
    let remainder = total
        .checked_rem(lot)
        .context("liquidation lot remainder")?;
    let total = total
        .checked_sub(remainder)
        .context("liquidation lot rounding")?;

    if total.is_zero() {
        return Ok(None);
    }
    let quantity = Quantity::from_decimal_dp(total, 0)?;
    anyhow::ensure!(quantity.as_decimal() == total, "inexact liquidation slice");
    Ok(Some(FuturesFillPreview {
        instrument: depth.instrument_id,
        price,
        quantity,
        side,
        source_sequence: depth.sequence,
    }))
}

/// Execute one sourced forced reduction against actual L3 liquidity.
/// The executable book changes only after the risk owner commits the fill.
///
/// # Errors
/// Returns an error if it encounters evidence inconsistent with the preview or financial
/// admission.
pub fn execute_cash_futures_liquidation(
    depth: &mut OrderBook,
    reservations: &mut FuturesOrderReservations,
    projection: &mut FinancialProjection,
    terms: &TermsBook,
    event: FinancialEvent,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Option<(FuturesFillPreview, FinancialReceipt)>> {
    let FinancialAction::Fill {
        position_id,
        instrument,
        price,
        delta,
        ..
    } = &event.action
    else {
        anyhow::bail!("expected liquidation fill evidence");
    };
    let Some(preview) =
        preview_cash_futures_liquidation(depth, projection, terms, position_id, now, max_age_ns)?
    else {
        return Ok(None);
    };
    let expected_delta = if preview.side == OrderSide::Buy {
        preview.quantity.as_decimal()
    } else {
        -preview.quantity.as_decimal()
    };
    anyhow::ensure!(
        *instrument == preview.instrument
            && *price == preview.price.as_decimal()
            && *delta == expected_delta,
        "liquidation evidence differs from executable slice"
    );
    let staged = stage_fifo_consumption(depth, preview.side, preview.price, preview.quantity)?;
    let Some(receipt) = reservations.try_execute_cash_liquidation(projection, terms, event, now)?
    else {
        return Ok(None);
    };
    *depth = staged;
    Ok(Some((preview, receipt)))
}

/// Versioned L3 replay state. The live orders are stored in FIFO order,
/// not sorted by order ID. The durable owner must authenticate this snapshot
/// together with its financial checkpoint before restoring it.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BondDepthCheckpoint {
    version: u32,
    instrument: InstrumentId,
    source: std::collections::BTreeMap<u64, BookOrder>,
    debits: std::collections::BTreeMap<u64, Decimal>,
    live: Vec<BookOrder>,
    last_sequence: Option<u64>,
    last_available: Option<UnixNanos>,
    sequence: u64,
    ts_last: UnixNanos,
    update_count: u64,
}

/// Owns the executable L3 replay depth and retains source order sizes separately.
/// Replaying an absolute size update must not restore simulated consumption.
/// Strict single-record sequences are required; snapshots and ambiguous
/// multi-record sequences are deliberately not admitted by this adapter.
#[derive(Clone, Debug)]
pub struct BondReplayDepth {
    depth: OrderBook,
    source: std::collections::BTreeMap<u64, BookOrder>,
    debits: std::collections::BTreeMap<u64, Decimal>,
    last_sequence: Option<u64>,
    last_available: Option<UnixNanos>,
}

impl BondReplayDepth {
    #[must_use]
    pub fn new(instrument: InstrumentId) -> Self {
        Self {
            depth: OrderBook::new(instrument, BookType::L3_MBO),
            source: std::collections::BTreeMap::new(),
            debits: std::collections::BTreeMap::new(),
            last_sequence: None,
            last_available: None,
        }
    }

    /// Returns executable depth, not the authoritative feed.
    #[must_use]
    pub const fn book(&self) -> &OrderBook {
        &self.depth
    }

    /// Availability of the last retained source event, distinct from exchange time.
    #[must_use]
    pub const fn last_available(&self) -> Option<UnixNanos> {
        self.last_available
    }

    /// Capture authoritative source sizes, recorded consumption and executable
    /// FIFO order. Consumption since the last source update is represented by
    /// the live sizes, including completely consumed (absent) orders.
    #[must_use]
    pub fn checkpoint(&self) -> BondDepthCheckpoint {
        BondDepthCheckpoint {
            version: 1,
            instrument: self.depth.instrument_id,
            source: self.source.clone(),
            debits: self.debits.clone(),
            live: self
                .depth
                .bids(None)
                .chain(self.depth.asks(None))
                .flat_map(|level| level.iter().copied())
                .collect(),
            last_sequence: self.last_sequence,
            last_available: self.last_available,
            sequence: self.depth.sequence,
            ts_last: self.depth.ts_last,
            update_count: self.depth.update_count,
        }
    }

    /// Rebuild executable depth without inventing liquidity or changing FIFO.
    /// The caller must verify the snapshot's external commitment first.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent instrument, source clocks, order identities
    /// or sizes.
    pub fn restore_checkpoint(
        checkpoint: BondDepthCheckpoint,
        instrument: InstrumentId,
        at: UnixNanos,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            checkpoint.version == 1
                && checkpoint.instrument == instrument
                && checkpoint.source.len() <= 1_000_000
                && checkpoint.live.len() <= checkpoint.source.len()
                && checkpoint.debits.len() == checkpoint.source.len(),
            "invalid replay depth checkpoint inventory"
        );

        match (checkpoint.last_sequence, checkpoint.last_available) {
            (None, None) => anyhow::ensure!(
                checkpoint.source.is_empty()
                    && checkpoint.live.is_empty()
                    && checkpoint.sequence == 0
                    && checkpoint.ts_last.is_zero()
                    && checkpoint.update_count == 0,
                "nonempty uninitialized replay depth"
            ),
            (Some(sequence), Some(available)) => anyhow::ensure!(
                sequence == checkpoint.sequence
                    && !checkpoint.ts_last.is_zero()
                    && checkpoint.ts_last <= available
                    && available <= at,
                "invalid restored replay depth clock"
            ),
            _ => anyhow::bail!("incomplete replay depth clock"),
        }

        for (id, order) in &checkpoint.source {
            anyhow::ensure!(
                *id != 0
                    && *id == order.order_id
                    && order.side.is_some()
                    && order.price.as_decimal() > Decimal::ZERO
                    && order.size.is_positive()
                    && order.size.as_decimal().fract().is_zero()
                    && checkpoint
                        .debits
                        .get(id)
                        .is_some_and(|debit| *debit >= Decimal::ZERO && debit.fract().is_zero()),
                "invalid restored source order or debit"
            );
        }
        let mut depth = OrderBook::new(instrument, BookType::L3_MBO);
        let mut seen = std::collections::HashSet::new();

        for order in &checkpoint.live {
            let source = checkpoint
                .source
                .get(&order.order_id)
                .context("restored live order missing source")?;
            let debit = checkpoint.debits[&order.order_id];
            let maximum = (source.size.as_decimal() - debit).max(Decimal::ZERO);
            anyhow::ensure!(
                seen.insert(order.order_id)
                    && order.side == source.side
                    && order.price == source.price
                    && order.size.precision == source.size.precision
                    && order.size.is_positive()
                    && order.size.as_decimal().fract().is_zero()
                    && order.size.as_decimal() <= maximum,
                "restored live order exceeds source liquidity"
            );
            depth.add(*order, 0, checkpoint.sequence, checkpoint.ts_last);
        }
        depth.sequence = checkpoint.sequence;
        depth.ts_last = checkpoint.ts_last;
        depth.update_count = checkpoint.update_count;
        Ok(Self {
            depth,
            source: checkpoint.source,
            debits: checkpoint.debits,
            last_sequence: checkpoint.last_sequence,
            last_available: checkpoint.last_available,
        })
    }

    /// Applies a visible, ordered source delta without restoring consumed size.
    /// An initial clear is allowed, but midstream resets require a new replay.
    /// Unknown updates/deletes and side changes fail closed.
    /// # Errors
    /// Returns an error if it encounters inconsistent instrument, source clocks, sequence or
    /// order data.
    pub fn apply_delta(&mut self, delta: &OrderBookDelta, now: UnixNanos) -> anyhow::Result<()> {
        // A native initial Clear carries F_SNAPSHOT. It contains no executable
        // quantity. Price levels and snapshot rows cannot identify live orders.
        anyhow::ensure!(
            !RecordFlag::F_MBP.matches(delta.flags)
                && !RecordFlag::F_TOB.matches(delta.flags)
                && (delta.action == BookAction::Clear
                    || !RecordFlag::F_SNAPSHOT.matches(delta.flags)),
            "executable L3 depth requires individual incremental orders"
        );
        anyhow::ensure!(
            delta.instrument_id == self.depth.instrument_id
                && !delta.ts_event.is_zero()
                && delta.ts_event <= delta.ts_init
                && delta.ts_init <= now
                && self.last_sequence.is_none_or(|seq| delta.sequence > seq)
                && self.last_available.is_none_or(|at| delta.ts_init >= at)
                && delta.ts_event >= self.depth.ts_last,
            "invalid bond replay identity or chronology"
        );
        self.depth
            .update_count
            .checked_add(2)
            .context("bond replay update count overflow")?;

        if delta.action == BookAction::Clear {
            anyhow::ensure!(
                self.last_sequence.is_none(),
                "midstream bond replay reset unsupported"
            );
            self.depth.clear(delta.sequence, delta.ts_event);
            self.source.clear();
            self.debits.clear();
        } else {
            let order = delta.order;
            let side = order.side.context("bond replay requires explicit side")?;
            anyhow::ensure!(order.order_id != 0, "missing bond replay order ID");
            let prior = self.source.get(&order.order_id).copied();
            let remaining = prior.and_then(|old| {
                self.depth
                    .get_orders_at_level(old.price, side.opposite())
                    .into_iter()
                    .find(|resting| resting.order_id == old.order_id)
            });

            match delta.action {
                BookAction::Add | BookAction::Update => {
                    anyhow::ensure!(
                        order.price.as_decimal() > Decimal::ZERO
                            && order.size.is_positive()
                            && order.size.as_decimal().fract().is_zero(),
                        "invalid bond replay price or size"
                    );
                    anyhow::ensure!(
                        (delta.action == BookAction::Add && prior.is_none())
                            || (delta.action == BookAction::Update
                                && prior.is_some_and(|old| old.side == order.side)),
                        "duplicate add or unknown/changed-side bond update"
                    );
                    let debit = self
                        .debits
                        .get(&order.order_id)
                        .copied()
                        .unwrap_or(Decimal::ZERO);
                    let expected = prior.map_or(Decimal::ZERO, |old| {
                        (old.size.as_decimal() - debit).max(Decimal::ZERO)
                    });
                    let live = remaining.map_or(Decimal::ZERO, |rest| rest.size.as_decimal());
                    anyhow::ensure!(live <= expected, "bond replay depth exceeds source order");
                    let consumed = debit
                        .checked_add(expected - live)
                        .context("bond replay debit overflow")?;
                    let left = (order.size.as_decimal() - consumed).max(Decimal::ZERO);
                    let size = Quantity::from_decimal_dp(left, order.size.precision)?;
                    anyhow::ensure!(size.as_decimal() == left, "inexact bond replay quantity");
                    if let Some(old) = remaining {
                        if size.is_zero() {
                            self.depth.delete(old, 0, delta.sequence, delta.ts_event);
                        } else {
                            self.depth.update(
                                BookOrder { size, ..order },
                                0,
                                delta.sequence,
                                delta.ts_event,
                            );
                        }
                    } else if !size.is_zero() {
                        self.depth.add(
                            BookOrder { size, ..order },
                            0,
                            delta.sequence,
                            delta.ts_event,
                        );
                    }
                    self.source.insert(order.order_id, order);
                    self.debits.insert(order.order_id, consumed);
                }
                BookAction::Delete => {
                    anyhow::ensure!(
                        prior.is_some_and(|old| old.side == order.side),
                        "unknown or changed-side bond delete"
                    );

                    if let Some(old) = remaining {
                        self.depth.delete(old, 0, delta.sequence, delta.ts_event);
                    }
                    self.source.remove(&order.order_id);
                    self.debits.remove(&order.order_id);
                }
                BookAction::Clear => unreachable!(),
            }
            // Even a fully consumed order may receive a source update. Retain
            // source chronology without introducing executable liquidity.
            self.depth.sequence = delta.sequence;
            self.depth.ts_last = delta.ts_event;
        }
        self.last_sequence = Some(delta.sequence);
        self.last_available = Some(delta.ts_init);
        Ok(())
    }

    /// Executes against the retained executable book and financial ledger.
    /// # Errors
    /// Returns an error if it encounters checked matching and financial admission errors
    /// atomically.
    pub fn execute(
        &mut self,
        projection: &mut FinancialProjection,
        terms: &TermsBook,
        event: FinancialEvent,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<(BondFillPreview, FinancialReceipt)>> {
        execute_reserved_limit(&mut self.depth, projection, terms, event, now, max_age_ns)
    }

    /// Execute a futures reservation against the same source-debit-aware L3
    /// owner. This initial replay owner supports positive quotation prices only.
    /// # Errors
    /// Returns an error if it encounters financial, source chronology and matching admission
    /// errors.
    #[expect(
        clippy::too_many_arguments,
        reason = "the native route uses separately owned book, reservation, and clearing state"
    )]
    pub fn execute_futures(
        &mut self,
        reservations: &mut FuturesOrderReservations,
        projection: &mut FinancialProjection,
        terms: &TermsBook,
        order_id: &str,
        event: FinancialEvent,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<(FuturesFillPreview, FinancialReceipt)>> {
        execute_reserved_futures_limit(
            &mut self.depth,
            reservations,
            projection,
            terms,
            order_id,
            event,
            now,
            max_age_ns,
        )
    }

    /// Inspect a marketable bond slice in clean-price quotation units.
    /// No accrued interest, fee or settlement date is inferred.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent book, clock or native quantity.
    pub fn preview_bond_slice(
        &self,
        order: &ReservedBondOrder,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<FuturesFillPreview>> {
        self.preview_bond_level(order, now, max_age_ns, false)
    }

    /// Return the first executable level only if all remaining units can
    /// trade at the limit or better in whole lots. Does not consume depth.
    /// The caller must commit every subsequent slice in the same transaction.
    ///
    /// # Errors
    /// Returns an error if the depth, clock or lot size is inconsistent.
    pub fn preview_bond_fok_slice(
        &self,
        order: &ReservedBondOrder,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<FuturesFillPreview>> {
        self.preview_bond_level(order, now, max_age_ns, true)
    }

    fn preview_bond_level(
        &self,
        order: &ReservedBondOrder,
        now: UnixNanos,
        max_age_ns: u64,
        fok: bool,
    ) -> anyhow::Result<Option<FuturesFillPreview>> {
        use nautilus_model::financial::{FuturesOrderIntent, Side, VariationFormula};
        let limit = FuturesOrderIntent {
            id: String::new(),
            position_id: order.position_id.clone(),
            instrument: order.limit.instrument,
            terms_id: order.limit.terms_id.clone(),
            source_sha256: order.source_sha256.clone(),
            formula: VariationFormula::PriceDifferenceCurrentPointValue,
            side: if order.delta > Decimal::ZERO {
                Side::Buy
            } else {
                Side::Sell
            },
            quantity: order.delta.abs(),
            limit: order.limit.clean_percent,
            fee_bound: order.fee_bound,
            at: order.limit.trade_at,
            expires_at: order.expires_at.unwrap_or(order.limit.settlement_at),
        };
        let lot = order.bond.lot_size();
        let Some(mut preview) = preview_futures_quantity(
            &self.depth,
            &limit,
            now,
            max_age_ns,
            true,
            fok.then_some(lot),
        )?
        else {
            return Ok(None);
        };
        let qty = preview.quantity.as_decimal();
        let aligned = qty
            .checked_sub(qty.checked_rem(lot).context("invalid bond lot size")?)
            .context("bond slice lot alignment overflow")?;

        if aligned.is_zero() {
            return Ok(None);
        }
        preview.quantity = Quantity::from_decimal_dp(aligned, 0)?;
        Ok(Some(preview))
    }

    /// Inspect a marketable cash order slice without consuming liquidity.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid or stale executable depth.
    pub fn preview_cash_slice(
        &self,
        order: &CashOrderIntent,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<FuturesFillPreview>> {
        use nautilus_model::financial::{FuturesOrderIntent, VariationFormula};
        let limit = FuturesOrderIntent {
            id: order.id.clone(),
            position_id: order.position_id.clone(),
            instrument: order.instrument,
            terms_id: order.terms_id.clone(),
            source_sha256: order.source_sha256.clone(),
            formula: VariationFormula::PriceDifferenceCurrentPointValue,
            side: order.side,
            quantity: order.quantity,
            limit: order.limit,
            fee_bound: order.fee_bound,
            at: order.at,
            expires_at: order.expires_at,
        };
        preview_reserved_futures_slice(&self.depth, &limit, now, max_age_ns)
    }

    /// Match a reserved stock or premium option against executable L3 depth.
    ///
    /// # Errors
    /// Returns an error if it encounters incompatible evidence or shared collateral without
    /// consuming depth.
    #[expect(
        clippy::too_many_arguments,
        reason = "the native route uses separately owned book, reservation, and cash state"
    )]
    pub fn execute_cash_slice(
        &mut self,
        reservations: &mut FuturesOrderReservations,
        projection: &mut FinancialProjection,
        terms: &TermsBook,
        order_id: &str,
        event: FinancialEvent,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<(FuturesFillPreview, FinancialReceipt)>> {
        let order = reservations
            .cash_order(order_id)
            .context("unknown cash reservation")?;
        let Some(preview) = self.preview_cash_slice(order, now, max_age_ns)? else {
            return Ok(None);
        };
        let (price, delta) = match &event.action {
            FinancialAction::Fill { price, delta, .. } => (*price, *delta),
            FinancialAction::DeferredOptionFill(fill) => (fill.price, fill.delta),
            _ => anyhow::bail!("expected cash execution evidence"),
        };
        anyhow::ensure!(
            price == preview.price.as_decimal() && delta.abs() == preview.quantity.as_decimal(),
            "cash evidence differs from executable depth"
        );
        let partial = preview.quantity.as_decimal() < order.quantity;
        let staged =
            stage_fifo_consumption(&self.depth, preview.side, preview.price, preview.quantity)?;
        let receipt =
            reservations.execute_cash_order(projection, terms, order_id, event, now, partial)?;
        self.depth = staged;
        Ok(Some((preview, receipt)))
    }

    /// Execute a forced bond sale with published ACI and settlement evidence.
    /// Consume executable depth only after the financial reservation succeeds.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent price, title, quantity or settlement
    /// evidence.
    pub fn execute_bond_liquidation(
        &mut self,
        reservations: &mut FuturesOrderReservations,
        projection: &mut FinancialProjection,
        terms: &TermsBook,
        event: FinancialEvent,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<(FuturesFillPreview, FinancialReceipt)>> {
        let FinancialAction::ReserveBondFill {
            position_id,
            quote,
            delta,
            ..
        } = &event.action
        else {
            anyhow::bail!("expected forced bond sale evidence");
        };
        let Some(preview) = preview_cash_futures_liquidation(
            &self.depth,
            projection,
            terms,
            position_id,
            now,
            max_age_ns,
        )?
        else {
            return Ok(None);
        };
        anyhow::ensure!(
            preview.side == OrderSide::Sell
                && quote.instrument == preview.instrument
                && quote.clean_percent == preview.price.as_decimal()
                && *delta == -preview.quantity.as_decimal(),
            "forced bond sale differs from executable depth"
        );
        let staged =
            stage_fifo_consumption(&self.depth, preview.side, preview.price, preview.quantity)?;
        let Some(receipt) =
            reservations.try_reserve_bond_liquidation(projection, terms, event, now)?
        else {
            return Ok(None);
        };
        self.depth = staged;
        Ok(Some((preview, receipt)))
    }

    /// Execute a forced reduction through the source-debit-aware replay book.
    ///
    /// # Errors
    /// Returns an error if it encounters depth, evidence and cash-risk admission errors.
    pub fn execute_futures_liquidation(
        &mut self,
        reservations: &mut FuturesOrderReservations,
        projection: &mut FinancialProjection,
        terms: &TermsBook,
        event: FinancialEvent,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<(FuturesFillPreview, FinancialReceipt)>> {
        execute_cash_futures_liquidation(
            &mut self.depth,
            reservations,
            projection,
            terms,
            event,
            now,
            max_age_ns,
        )
    }

    /// Commit foreign spot depth only after both the sale and the FX
    /// conversion have passed the same atomic financial admission.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent market evidence or financial transitions.
    #[expect(
        clippy::too_many_arguments,
        reason = "liquidation requires a quoted FX trade and separately owned wallet state"
    )]
    pub fn execute_foreign_spot_fx_liquidation(
        &mut self,
        reservations: &mut FuturesOrderReservations,
        projection: &mut FinancialProjection,
        terms: &TermsBook,
        sale: FinancialEvent,
        conversion: FinancialEvent,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<(FuturesFillPreview, FinancialReceipt)>> {
        let FinancialAction::Fill {
            position_id,
            instrument,
            price,
            delta,
            ..
        } = &sale.action
        else {
            anyhow::bail!("expected paired spot sale evidence");
        };
        let Some(preview) = preview_cash_futures_liquidation(
            &self.depth,
            projection,
            terms,
            position_id,
            now,
            max_age_ns,
        )?
        else {
            return Ok(None);
        };
        anyhow::ensure!(
            preview.side == OrderSide::Sell
                && *instrument == preview.instrument
                && *price == preview.price.as_decimal()
                && *delta == -preview.quantity.as_decimal(),
            "paired liquidation differs from executable slice"
        );
        let staged =
            stage_fifo_consumption(&self.depth, preview.side, preview.price, preview.quantity)?;
        let Some(receipt) = reservations
            .try_execute_foreign_spot_fx_liquidation(projection, terms, sale, conversion, now)?
        else {
            return Ok(None);
        };
        self.depth = staged;
        Ok(Some((preview, receipt)))
    }

    /// Execute an explicitly requested best-level futures slice atomically.
    ///
    /// # Errors
    /// Returns an error if the operation encounters invalid reservation or fill evidence and a
    /// failed wallet acknowledgement.
    #[expect(
        clippy::too_many_arguments,
        reason = "the native route uses separately owned book, reservation, and clearing state"
    )]
    pub fn execute_futures_slice(
        &mut self,
        reservations: &mut FuturesOrderReservations,
        projection: &mut FinancialProjection,
        terms: &TermsBook,
        order_id: &str,
        event: FinancialEvent,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<(FuturesFillPreview, FinancialReceipt)>> {
        execute_reserved_futures_slice(
            &mut self.depth,
            reservations,
            projection,
            terms,
            order_id,
            event,
            now,
            max_age_ns,
        )
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        financial::{
            CashAuthority, DatedTerms, FinancialScope, MarginRates, MoneyTerms, QuoteConvention,
        },
        identifiers::Symbol,
        instruments::Bond,
    };

    use super::*;

    #[rstest::rstest]
    fn everdeep_futures_matching_consumes_l3_only_after_financial_admission() {
        use nautilus_model::financial::{
            FuturesOrderIntent, FuturesOrderReservations, PositionTreatment, Side, VariationFormula,
        };
        let currency = "RUB".parse().unwrap();
        let instrument: InstrumentId = "FUT.MOEX".parse().unwrap();
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = TermsBook::new(vec![DatedTerms {
            id: "future".into(),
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
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        }])
        .unwrap();
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(1000)])
                .unwrap();
        let mut reservations = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        reservations
            .reserve(
                &projection,
                &terms,
                FuturesOrderIntent {
                    id: "order".into(),
                    position_id: "position".into(),
                    instrument,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    formula,
                    side: Side::Buy,
                    quantity: Decimal::from(2),
                    limit: Decimal::from(101),
                    fee_bound: money(5),
                    at: 2_u64.into(),
                    expires_at: 5_u64.into(),
                },
                2_u64.into(),
            )
            .unwrap();
        let mut depth = BondReplayDepth::new(instrument);
        let price = Price::from("100");
        let delta = |action, seq: u64, size: u64, at: u64| {
            OrderBookDelta::new(
                instrument,
                action,
                BookOrder::new(OrderSide::Sell, price, Quantity::from(size), 42),
                0,
                seq,
                at.into(),
                at.into(),
            )
        };
        depth
            .apply_delta(&delta(BookAction::Add, 1, 1, 2), 2_u64.into())
            .unwrap();
        let now = UnixNanos::from(3_u64);
        let fill = |price: i64, fee: i128| FinancialEvent {
            scope: scope.clone(),
            event_id: "fill".into(),
            source_sha256: "b".repeat(64),
            effective_at: now,
            available_at: now,
            sequence: 1,
            expected_revision: 0,
            action: FinancialAction::Fill {
                position_id: "position".into(),
                instrument,
                terms_id: "future".into(),
                treatment: PositionTreatment::Futures(formula),
                trade_id: "trade".into(),
                delta: Decimal::from(2),
                price: Decimal::from(price),
                accrued_per_bond: None,
                commission: money(fee),
            },
        };
        assert!(
            depth
                .execute_futures(
                    &mut reservations,
                    &mut projection,
                    &terms,
                    "order",
                    fill(100, 5),
                    now,
                    1
                )
                .unwrap()
                .is_none()
        );
        // A separate replay proves that two price levels can execute as
        // individual slices without losing the remaining order or its fee cap.
        let mut sliced_depth = depth.clone();
        let mut sliced_projection = projection.clone();
        let mut sliced_orders = reservations.clone();
        sliced_depth
            .apply_delta(
                &OrderBookDelta::new(
                    instrument,
                    BookAction::Add,
                    BookOrder::new(OrderSide::Sell, Price::from("101"), Quantity::from(1), 43),
                    0,
                    2,
                    now,
                    now,
                ),
                now,
            )
            .unwrap();
        let mut first = fill(100, 2);
        if let FinancialAction::Fill { delta, .. } = &mut first.action {
            *delta = Decimal::ONE;
        }
        let mut second = fill(101, 3);
        second.event_id = "second-fill".into();
        second.sequence = 2;
        second.expected_revision = 1;

        if let FinancialAction::Fill {
            delta, trade_id, ..
        } = &mut second.action
        {
            *delta = Decimal::ONE;
            *trade_id = "second-trade".into();
        }
        let (first_preview, _) = sliced_depth
            .execute_futures_slice(
                &mut sliced_orders,
                &mut sliced_projection,
                &terms,
                "order",
                first,
                now,
                1,
            )
            .unwrap()
            .unwrap();
        assert_eq!(first_preview.price, Price::from("100"));
        assert_eq!(first_preview.quantity, Quantity::from(1));
        assert_eq!(sliced_orders.order("order").unwrap().quantity, Decimal::ONE);
        assert_eq!(
            sliced_depth.book().best_ask_price(),
            Some(Price::from("101"))
        );
        let (last_preview, _) = sliced_depth
            .execute_futures_slice(
                &mut sliced_orders,
                &mut sliced_projection,
                &terms,
                "order",
                second,
                now,
                1,
            )
            .unwrap()
            .unwrap();
        assert_eq!(last_preview.price, Price::from("101"));
        assert!(sliced_orders.order("order").is_none());
        assert_eq!(
            sliced_projection.balance(currency),
            Some(money(995).amount_nanos)
        );
        assert_eq!(
            sliced_projection.position("position").unwrap().quantity(),
            Decimal::from(2)
        );
        assert!(sliced_depth.book().best_ask_size().is_none());

        depth
            .apply_delta(&delta(BookAction::Update, 2, 3, 3), now)
            .unwrap();
        assert!(
            depth
                .execute_futures(
                    &mut reservations,
                    &mut projection,
                    &terms,
                    "order",
                    fill(101, 5),
                    now,
                    0
                )
                .is_err()
        );
        assert!(
            depth
                .execute_futures(
                    &mut reservations,
                    &mut projection,
                    &terms,
                    "order",
                    fill(100, 6),
                    now,
                    0
                )
                .is_err()
        );
        assert_eq!(projection.revision(), 0);
        assert!(reservations.order("order").is_some());
        assert_eq!(depth.book().best_ask_size(), Some(Quantity::from(3)));
        let (preview, receipt) = depth
            .execute_futures(
                &mut reservations,
                &mut projection,
                &terms,
                "order",
                fill(100, 5),
                now,
                0,
            )
            .unwrap()
            .unwrap();
        assert_eq!(preview.quantity, Quantity::from(2));
        assert_eq!(receipt.revision, 1);
        assert_eq!(projection.balance(currency), Some(money(995).amount_nanos));
        assert!(reservations.order("order").is_none());
        assert_eq!(depth.book().best_ask_size(), Some(Quantity::from(1)));
        depth
            .apply_delta(&delta(BookAction::Update, 3, 3, 4), 4_u64.into())
            .unwrap();
        assert_eq!(depth.book().best_ask_size(), Some(Quantity::from(1)));

        // Independently sourced opening fill leaves an underfunded long.
        // Forced reductions must use bids, never consume depth on rejection,
        // and must retain the financial cycle after a partial close.
        let mut distressed =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(90)])
                .unwrap();
        distressed.apply(&terms, fill(100, 5)).unwrap();
        let mut liquidation_orders =
            FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        let mut liquidation_depth = BondReplayDepth::new(instrument);
        let bid = |action, seq: u64, px: i64, id: u64, at: UnixNanos| {
            OrderBookDelta::new(
                instrument,
                action,
                BookOrder::new(
                    OrderSide::Buy,
                    Price::from(px.to_string().as_str()),
                    Quantity::from(1),
                    id,
                ),
                0,
                seq,
                at,
                at,
            )
        };
        liquidation_depth
            .apply_delta(&bid(BookAction::Add, 1, 99, 51, now), now)
            .unwrap();
        liquidation_depth
            .apply_delta(&bid(BookAction::Add, 2, 98, 52, now), now)
            .unwrap();
        let forced = |px: i64, seq: u64| {
            let mut event = fill(px, 1);
            event.event_id = format!("forced-{seq}");
            event.sequence = seq;
            event.expected_revision = seq - 1;

            if let FinancialAction::Fill {
                delta, trade_id, ..
            } = &mut event.action
            {
                *delta = -Decimal::ONE;
                *trade_id = format!("forced-trade-{seq}");
            }
            event
        };
        let preview = preview_cash_futures_liquidation(
            liquidation_depth.book(),
            &distressed,
            &terms,
            "position",
            now,
            0,
        )
        .unwrap()
        .unwrap();
        assert_eq!(preview.price, Price::from("99"));
        assert_eq!(preview.quantity, Quantity::from(1));
        assert_eq!(preview.side, OrderSide::Sell);
        assert!(
            liquidation_depth
                .execute_futures_liquidation(
                    &mut liquidation_orders,
                    &mut distressed,
                    &terms,
                    forced(98, 2),
                    now,
                    0
                )
                .is_err()
        );
        assert_eq!(distressed.revision(), 1);
        assert_eq!(
            liquidation_depth.book().best_bid_size(),
            Some(Quantity::from(1))
        );
        // A funded account cannot use the forced reduction bypass.
        assert!(
            liquidation_depth
                .execute_futures_liquidation(
                    &mut liquidation_orders,
                    &mut projection,
                    &terms,
                    forced(99, 2),
                    now,
                    0
                )
                .is_err()
        );
        assert_eq!(projection.revision(), 1);
        assert_eq!(
            liquidation_depth.book().best_bid_price(),
            Some(Price::from("99"))
        );
        liquidation_depth
            .execute_futures_liquidation(
                &mut liquidation_orders,
                &mut distressed,
                &terms,
                forced(99, 2),
                now,
                0,
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            distressed.position("position").unwrap().quantity(),
            Decimal::ONE
        );
        assert_eq!(
            liquidation_depth.book().best_bid_price(),
            Some(Price::from("98"))
        );
        liquidation_depth
            .execute_futures_liquidation(
                &mut liquidation_orders,
                &mut distressed,
                &terms,
                forced(98, 3),
                now,
                0,
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            distressed.position("position").unwrap().quantity(),
            Decimal::ZERO
        );
        assert!(liquidation_depth.book().best_bid_price().is_none());
        let later = UnixNanos::from(4_u64);
        liquidation_depth
            .apply_delta(&bid(BookAction::Update, 3, 99, 51, later), later)
            .unwrap();
        assert!(liquidation_depth.book().best_bid_price().is_none());
    }

    #[rstest::rstest]
    #[case(RecordFlag::F_MBP)]
    #[case(RecordFlag::F_TOB)]
    #[case(RecordFlag::F_SNAPSHOT)]
    fn replay_depth_rejects_non_order_liquidity_before_advancing_sequence(
        #[case] flag: RecordFlag,
        #[values(false, true)] last: bool,
    ) {
        let id = InstrumentId::from("OFZ.MOEX");
        let mut replay = BondReplayDepth::new(id);
        let at = UnixNanos::from(1_u64);
        replay
            .apply_delta(&OrderBookDelta::clear(id, 1, at, at), at)
            .unwrap();
        let mut row = OrderBookDelta::new(
            id,
            BookAction::Add,
            BookOrder::new(OrderSide::Buy, Price::from("98"), Quantity::from(1), 42),
            flag as u8 | if last { RecordFlag::F_LAST as u8 } else { 0 },
            2,
            at,
            at,
        );
        let err = replay.apply_delta(&row, at).unwrap_err();
        assert!(err.to_string().contains("individual incremental orders"));
        assert!(replay.book().best_bid_size().is_none());
        row.flags = RecordFlag::F_LAST as u8;
        replay.apply_delta(&row, at).unwrap();
        assert_eq!(replay.book().best_bid_size(), Some(Quantity::from(1)));
    }

    #[rstest::rstest]
    fn everdeep_bond_replay_depth_does_not_restore_consumed_orders() {
        let instrument: InstrumentId = "OFZ.MOEX".parse().unwrap();
        let mut replay = BondReplayDepth::new(instrument);
        let price = Price::from("98.00");
        let delta = |action, sequence: u64, size: u64, at: u64| {
            OrderBookDelta::new(
                instrument,
                action,
                BookOrder::new(OrderSide::Sell, price, Quantity::from(size), 42),
                0,
                sequence,
                at.into(),
                at.into(),
            )
        };
        let add = delta(BookAction::Add, 1, 5, 1);
        replay.apply_delta(&add, 1_u64.into()).unwrap();
        // Simulate the same book reduction performed by execute_reserved_limit.
        replay.depth.update(
            BookOrder::new(OrderSide::Sell, price, Quantity::from(2), 42),
            0,
            1,
            1_u64.into(),
        );
        // Restore before the next feed update: the three consumed units
        // have not yet been folded into the recorded debit.
        let checkpoint = replay.checkpoint();
        replay = BondReplayDepth::restore_checkpoint(checkpoint, instrument, 1_u64.into()).unwrap();
        assert_eq!(replay.book().best_ask_size(), Some(Quantity::from(2)));
        let update = delta(BookAction::Update, 2, 5, 2);
        replay.apply_delta(&update, 2_u64.into()).unwrap();
        assert_eq!(replay.book().best_ask_size(), Some(Quantity::from(2)));
        assert!(replay.apply_delta(&update, 2_u64.into()).is_err());
        assert_eq!(replay.book().best_ask_size(), Some(Quantity::from(2)));
        let shrink = delta(BookAction::Update, 3, 1, 3);
        assert!(replay.apply_delta(&shrink, 2_u64.into()).is_err());
        replay.apply_delta(&shrink, 3_u64.into()).unwrap();
        assert!(replay.book().best_ask_size().is_none());
        replay
            .apply_delta(&delta(BookAction::Update, 4, 5, 4), 4_u64.into())
            .unwrap();
        assert_eq!(replay.book().best_ask_size(), Some(Quantity::from(2)));
        assert!(
            replay
                .apply_delta(&delta(BookAction::Add, 5, 5, 5), 5_u64.into())
                .is_err()
        );
        assert!(
            replay
                .apply_delta(
                    &OrderBookDelta::clear(instrument, 5, 5_u64.into(), 5_u64.into()),
                    5_u64.into()
                )
                .is_err()
        );
        replay
            .apply_delta(&delta(BookAction::Delete, 5, 5, 5), 5_u64.into())
            .unwrap();
        assert!(replay.book().best_ask_size().is_none());
        replay
            .apply_delta(&delta(BookAction::Add, 6, 5, 6), 6_u64.into())
            .unwrap();
        assert_eq!(replay.book().best_ask_size(), Some(Quantity::from(5)));
    }

    #[rstest::rstest]
    fn replay_depth_checkpoint_preserves_fifo_and_rejects_invented_liquidity() {
        let instrument: InstrumentId = "OFZ.MOEX".parse().unwrap();
        let mut replay = BondReplayDepth::new(instrument);
        let at = UnixNanos::from(1_u64);
        let price = Price::from("98.00");

        for (sequence, id) in [(1_u64, 42_u64), (2, 7)] {
            replay
                .apply_delta(
                    &OrderBookDelta::new(
                        instrument,
                        BookAction::Add,
                        BookOrder::new(OrderSide::Sell, price, Quantity::from(5), id),
                        0,
                        sequence,
                        at,
                        at,
                    ),
                    at,
                )
                .unwrap();
        }
        let checkpoint = replay.checkpoint();
        let mut invalid = checkpoint.clone();
        invalid.live[0].size = Quantity::from(6);
        assert!(BondReplayDepth::restore_checkpoint(invalid, instrument, at).is_err());
        let restored = BondReplayDepth::restore_checkpoint(checkpoint, instrument, at).unwrap();
        let ids: Vec<_> = restored
            .book()
            .get_orders_at_level(price, OrderSide::Buy)
            .iter()
            .map(|order| order.order_id)
            .collect();
        assert_eq!(ids, vec![42, 7]);
        assert_eq!(restored.book().update_count, replay.book().update_count);
        assert_eq!(restored.book().sequence, replay.book().sequence);
    }

    fn bond_fixture() -> (Bond, TermsBook) {
        let currency = "RUB".parse().unwrap();
        let instrument: InstrumentId = "OFZ.MOEX".parse().unwrap();
        let terms = TermsBook::new(vec![DatedTerms {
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
            &terms,
        )
        .unwrap();
        (bond, terms)
    }

    #[rstest::rstest]
    fn generic_matching_cannot_submit_or_restore_undated_bond_orders() {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_common::{cache::Cache, clock::VirtualClock};
        use nautilus_model::{
            enums::{AccountType, OmsType, OrderType},
            events::OrderEventAny,
            identifiers::{AccountId, VenueOrderId},
            instruments::InstrumentAny,
            orders::{Order, OrderTestBuilder, stubs::TestOrderEventStubs},
        };

        use crate::{
            matching_engine::{
                OrderMatchingEngine, config::OrderMatchingEngineConfig, tests::process_cached_order,
            },
            models::{
                fee::{FeeModelAny, MakerTakerFeeModel},
                fill::FillModelHandle,
            },
        };

        let (bond, _) = bond_fixture();
        let id = bond.id();
        let cache = Rc::new(RefCell::new(Cache::default()));
        let mut engine = OrderMatchingEngine::new(
            InstrumentAny::Bond(bond),
            1,
            FillModelHandle::default(),
            FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into(),
            BookType::L1_MBP,
            OmsType::Netting,
            AccountType::Cash,
            Rc::new(RefCell::new(VirtualClock::new())),
            cache,
            OrderMatchingEngineConfig::default(),
        );
        let events = Rc::new(RefCell::new(Vec::new()));
        let saved = events.clone();
        engine.set_event_handler(Rc::new(move |event| saved.borrow_mut().push(event)));
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .side(OrderSide::Buy)
            .price(Price::from("99.00"))
            .quantity(Quantity::from(1))
            .submit(true)
            .build();
        let account = AccountId::from("MOEX-001");
        process_cached_order(&mut engine, &mut order, account);
        assert!(
            matches!(events.borrow().as_slice(), [OrderEventAny::Rejected(event)] if event.reason.contains("dated settlement"))
        );
        assert!(!engine.order_exists(order.client_order_id()));
        let accepted = TestOrderEventStubs::accepted(&order, account, VenueOrderId::from("V-BOND"));
        order.apply(accepted).unwrap();
        engine.restore_open_order(&order, account);
        assert!(!engine.order_exists(order.client_order_id()));
        assert_eq!(events.borrow().len(), 1);
    }

    fn reserved_buy(environment: &str) -> (Bond, TermsBook, FinancialProjection) {
        let (bond, terms) = bond_fixture();
        let instrument = bond.id();
        let currency = "RUB".parse().unwrap();
        let fee = ExactMoney {
            currency,
            amount_nanos: 1_000_000_000,
        };
        let limit = PublishedBondQuote {
            instrument,
            terms_id: "bond".into(),
            trade_at: 2_u64.into(),
            settlement_at: 6_u64.into(),
            available_at: 2_u64.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: environment.into(),
            account: "MOEX-001".into(),
        };
        let mut projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 2_000_000_000_000,
            }],
        )
        .unwrap();
        projection
            .apply(
                &terms,
                FinancialEvent {
                    scope,
                    event_id: "order".into(),
                    source_sha256: "c".repeat(64),
                    effective_at: 2_u64.into(),
                    available_at: 2_u64.into(),
                    sequence: 1,
                    expected_revision: 0,
                    action: FinancialAction::ReserveBondOrder {
                        order_id: "o".into(),
                        position_id: "p".into(),
                        bond: bond.clone(),
                        limit,
                        delta: Decimal::from(2),
                        fee_bound: fee,
                        expires_at: Some(5_u64.into()),
                    },
                },
            )
            .unwrap();
        (bond, terms, projection)
    }

    #[rstest::rstest]
    #[case("99.00", true)]
    #[case("99.01", false)]
    fn bond_fok_requires_every_level_inside_limit(
        #[case] second_price: &str,
        #[case] executable: bool,
    ) {
        let (bond, _, projection) = reserved_buy("backtest");
        let order = projection.reserved_bond_order("o").unwrap();
        let now = UnixNanos::from(3_u64);
        let mut depth = BondReplayDepth::new(bond.id());

        for (sequence, price) in [(1, "98.00"), (2, second_price)] {
            let delta = OrderBookDelta::new(
                bond.id(),
                BookAction::Add,
                BookOrder::new(
                    OrderSide::Sell,
                    Price::from(price),
                    Quantity::from(1),
                    sequence,
                ),
                0,
                sequence,
                now,
                now,
            );
            depth.apply_delta(&delta, now).unwrap();
            let preview = depth.preview_bond_fok_slice(order, now, 0).unwrap();
            assert_eq!(preview.is_some(), sequence == 2 && executable);
            assert_eq!(depth.book().best_ask_price(), Some(Price::from("98.00")));
            assert_eq!(depth.book().best_ask_size(), Some(Quantity::from(1)));
        }
        let slice = depth.preview_bond_slice(order, now, 0).unwrap().unwrap();
        assert_eq!(slice.quantity, Quantity::from(1));
        assert_eq!(slice.price, Price::from("98.00"));
    }

    #[rstest::rstest]
    fn bond_quote_replay_preserves_source_clock_and_consumption_on_refresh() {
        let (bond, terms, mut projection) = reserved_buy("backtest");
        let now = UnixNanos::from(4_u64);
        let mut tick = QuoteTick::new(
            bond.id(),
            Price::from("97.00"),
            Price::from("98.00"),
            Quantity::from(3),
            Quantity::from(1),
            3_u64.into(),
            now,
        );
        let mut replay = BondQuoteReplay::new(bond);
        assert!(replay.apply_quote(&tick, tick.ts_event).is_err());
        assert_eq!(replay.last_available(), None);
        replay.apply_quote(&tick, now).unwrap();
        assert!(replay.apply_quote(&tick, now).is_err());
        let order = projection.reserved_bond_order("o").unwrap();
        let event = FinancialEvent {
            scope: projection.scope().clone(),
            event_id: "execute".into(),
            source_sha256: "d".repeat(64),
            effective_at: now,
            available_at: now,
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::PartiallyExecuteReservedBondOrder {
                order_id: "o".into(),
                trade_id: "trade".into(),
                quantity: Decimal::ONE,
                quote: PublishedBondQuote {
                    trade_at: now,
                    available_at: now,
                    clean_percent: Decimal::from(98),
                    ..order.limit.clone()
                },
                commission: order.fee_bound,
            },
        };
        assert!(
            replay
                .execute(&mut projection, &terms, event.clone(), now, 0)
                .is_err()
        );
        let mut invalid = event.clone();
        invalid.expected_revision = 0;
        assert!(
            replay
                .execute(&mut projection, &terms, invalid, now, 1)
                .is_err()
        );
        assert_eq!(projection.revision(), 1);
        assert_eq!(replay.book().best_ask_size(), Some(Quantity::from(1)));
        let (fill, _) = replay
            .execute(&mut projection, &terms, event, now, 1)
            .unwrap()
            .unwrap();
        assert_eq!(fill.book_timestamp, tick.ts_event);
        assert_eq!(fill.observed_at, now);
        assert_eq!(projection.revision(), 2);
        assert_eq!(replay.book().sequence, 1);
        assert_eq!(replay.book().best_ask_size(), None);
        assert_eq!(replay.book().best_bid_size(), Some(tick.bid_size));

        tick.ts_event = now;
        tick.ts_init = 5_u64.into();
        tick.bid_price = Price::from("97.50");
        tick.ask_size = Quantity::from(3);
        replay.apply_quote(&tick, tick.ts_init).unwrap();
        assert_eq!(replay.book().best_ask_size(), Some(Quantity::from(2)));
        tick.ts_event = 5_u64.into();
        tick.ts_init = 6_u64.into();
        tick.ask_price = tick.bid_price;
        assert!(replay.apply_quote(&tick, tick.ts_init).is_err());
        assert_eq!(replay.book().sequence, 2);
        tick.ask_price = Price::from("98.50");
        replay.apply_quote(&tick, tick.ts_init).unwrap();
        assert_eq!(replay.book().best_ask_size(), Some(tick.ask_size));
        replay.reset();
        assert_eq!(replay.last_available(), None);
        assert_eq!(replay.book().best_ask_size(), None);
    }

    #[rstest::rstest]
    #[case::unchanged(1)]
    #[case::increased(2)]
    fn sandbox_bond_consumes_only_observed_volume_and_settles_on_deadline(#[case] units: u32) {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_common::{cache::Cache, clock::VirtualClock};
        use nautilus_model::enums::OmsType;

        use crate::{
            matching_engine::config::OrderMatchingEngineConfig,
            models::{
                fee::{FeeModelAny, MakerTakerFeeModel},
                fill::FillModelHandle,
            },
        };

        let (bond, terms, mut projection) = reserved_buy("sandbox");
        let now = UnixNanos::from(3_u64);
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().advance_time(now, true);
        let mut tick = QuoteTick::new(
            bond.id(),
            Price::from("97.00"),
            Price::from("98.00"),
            Quantity::from(3),
            Quantity::from(1),
            now,
            now,
        );
        let mut engine = OrderMatchingEngine::new(
            InstrumentAny::Bond(bond),
            1,
            FillModelHandle::default(),
            FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into(),
            BookType::L1_MBP,
            OmsType::Netting,
            AccountType::Cash,
            clock.clone(),
            Rc::new(RefCell::new(Cache::default())),
            OrderMatchingEngineConfig::default(),
        );
        let order = projection.reserved_bond_order("o").unwrap();
        let currency = order.fee_bound.currency;
        let mut quote = PublishedBondQuote {
            trade_at: now,
            available_at: now,
            clean_percent: Decimal::from(98),
            ..order.limit.clone()
        };
        let fee = ExactMoney {
            currency,
            amount_nanos: 0,
        };
        let mut execution = FinancialEvent {
            scope: projection.scope().clone(),
            event_id: "execute".into(),
            source_sha256: "d".repeat(64),
            effective_at: now,
            available_at: now,
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::ExecuteReservedBondOrder {
                order_id: "o".into(),
                trade_id: "trade".into(),
                quote: quote.clone(),
                commission: fee,
            },
        };
        assert!(
            engine
                .execute_sandbox_bond_limit(&mut projection, &terms, execution.clone(), 1)
                .is_err()
        );
        engine.process_quote_tick(&tick);
        let (_, _, mut live) = reserved_buy("production");
        let mut live_event = execution.clone();
        live_event.scope = live.scope().clone();
        assert!(
            engine
                .execute_sandbox_bond_limit(&mut live, &terms, live_event, 1)
                .is_err()
        );
        assert_eq!(live.revision(), 1);
        assert!(
            engine
                .execute_sandbox_bond_limit(&mut projection, &terms, execution.clone(), 1)
                .unwrap()
                .is_none()
        );
        let mut partial = execution.clone();
        partial.action = FinancialAction::PartiallyExecuteReservedBondOrder {
            order_id: "o".into(),
            trade_id: "partial".into(),
            quote: quote.clone(),
            commission: fee,
            quantity: Decimal::ONE,
        };
        partial.expected_revision = 0;
        assert!(
            engine
                .execute_sandbox_bond_limit(&mut projection, &terms, partial.clone(), 1)
                .is_err()
        );
        assert_eq!(projection.revision(), 1);
        partial.expected_revision = 1;

        // A different order expires at the matching clock. Neither its cash nor
        // this tick's displayed quantity may be consumed until expiry is processed.
        let mut due = projection.clone();
        let mut earlier = projection.committed_events()[0].0.clone();
        earlier.event_id = "earlier".into();
        earlier.sequence = 2;
        earlier.expected_revision = 1;
        let FinancialAction::ReserveBondOrder {
            order_id,
            position_id,
            limit,
            delta,
            expires_at,
            ..
        } = &mut earlier.action
        else {
            panic!("expected opening reservation");
        };
        *order_id = "other".into();
        *position_id = "other-position".into();
        *delta = Decimal::ONE;
        limit.clean_percent = Decimal::from(10);
        *expires_at = Some(now);
        due.apply(&terms, earlier).unwrap();
        let mut blocked = partial.clone();
        blocked.sequence = 3;
        blocked.expected_revision = 2;
        assert!(
            engine
                .execute_sandbox_bond_limit(&mut due, &terms, blocked, 1)
                .unwrap_err()
                .to_string()
                .contains("deadline")
        );
        assert_eq!(due.revision(), 2);
        assert_eq!(due.reserved_bond_orders().count(), 2);

        let (preview, _) = engine
            .execute_sandbox_bond_limit(&mut projection, &terms, partial, 1)
            .unwrap()
            .unwrap();
        assert_eq!(preview.dirty_consideration.amount_nanos, 796_340_000_000);
        execution.event_id = "remainder".into();
        execution.sequence = 3;
        execution.expected_revision = 2;
        assert!(
            engine
                .execute_sandbox_bond_limit(&mut projection, &terms, execution.clone(), 1)
                .unwrap()
                .is_none()
        );
        engine.process_quote_tick(&tick);
        assert!(
            engine
                .execute_sandbox_bond_limit(&mut projection, &terms, execution.clone(), 1)
                .is_err()
        );
        let refresh = |symbol: &str, at: u64| {
            Bond::new(
                tick.instrument_id,
                Symbol::from(symbol),
                1_u64.into(),
                100_u64.into(),
                at.into(),
                at.into(),
                2,
                &terms,
            )
            .unwrap()
        };
        assert!(engine.refresh_sandbox_bond(refresh("OTHER", 3)).is_err());
        assert!(engine.refresh_sandbox_bond(refresh("OFZ", 4)).is_err());
        assert!(
            engine
                .update_instrument(InstrumentAny::Bond(refresh("OFZ", 3)))
                .is_err()
        );
        engine.refresh_sandbox_bond(refresh("OFZ", 3)).unwrap();
        assert!(engine.refresh_sandbox_bond(refresh("OFZ", 1)).is_err());
        assert!(engine.sandbox_bond_quote().is_none());
        let later = UnixNanos::from(4_u64);
        clock.borrow_mut().advance_time(later, true);
        tick.ts_event = later;
        tick.ts_init = later;
        tick.bid_price = Price::from("97.01");
        tick.ask_size = Quantity::from(units);
        engine.process_quote_tick(&tick);
        execution.effective_at = later;
        execution.available_at = later;
        quote.trade_at = later;
        execution.action = FinancialAction::ExecuteReservedBondOrder {
            order_id: "o".into(),
            trade_id: "trade".into(),
            quote,
            commission: ExactMoney {
                currency,
                amount_nanos: 1_000_000_000,
            },
        };
        let result = engine
            .execute_sandbox_bond_limit(&mut projection, &terms, execution, 1)
            .unwrap();
        assert_eq!(result.is_some(), units == 2);
        assert_eq!(projection.pending_bond_fills().count(), units as usize);
        assert_eq!(projection.balance(currency), Some(2_000_000_000_000));

        if units == 1 {
            projection
                .advance_bond_deadline(&terms, 5_u64.into())
                .unwrap();
        }
        let cost = if units == 1 {
            796_340_000_000
        } else {
            1_593_680_000_000
        };
        assert!(projection.reserved_bond_order("o").is_none());
        assert_eq!(projection.reserved_bond_cash(currency).unwrap(), cost);
        projection
            .advance_bond_deadline(&terms, 6_u64.into())
            .unwrap();
        assert_eq!(projection.balance(currency), Some(2_000_000_000_000 - cost));
        assert_eq!(
            projection.untendered_bond_title("p").unwrap(),
            Decimal::from(units)
        );
        assert_eq!(projection.reserved_bond_cash(currency).unwrap(), 0);
    }

    #[rstest::rstest]
    fn everdeep_bond_matching_preview_uses_native_depth_without_consuming_it() {
        let (bond, terms, mut projection) = reserved_buy("backtest");
        let scope = projection.scope().clone();
        let instrument = bond.id();
        let order = projection.reserved_bond_order("o").unwrap();
        let fee = order.fee_bound;
        let currency = fee.currency;
        let limit = order.limit.clone();
        let mut depth = OrderBook::new(instrument, BookType::L3_MBO);
        depth.add(
            BookOrder::new(OrderSide::Buy, Price::from("97.00"), Quantity::from(3), 1),
            0,
            1,
            3_u64.into(),
        );
        depth.add(
            BookOrder::new(OrderSide::Sell, Price::from("98.00"), Quantity::from(1), 2),
            0,
            2,
            3_u64.into(),
        );
        let quote = PublishedBondQuote {
            trade_at: 3_u64.into(),
            available_at: 3_u64.into(),
            clean_percent: Decimal::from(98),
            ..limit
        };
        let now = UnixNanos::from(3_u64);
        assert!(
            preview_limit_execution(&depth, order, &terms, &quote, fee, now, 0)
                .unwrap()
                .is_none()
        );
        depth.add(
            BookOrder::new(OrderSide::Sell, Price::from("99.00"), Quantity::from(1), 3),
            0,
            3,
            now,
        );
        assert!(
            preview_limit_execution(&depth, order, &terms, &quote, fee, now, 0)
                .unwrap()
                .is_none()
        );
        depth.add(
            BookOrder::new(OrderSide::Sell, Price::from("98.00"), Quantity::from(3), 4),
            0,
            4,
            now,
        );
        // The best ask aggregates both L3 orders. Check individual FIFO quantities as well.
        let level = Price::from("98.00");
        // BookOrder equality only compares IDs, so snapshot all economic fields.
        let snapshot = |book: &OrderBook| {
            book.get_orders_at_level(level, OrderSide::Buy)
                .into_iter()
                .map(|o| (o.order_id, o.side, o.price, o.size))
                .collect::<Vec<_>>()
        };
        let before = snapshot(&depth);
        assert_eq!(
            before,
            vec![
                (2, Some(OrderSide::Sell), level, Quantity::from(1)),
                (4, Some(OrderSide::Sell), level, Quantity::from(3)),
            ]
        );
        let preview = preview_limit_execution(&depth, order, &terms, &quote, fee, now, 0)
            .unwrap()
            .unwrap();
        assert_eq!(preview.clean_price, Price::from("98.00"));
        assert_eq!(preview.quantity, Quantity::from(2));
        assert_eq!(preview.dirty_consideration.amount_nanos, 1_592_680_000_000);
        assert_eq!(preview.book_sequence, 4);
        assert_eq!(depth.best_ask_size(), Some(Quantity::from(4)));
        assert_eq!(
            depth.get_quantity_at_level(level, OrderSide::Buy, 0),
            Quantity::from(4)
        );
        assert_eq!(snapshot(&depth), before);
        assert_eq!(projection.revision(), 1);
        assert_eq!(
            projection.reserved_bond_order_cash(currency).unwrap(),
            1_609_680_000_000
        );
        let incorrect = PublishedBondQuote {
            clean_percent: Decimal::from(99),
            ..quote.clone()
        };
        assert!(preview_limit_execution(&depth, order, &terms, &incorrect, fee, now, 0).is_err());
        let later = PublishedBondQuote {
            trade_at: 4_u64.into(),
            available_at: 4_u64.into(),
            ..quote.clone()
        };
        assert!(
            preview_limit_execution(&depth, order, &terms, &later, fee, 4_u64.into(), 0).is_err()
        );
        let expired = PublishedBondQuote {
            trade_at: 5_u64.into(),
            available_at: 5_u64.into(),
            ..quote.clone()
        };
        assert!(
            preview_limit_execution(&depth, order, &terms, &expired, fee, 5_u64.into(), 2).is_err()
        );
        let execution = FinancialEvent {
            scope: FinancialScope {
                dataset: "fixture".into(),
                environment: "backtest".into(),
                account: "MOEX-001".into(),
            },
            event_id: "execute".into(),
            source_sha256: "d".repeat(64),
            effective_at: now,
            available_at: now,
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::ExecuteReservedBondOrder {
                order_id: "o".into(),
                trade_id: "trade".into(),
                quote,
                commission: fee,
            },
        };
        // A separate three-unit order leaves enough quantity and depth for an
        // identical partial event to pass the preview a second time. The
        // idempotent receipt must not cause another liquidity debit.
        let mut partial_projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 3_000_000_000_000,
            }],
        )
        .unwrap();
        let original = projection.committed_events()[0].0.clone();
        let mut three = original;
        if let FinancialAction::ReserveBondOrder { delta, .. } = &mut three.action {
            *delta = Decimal::from(3);
        } else {
            panic!("expected reservation");
        }
        partial_projection.apply(&terms, three).unwrap();
        let mut partial_depth = depth.clone();
        let mut partial = execution.clone();
        if let FinancialAction::ExecuteReservedBondOrder {
            order_id,
            trade_id,
            quote,
            commission,
        } = partial.action
        {
            partial.action = FinancialAction::PartiallyExecuteReservedBondOrder {
                order_id,
                trade_id,
                quote,
                commission,
                quantity: Decimal::ONE,
            };
        } else {
            panic!("expected execution");
        }
        let (partial_preview, _) = execute_reserved_limit(
            &mut partial_depth,
            &mut partial_projection,
            &terms,
            partial.clone(),
            now,
            0,
        )
        .unwrap()
        .unwrap();
        assert_eq!(partial_preview.quantity, Quantity::from(1));
        assert_eq!(
            partial_projection.reserved_bond_order("o").unwrap().delta,
            Decimal::from(2)
        );
        let remaining = snapshot(&partial_depth);
        let count = partial_depth.update_count;
        assert!(
            execute_reserved_limit(
                &mut partial_depth,
                &mut partial_projection,
                &terms,
                partial,
                now,
                0
            )
            .is_err()
        );
        assert_eq!(partial_projection.revision(), 2);
        assert_eq!(snapshot(&partial_depth), remaining);
        assert_eq!(partial_depth.update_count, count);

        let stale = FinancialEvent {
            expected_revision: 0,
            ..execution.clone()
        };
        assert!(
            execute_reserved_limit(&mut depth, &mut projection, &terms, stale, now, 0).is_err()
        );
        assert_eq!(projection.revision(), 1);
        assert_eq!(depth.best_ask_size(), Some(Quantity::from(4)));
        assert_eq!(
            depth.get_quantity_at_level(level, OrderSide::Buy, 0),
            Quantity::from(4)
        );
        assert_eq!(snapshot(&depth), before);
        assert_eq!(depth.update_count, 4);
        let (_, receipt) = execute_reserved_limit(
            &mut depth,
            &mut projection,
            &terms,
            execution.clone(),
            now,
            0,
        )
        .unwrap()
        .unwrap();
        assert_eq!(receipt.revision, 2);
        assert!(projection.reserved_bond_order("o").is_none());
        assert_eq!(
            projection.reserved_bond_cash(currency).unwrap(),
            1_593_680_000_000
        );
        assert_eq!(projection.balance(currency), Some(2_000_000_000_000));
        assert_eq!(depth.best_ask_size(), Some(Quantity::from(2)));
        assert_eq!(
            depth.get_quantity_at_level(level, OrderSide::Buy, 0),
            Quantity::from(2)
        );
        assert_eq!(
            depth.get_quantity_at_level(Price::from("99.00"), OrderSide::Buy, 0),
            Quantity::from(1)
        );
        let rest = depth.get_orders_at_level(Price::from("98.00"), OrderSide::Buy);
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].order_id, 4);
        assert_eq!(rest[0].size, Quantity::from(2));
        assert_eq!(depth.ts_last, now);
        assert_eq!(depth.sequence, 4);
        assert!(
            execute_reserved_limit(&mut depth, &mut projection, &terms, execution, now, 0).is_err()
        );
        assert_eq!(depth.best_ask_size(), Some(Quantity::from(2)));
        assert_eq!(
            depth.get_quantity_at_level(level, OrderSide::Buy, 0),
            Quantity::from(2)
        );
        assert_eq!(
            depth.get_quantity_at_level(Price::from("99.00"), OrderSide::Buy, 0),
            Quantity::from(1)
        );
        projection
            .advance_bond_deadline(&terms, 6_u64.into())
            .unwrap();
        assert_eq!(projection.balance(currency), Some(406_320_000_000));
        assert_eq!(
            projection.position("p").unwrap().quantity(),
            Decimal::from(2)
        );

        // Round trip: sell settled title against bid-side depth, not the asks.
        // An oversized sell must fail without reserving or consuming anything.
        let now = UnixNanos::from(7_u64);
        let settlement = UnixNanos::from(9_u64);
        let sell_limit = PublishedBondQuote {
            instrument,
            terms_id: "bond".into(),
            trade_at: now,
            settlement_at: settlement,
            available_at: now,
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(96),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let reserve = |delta| FinancialEvent {
            scope: scope.clone(),
            event_id: "sell-order".into(),
            source_sha256: "e".repeat(64),
            effective_at: now,
            available_at: now,
            sequence: 4,
            expected_revision: 3,
            action: FinancialAction::ReserveBondOrder {
                order_id: "sell".into(),
                position_id: "p".into(),
                bond: bond.clone(),
                limit: sell_limit.clone(),
                delta,
                fee_bound: fee,
                expires_at: None,
            },
        };
        assert!(
            projection
                .apply(&terms, reserve(Decimal::from(-3)))
                .is_err()
        );
        assert_eq!(projection.revision(), 3);
        assert!(projection.reserved_bond_order("sell").is_none());
        projection
            .apply(&terms, reserve(Decimal::from(-1)))
            .unwrap();
        let mut sell_depth = OrderBook::new(instrument, BookType::L3_MBO);
        sell_depth.add(
            BookOrder::new(OrderSide::Buy, Price::from("97.00"), Quantity::from(3), 10),
            0,
            1,
            now,
        );
        sell_depth.add(
            BookOrder::new(OrderSide::Sell, Price::from("98.00"), Quantity::from(1), 11),
            0,
            2,
            now,
        );
        let sale = FinancialEvent {
            scope,
            event_id: "sell-execution".into(),
            source_sha256: "f".repeat(64),
            effective_at: now,
            available_at: now,
            sequence: 5,
            expected_revision: 4,
            action: FinancialAction::ExecuteReservedBondOrder {
                order_id: "sell".into(),
                trade_id: "sell-trade".into(),
                quote: PublishedBondQuote {
                    clean_percent: Decimal::from(97),
                    ..sell_limit
                },
                commission: fee,
            },
        };
        let (preview, receipt) =
            execute_reserved_limit(&mut sell_depth, &mut projection, &terms, sale, now, 0)
                .unwrap()
                .unwrap();
        assert_eq!(receipt.revision, 5);
        assert_eq!(preview.side, OrderSide::Sell);
        assert_eq!(preview.dirty_consideration.amount_nanos, 788_340_000_000);
        assert_eq!(sell_depth.best_bid_size(), Some(Quantity::from(2)));
        assert_eq!(sell_depth.best_ask_size(), Some(Quantity::from(1)));
        assert_eq!(
            projection.position("p").unwrap().quantity(),
            Decimal::from(2)
        );
        assert_eq!(projection.balance(currency), Some(406_320_000_000));
        projection
            .advance_bond_deadline(&terms, settlement)
            .unwrap();
        assert_eq!(projection.position("p").unwrap().quantity(), Decimal::ONE);
        assert_eq!(projection.balance(currency), Some(1_193_660_000_000));
    }
}

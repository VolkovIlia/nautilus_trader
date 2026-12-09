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

//! Exact, read-only bond portfolio valuation on a settled and pending-trade basis.

use std::collections::{BTreeMap, HashSet};

use anyhow::{Context, ensure};
use nautilus_core::UnixNanos;
use nautilus_model::{
    financial::{CashAuthority, ExactMoney, FinancialProjection, PublishedBondQuote, QuantityUnit, TermsBook},
    identifiers::{AccountId, InstrumentId},
    instruments::Bond,
    types::Currency,
};
use rust_decimal::Decimal;

/// Point-in-time valuation evidence. No market price or ACI is synthesized.
#[derive(Clone, Debug)]
pub struct BondMark {
    pub bond: Bond,
    pub quote: PublishedBondQuote,
}

/// Exact per-instrument values; unsettled trades are separate from title.
#[derive(Clone, Debug, PartialEq)]
pub struct BondExposure {
    pub instrument: InstrumentId,
    pub settled_quantity: Decimal,
    pub unsettled_delta: Decimal,
    pub settled_value_nanos: i128,
    pub unsettled_value_nanos: i128,
    pub settlement_cash_nanos: i128,
    pub realized_nanos: i128,
    pub unrealized_nanos: i128,
}

/// An isolated calculated wallet's economic snapshot. All monetary values
/// are signed nanounits in the declared currency, with no floating arithmetic.
/// Reserves reduce available cash, not economic equity.
#[derive(Clone, Debug, PartialEq)]
pub struct BondAccountSnapshot {
    pub account: AccountId,
    pub currency: Currency,
    pub revision: u64,
    pub at: UnixNanos,
    pub cash_nanos: i128,
    pub order_reserve_nanos: i128,
    pub settlement_reserve_nanos: i128,
    pub available_cash_nanos: i128,
    pub coupon_receivable_nanos: i128,
    pub coupon_realized_nanos: i128,
    pub coupon_unrealized_nanos: i128,
    pub equity_nanos: i128,
    pub realized_nanos: i128,
    pub unrealized_nanos: i128,
    pub exposures: Vec<BondExposure>,
}

fn add(a: i128, b: i128) -> anyhow::Result<i128> { a.checked_add(b).context("bond valuation overflow") }
fn sub(a: i128, b: i128) -> anyhow::Result<i128> { a.checked_sub(b).context("bond valuation overflow") }
fn exact(value: ExactMoney, currency: Currency) -> anyhow::Result<i128> {
    ensure!(value.currency == currency, "bond valuation currency mismatch");
    Ok(value.amount_nanos)
}
fn exposure(id: InstrumentId) -> BondExposure {
    BondExposure {
        instrument: id, settled_quantity: Decimal::ZERO, unsettled_delta: Decimal::ZERO,
        settled_value_nanos: 0, unsettled_value_nanos: 0, settlement_cash_nanos: 0,
        realized_nanos: 0, unrealized_nanos: 0,
    }
}

/// Values the financial ledger at an explicit clock using only visible marks.
/// Trade-date equity includes unsettled purchases/sales and their cash
/// obligations; coupon claims are separate assets. Open orders are not trades.
///
/// # Errors
/// Rejects wrong scope, mixed books, missing/stale/future marks, unknown coupon
/// amounts, invalid quote economics or overflowing arithmetic.
pub fn value_account(
    projection: &FinancialProjection, book: &TermsBook, account: AccountId,
    currency: Currency, marks: &[BondMark], at: UnixNanos, max_age_ns: u64,
) -> anyhow::Result<BondAccountSnapshot> {
    ensure!(projection.scope().account == account.to_string()
        && projection.scope().environment == "backtest"
        && projection.cash_authority() == CashAuthority::Calculated
        && projection.is_single_currency_bond_book(currency),
        "bond valuation requires a single-currency calculated backtest ledger");
    ensure!(!at.is_zero() && projection.last_effective().is_none_or(|last| last <= at)
        && projection.next_bond_deadline().is_none_or(|deadline| at < deadline),
        "bond valuation requires a current fully processed ledger");
    let mut index = BTreeMap::new();
    for mark in marks {
        let quote = &mark.quote;
        ensure!(quote.instrument == mark.bond.id() && mark.bond.currency() == currency
            && quote.trade_at <= at && quote.available_at <= quote.trade_at
            && at.as_u64() - quote.trade_at.as_u64() <= max_age_ns
            && quote.trade_at == quote.settlement_at,
            "bond mark must be a visible same-day valuation observation");
        mark.bond.consideration(book, quote, Decimal::ONE, QuantityUnit::Native)?;
        ensure!(index.insert(quote.instrument, mark).is_none(), "duplicate bond valuation mark");
    }
    let mut values = BTreeMap::new();
    let mut used = HashSet::new();
    for (_, position) in projection.positions() {
        let id = position.instrument();
        let entry = values.entry(id).or_insert_with(|| exposure(id));
        entry.realized_nanos = add(entry.realized_nanos, position.realized(currency))?;
        let qty = position.quantity();
        ensure!(qty >= Decimal::ZERO, "short bond position unsupported");
        if qty.is_zero() { continue; }
        let mark = index.get(&id).context("missing open bond mark")?;
        used.insert(id);
        ensure!(position.last_at() <= mark.quote.trade_at, "mark predates settled title");
        let value = exact(mark.bond.consideration(book, &mark.quote, qty, QuantityUnit::Native)?.dirty()?, currency)?;
        entry.settled_quantity = entry.settled_quantity.checked_add(qty).context("bond quantity overflow")?;
        entry.settled_value_nanos = add(entry.settled_value_nanos, value)?;
        entry.unrealized_nanos = add(entry.unrealized_nanos,
            exact(mark.bond.unrealized(book, &mark.quote, position)?, currency)?)?;
    }
    for pending in projection.pending_bond_fills() {
        let id = pending.quote.instrument;
        let mark = index.get(&id).context("missing unsettled bond mark")?;
        used.insert(id);
        ensure!(pending.quote.trade_at <= mark.quote.trade_at, "mark predates confirmed trade");
        let entry = values.entry(id).or_insert_with(|| exposure(id));
        let magnitude = exact(mark.bond.consideration(book, &mark.quote, pending.delta.abs(),
            QuantityUnit::Native)?.dirty()?, currency)?;
        let marked = if pending.delta > Decimal::ZERO { magnitude } else { sub(0, magnitude)? };
        let consideration = exact(pending.quote.consideration(book, pending.delta,
            QuantityUnit::Native)?.dirty()?, currency)?;
        let cash = sub(sub(0, consideration)?, exact(pending.commission, currency)?)?;
        entry.unsettled_delta = entry.unsettled_delta.checked_add(pending.delta).context("pending quantity overflow")?;
        entry.unsettled_value_nanos = add(entry.unsettled_value_nanos, marked)?;
        entry.settlement_cash_nanos = add(entry.settlement_cash_nanos, cash)?;
        entry.unrealized_nanos = add(entry.unrealized_nanos, add(marked, cash)?)?;
    }
    ensure!(used.len() == index.len(), "unused bond valuation mark");
    let cash = projection.balance(currency).context("missing bond cash")?;
    let order_reserve = projection.reserved_bond_order_cash(currency)?;
    let settlement_reserve = projection.reserved_bond_cash(currency)?;
    let available = sub(sub(cash, order_reserve)?, settlement_reserve)?;
    ensure!(available >= 0, "negative free bond cash");
    let mut receivable = 0;
    let mut coupon_realized = 0;
    let mut coupon_unrealized = 0;
    for (_, claim) in projection.claims() {
        let outstanding = claim.outstanding().context("unknown coupon receivable")?;
        ensure!(claim.funding().iter().all(|money| money.amount_nanos == 0),
            "coupon funding requirements not supported in isolated valuation");
        receivable = add(receivable, outstanding)?;
        coupon_realized = add(coupon_realized, claim.realized())?;
        coupon_unrealized = add(coupon_unrealized, sub(outstanding, claim.outstanding_basis())?)?;
    }
    let mut equity = add(cash, receivable)?;
    let mut realized = coupon_realized;
    let mut unrealized = coupon_unrealized;
    for entry in values.values() {
        equity = add(equity, add(entry.settled_value_nanos,
            add(entry.unsettled_value_nanos, entry.settlement_cash_nanos)?)?)?;
        realized = add(realized, entry.realized_nanos)?;
        unrealized = add(unrealized, entry.unrealized_nanos)?;
    }
    Ok(BondAccountSnapshot {
        account, currency, revision: projection.revision(), at,
        cash_nanos: cash, order_reserve_nanos: order_reserve,
        settlement_reserve_nanos: settlement_reserve, available_cash_nanos: available,
        coupon_receivable_nanos: receivable, coupon_realized_nanos: coupon_realized,
        coupon_unrealized_nanos: coupon_unrealized, equity_nanos: equity,
        realized_nanos: realized, unrealized_nanos: unrealized,
        exposures: values.into_values().collect(),
    })
}

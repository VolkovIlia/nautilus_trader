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

//! Conservative, account-scoped futures order reservations.
//! The caller owns the book and financial projection exclusively; no broker or
//! native order dispatch is performed by these calculations.

use std::collections::{BTreeMap, HashSet};

use anyhow::{Context, ensure};
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;

use crate::{identifiers::InstrumentId, types::Currency};
use super::{
    CashAuthority, ExactMoney, FinancialAction, FinancialEvent, FinancialProjection,
    FinancialReceipt, FinancialScope, MarginKind, PositionTreatment, QuantityUnit,
    QuoteConvention, Side, TermsBook, VariationFormula,
};

/// Explicit full-fill limit intent in native contract units.
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesOrderIntent {
    pub id: String,
    pub position_id: String,
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub source_sha256: String,
    pub formula: VariationFormula,
    pub side: Side,
    pub quantity: Decimal,
    pub limit: Decimal,
    pub fee_bound: ExactMoney,
    pub at: UnixNanos,
    pub expires_at: UnixNanos,
}

/// Gross requirements; initial and maintenance are alternatives for the same
/// positions. Pending orders are conservatively funded independently.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FuturesCollateral {
    pub cash: ExactMoney,
    pub position_initial: ExactMoney,
    pub position_maintenance: ExactMoney,
    pub order_reserve: ExactMoney,
    pub required: ExactMoney,
}

impl FuturesCollateral {
    /// Negative available cash indicates a deficit, not credit permission.
    pub fn available(self) -> anyhow::Result<ExactMoney> {
        self.cash.checked_sub(self.required)
    }
}

/// A current, independently sourced risk mark. Forced equity reductions
/// initially require observation and publication on the execution clock.
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesRiskMark {
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub source_sha256: String,
    pub observed_at: UnixNanos,
    pub available_at: UnixNanos,
    pub price: Decimal,
    pub formula: VariationFormula,
}

/// Cash-based collateral classification. Between clearing boundaries this
/// is not a mark-to-market equity assessment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FuturesCashMarginStatus {
    Funded,
    InitialDeficit,
    MaintenanceDeficit,
    NegativeCash,
}

impl FuturesCollateral {
    #[must_use]
    pub fn cash_status(self) -> FuturesCashMarginStatus {
        if self.cash.amount_nanos < 0 {
            FuturesCashMarginStatus::NegativeCash
        } else if self.cash.amount_nanos < self.position_maintenance.amount_nanos {
            FuturesCashMarginStatus::MaintenanceDeficit
        } else if self.cash.amount_nanos < self.required.amount_nanos {
            FuturesCashMarginStatus::InitialDeficit
        } else {
            FuturesCashMarginStatus::Funded
        }
    }
}

/// In-memory reservation owner. Intents and cancellations are not journaled
/// by FinancialProjection; this book is not a durable recovery mechanism.
#[derive(Clone, Debug)]
pub struct FuturesOrderReservations {
    scope: FinancialScope,
    currency: Currency,
    open: BTreeMap<String, FuturesOrderIntent>,
    seen: HashSet<String>,
    last_at: Option<UnixNanos>,
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 480 && id.trim() == id && !id.chars().any(char::is_control)
}

fn signed(side: Side, quantity: Decimal) -> Decimal {
    match side { Side::Buy => quantity, Side::Sell => -quantity }
}

impl FuturesOrderReservations {
    /// Creates an empty, isolated RUB backtest reservation book.
    pub fn new(scope: FinancialScope, currency: Currency) -> anyhow::Result<Self> {
        ensure!(scope.environment == "backtest" && valid_id(&scope.dataset)
            && valid_id(&scope.account) && currency.code.as_str() == "RUB",
            "invalid futures reservation scope");
        Ok(Self { scope, currency, open: BTreeMap::new(), seen: HashSet::new(), last_at: None })
    }

    fn check(&self, projection: &FinancialProjection, at: UnixNanos) -> anyhow::Result<()> {
        ensure!(projection.scope() == &self.scope
            && projection.cash_authority() == CashAuthority::Calculated
            && projection.is_isolated_futures_book(self.currency),
            "futures reservation scope or financial inventory mismatch");
        ensure!(!at.is_zero() && self.last_at.is_none_or(|last| last <= at)
            && projection.last_effective().is_none_or(|last| last <= at),
            "out-of-order futures reservation clock");
        Ok(())
    }

    fn order_margin(&self, book: &TermsBook, order: &FuturesOrderIntent, at: UnixNanos)
        -> anyhow::Result<ExactMoney> {
        ensure!(order.at <= at && at < order.expires_at, "expired or future futures reservation");
        let terms = book.resolve(order.instrument, at, at)?;
        ensure!(terms.id == order.terms_id && terms.source_sha256 == order.source_sha256
            && terms.money.currency == self.currency
            && matches!(terms.money.quotation, QuoteConvention::Points { .. }),
            "missing or changed futures order terms");
        let money = terms.money;
        ensure!(order.quantity > Decimal::ZERO
            && order.quantity.checked_rem(money.lot_size).is_some_and(|r| r.is_zero())
            && order.fee_bound.currency == self.currency && order.fee_bound.amount_nanos >= 0,
            "invalid futures quantity or fee ceiling");
        money.consideration(order.limit, order.quantity, QuantityUnit::Native)?;
        let initial = money.margin(order.side, MarginKind::Initial, order.quantity, QuantityUnit::Native)?;
        let maintenance = money.margin(order.side, MarginKind::Maintenance, order.quantity, QuantityUnit::Native)?;
        ExactMoney { currency: self.currency, amount_nanos: initial.amount_nanos.max(maintenance.amount_nanos) }
            .checked_add(order.fee_bound)
    }

    /// Recompute gross collateral at the current clock; stale orders must
    /// be canceled or explicitly expired before another order can be admitted.
    pub fn collateral(&self, projection: &FinancialProjection, book: &TermsBook, at: UnixNanos)
        -> anyhow::Result<FuturesCollateral> {
        self.check(projection, at)?;
        let zero = ExactMoney { currency: self.currency, amount_nanos: 0 };
        let mut initial = zero;
        let mut maintenance = zero;
        for (_, p) in projection.positions().filter(|(_, p)| !p.quantity().is_zero()) {
            let terms = book.resolve(p.instrument(), at, at)?;
            ensure!(terms.money.currency == self.currency
                && matches!(terms.money.quotation, QuoteConvention::Points { .. }),
                "invalid dated futures position terms");
            let side = if p.quantity() > Decimal::ZERO { Side::Buy } else { Side::Sell };
            initial = initial.checked_add(terms.money.margin(side, MarginKind::Initial,
                p.quantity().abs(), QuantityUnit::Native)?)?;
            maintenance = maintenance.checked_add(terms.money.margin(side, MarginKind::Maintenance,
                p.quantity().abs(), QuantityUnit::Native)?)?;
        }
        let mut order_reserve = zero;
        for order in self.open.values() {
            order_reserve = order_reserve.checked_add(self.order_margin(book, order, at)?)?;
        }
        let required = ExactMoney { currency: self.currency,
            amount_nanos: initial.amount_nanos.max(maintenance.amount_nanos) }.checked_add(order_reserve)?;
        let cash = ExactMoney { currency: self.currency, amount_nanos:
            projection.balance(self.currency).context("missing futures cash")? };
        Ok(FuturesCollateral { cash, position_initial: initial, position_maintenance: maintenance,
            order_reserve, required })
    }

    /// Reserve full directional collateral and the maximum fee, without
    /// assuming netting credits or anticipated PnL. Failure is atomic.
    pub fn reserve(&mut self, projection: &FinancialProjection, book: &TermsBook,
        order: FuturesOrderIntent, now: UnixNanos) -> anyhow::Result<FuturesCollateral> {
        self.check(projection, now)?;
        ensure!(order.at == now && valid_id(&order.id) && valid_id(&order.position_id)
            && !self.seen.contains(&order.id) && self.open.len() < 4096
            && !self.open.values().any(|o| o.position_id == order.position_id),
            "invalid, duplicate or concurrent futures order identity");
        self.order_margin(book, &order, now)?;
        if let Some(position) = projection.position(&order.position_id) {
            ensure!(position.instrument() == order.instrument
                && position.treatment() == PositionTreatment::Futures(order.formula)
                && !position.quantity().is_zero(), "invalid futures position cycle");
            let next = position.quantity().checked_add(signed(order.side, order.quantity))
                .context("futures quantity overflow")?;
            ensure!(next.is_zero() || next.is_sign_negative() == position.quantity().is_sign_negative(),
                "futures position flip requires explicit split");
        }
        let mut staged = self.clone();
        staged.seen.insert(order.id.clone());
        staged.open.insert(order.id.clone(), order);
        staged.last_at = Some(now);
        let collateral = staged.collateral(projection, book, now)?;
        ensure!(collateral.available()?.amount_nanos >= 0, "insufficient futures order collateral");
        *self = staged;
        Ok(collateral)
    }

    /// Cancel an unexecuted order. Identity remains retired.
    pub fn cancel(&mut self, id: &str, now: UnixNanos) -> anyhow::Result<()> {
        ensure!(!now.is_zero() && self.last_at.is_none_or(|last| last <= now),
            "out-of-order futures cancellation");
        self.open.remove(id).context("unknown futures reservation")?;
        self.last_at = Some(now);
        Ok(())
    }

    /// Active intents in immutable identity order. The matching owner applies
    /// its own deterministic price and time priority.
    pub fn orders(&self) -> impl Iterator<Item = &FuturesOrderIntent> {
        self.open.values()
    }

    /// Retained order intent for a matching preflight.
    #[must_use]
    pub fn order(&self, id: &str) -> Option<&FuturesOrderIntent> { self.open.get(id) }

    /// Earliest active order expiration, for native simulation timers.
    #[must_use]
    pub fn next_expiry(&self) -> Option<UnixNanos> {
        self.open.values().map(|order| order.expires_at).min()
    }

    /// Release every expired reservation in stable identity order.
    pub fn expire(&mut self, now: UnixNanos) -> anyhow::Result<Vec<String>> {
        ensure!(!now.is_zero() && self.last_at.is_none_or(|last| last <= now),
            "out-of-order futures expiration");
        let ids: Vec<_> = self.open.iter().filter(|(_, o)| o.expires_at <= now)
            .map(|(id, _)| id.clone()).collect();
        for id in &ids { self.open.remove(id); }
        self.last_at = Some(now);
        Ok(ids)
    }

    /// Apply a sourced forced reduction on an underfunded cash account.
    /// All active orders must be canceled first. No additional reserve is
    /// required to close risk, and the remaining account may still be in deficit.
    /// The matching owner must separately stage actual executable liquidity.
    ///
    /// # Errors
    /// Rejects funded/initial-only deficits, risk increases, flips, stale terms,
    /// mismatched evidence or duplicate trades. Financial state is atomic.
    pub fn execute_cash_liquidation(&mut self, projection: &mut FinancialProjection,
        book: &TermsBook, event: FinancialEvent, now: UnixNanos) -> anyhow::Result<FinancialReceipt> {
        self.execute_liquidation(projection, book, event, now, None)
    }

    /// Compute current economic equity using complete same-clock marks.
    /// No clearing or cash posting occurs.
    pub fn marked_equity(&self, projection: &FinancialProjection, book: &TermsBook,
        marks: &[FuturesRiskMark], now: UnixNanos) -> anyhow::Result<ExactMoney> {
        self.check(projection, now)?;
        let mut index = BTreeMap::new();
        for mark in marks {
            ensure!(mark.observed_at == now && mark.available_at == now
                && mark.source_sha256.len() == 64 && mark.source_sha256.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                "equity liquidation requires current published risk marks");
            let terms = book.resolve(mark.instrument, now, now)?;
            ensure!(terms.id == mark.terms_id && terms.money.currency == self.currency
                && matches!(terms.money.quotation, QuoteConvention::Points { .. }),
                "invalid equity liquidation mark terms");
            ensure!(index.insert(mark.instrument, mark).is_none(), "duplicate futures risk mark");
        }
        let mut equity = self.collateral(projection, book, now)?.cash;
        let mut positions: Vec<_> = projection.positions().filter(|(_, p)| !p.quantity().is_zero()).collect();
        positions.sort_unstable_by(|a, b| a.0.cmp(b.0));
        for (_, position) in positions {
            let mark = index.get(&position.instrument()).context("missing open futures risk mark")?;
            ensure!(position.treatment() == PositionTreatment::Futures(mark.formula),
                "risk mark variation formula mismatch");
            let terms = book.resolve(position.instrument(), now, now)?;
            equity = equity.checked_add(position.unrealized(terms.money, now, mark.price, None)?)?;
        }
        Ok(equity)
    }

    /// Force a strictly reducing fill when independently marked equity is below
    /// maintenance, even when settled cash still satisfies the margin requirement.
    /// Marks and breach are recomputed by the financial owner, not trusted as a flag.
    pub fn execute_equity_liquidation(&mut self, projection: &mut FinancialProjection,
        book: &TermsBook, event: FinancialEvent, marks: &[FuturesRiskMark], now: UnixNanos)
        -> anyhow::Result<FinancialReceipt> {
        self.execute_liquidation(projection, book, event, now, Some(marks))
    }

    fn execute_liquidation(&mut self, projection: &mut FinancialProjection,
        book: &TermsBook, event: FinancialEvent, now: UnixNanos, marks: Option<&[FuturesRiskMark]>)
        -> anyhow::Result<FinancialReceipt> {
        self.check(projection, now)?;
        ensure!(self.open.is_empty(), "cancel all active orders before futures liquidation");
        let before = self.collateral(projection, book, now)?;
        if let Some(marks) = marks {
            let equity = self.marked_equity(projection, book, marks, now)?;
            ensure!(equity.amount_nanos < before.position_maintenance.amount_nanos,
                "no marked maintenance breach");
        } else {
            ensure!(matches!(before.cash_status(), FuturesCashMarginStatus::MaintenanceDeficit
                | FuturesCashMarginStatus::NegativeCash), "no cash maintenance breach");
        }
        let FinancialAction::Fill { position_id, instrument, terms_id, treatment,
            delta, price, accrued_per_bond, commission, .. } = &event.action
            else { anyhow::bail!("liquidation requires explicit futures fill"); };
        let position = projection.position(position_id).context("missing liquidation position")?;
        let terms = book.resolve(*instrument, now, now)?;
        let quantity = position.quantity();
        ensure!(event.effective_at == now && event.available_at == now
            && position.instrument() == *instrument && position.treatment() == *treatment
            && matches!(treatment, PositionTreatment::Futures(_))
            && !quantity.is_zero() && !delta.is_zero()
            && quantity.is_sign_negative() != delta.is_sign_negative()
            && delta.abs() <= quantity.abs() && terms.id == *terms_id
            && delta.abs().checked_rem(terms.money.lot_size).is_some_and(|r| r.is_zero())
            && accrued_per_bond.is_none() && commission.currency == self.currency
            && commission.amount_nanos >= 0, "liquidation must strictly reduce the retained futures cycle");
        terms.money.consideration(*price, delta.abs(), QuantityUnit::Native)?;
        let mut staged = projection.clone();
        let receipt = staged.apply(book, event)?;
        ensure!(receipt.revision > projection.revision(), "duplicate futures liquidation");
        let after = self.collateral(&staged, book, now)?;
        ensure!(after.position_initial.amount_nanos <= before.position_initial.amount_nanos
            && after.position_maintenance.amount_nanos <= before.position_maintenance.amount_nanos,
            "liquidation increased position collateral requirement");
        *projection = staged;
        self.last_at = Some(now);
        Ok(receipt)
    }

    /// Admit an independently evidenced full fill. The exact position and
    /// remaining collateral are staged before either owner is committed.
    /// No liquidity is consumed here; a matching engine must stage its book.
    pub fn execute(&mut self, projection: &mut FinancialProjection, book: &TermsBook,
        id: &str, event: FinancialEvent, now: UnixNanos) -> anyhow::Result<FinancialReceipt> {
        self.execute_quantity(projection, book, id, event, now, false)
    }

    /// Apply a positive partial execution and retain the unused fee ceiling
    /// and directional collateral for the remaining native contracts.
    /// Full fills retain the separate strict execute API.
    /// # Errors
    /// Rejects invalid size, stale terms, limit, commission and cash deficits.
    pub fn execute_partial(&mut self, projection: &mut FinancialProjection, book: &TermsBook,
        id: &str, event: FinancialEvent, now: UnixNanos) -> anyhow::Result<FinancialReceipt> {
        self.execute_quantity(projection, book, id, event, now, true)
    }

    fn execute_quantity(&mut self, projection: &mut FinancialProjection, book: &TermsBook,
        id: &str, event: FinancialEvent, now: UnixNanos, partial: bool) -> anyhow::Result<FinancialReceipt> {
        self.check(projection, now)?;
        let order = self.open.get(id).context("unknown futures reservation")?;
        self.order_margin(book, order, now)?;
        let FinancialAction::Fill { position_id, instrument, terms_id, treatment,
            delta, price, accrued_per_bond, commission, .. } = &event.action
            else { anyhow::bail!("expected futures fill"); };
        let quantity = delta.abs();
        let terms = book.resolve(order.instrument, now, now)?;
        ensure!(quantity > Decimal::ZERO && quantity.checked_rem(terms.money.lot_size).is_some_and(|r| r.is_zero())
            && if partial { quantity < order.quantity } else { quantity == order.quantity },
            "invalid futures execution quantity");
        ensure!(event.effective_at == now && event.available_at == now
            && position_id == &order.position_id && *instrument == order.instrument
            && terms_id == &order.terms_id && *treatment == PositionTreatment::Futures(order.formula)
            && *delta == signed(order.side, quantity) && accrued_per_bond.is_none()
            && commission.currency == self.currency && commission.amount_nanos <= order.fee_bound.amount_nanos
            && match order.side { Side::Buy => *price <= order.limit, Side::Sell => *price >= order.limit },
            "futures fill differs from reservation");
        // Recompute the position direction on every slice: an unrelated
        // writer may have changed the cycle since reservation.
        if let Some(position) = projection.position(&order.position_id) {
            ensure!(position.instrument() == order.instrument
                && position.treatment() == PositionTreatment::Futures(order.formula)
                && !position.quantity().is_zero(), "invalid retained futures cycle");
            let next_qty = position.quantity().checked_add(*delta).context("futures quantity overflow")?;
            ensure!(next_qty.is_zero() || next_qty.is_sign_negative() == position.quantity().is_sign_negative(),
                "futures position flip requires explicit split");
            if partial {
                let remainder = order.quantity.checked_sub(quantity).context("futures remainder overflow")?;
                let final_qty = next_qty.checked_add(signed(order.side, remainder)).context("futures final quantity overflow")?;
                ensure!(!next_qty.is_zero() && (final_qty.is_zero()
                    || final_qty.is_sign_negative() == next_qty.is_sign_negative()),
                    "partial execution would strand or reverse a position cycle");
            }
        }
        let fee_used = commission.amount_nanos.max(0);
        let mut staged_projection = projection.clone();
        let receipt = staged_projection.apply(book, event)?;
        ensure!(receipt.revision > projection.revision(), "duplicate futures execution");
        let mut staged = self.clone();
        if partial {
            let remainder = staged.open.get_mut(id).context("missing staged futures reservation")?;
            remainder.quantity = remainder.quantity.checked_sub(quantity).context("futures remainder overflow")?;
            remainder.fee_bound.amount_nanos = remainder.fee_bound.amount_nanos.checked_sub(fee_used)
                .context("futures fee ceiling overflow")?;
        } else {
            staged.open.remove(id);
        }
        staged.last_at = Some(now);
        ensure!(staged.collateral(&staged_projection, book, now)?.available()?.amount_nanos >= 0,
            "insufficient futures collateral after execution");
        *projection = staged_projection;
        *self = staged;
        Ok(receipt)
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::financial::{DatedTerms, MarginRates, MoneyTerms};

    #[test]
    fn everdeep_futures_reservation_is_atomic_and_releases_on_fill_or_cancel() {
        let currency: Currency = "RUB".parse().unwrap();
        let money = |v: i128| ExactMoney { currency, amount_nanos: v * 1_000_000_000 };
        let instrument: InstrumentId = "FUT.MOEX".parse().unwrap();
        let scope = FinancialScope { dataset: "fixture".into(), environment: "backtest".into(), account: "MOEX-001".into() };
        let book = TermsBook::new(vec![DatedTerms {
            id: "future".into(), instrument, effective_from: 1_u64.into(),
            effective_to: None, available_at: 1_u64.into(), source_sha256: "a".repeat(64), supersedes: None,
            money: MoneyTerms { currency, lot_size: Decimal::ONE, quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE, quotation: QuoteConvention::Points { tick_value: Decimal::from(10) },
                margin: MarginRates { initial_buy: Some(Decimal::from(150)), initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)), maintenance_sell: Some(Decimal::from(120)) } },
        }]).unwrap();
        let mut projection = FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(300)]).unwrap();
        let mut orders = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let intent = |id: &str, position_id: &str, side| FuturesOrderIntent {
            id: id.into(), position_id: position_id.into(), instrument, terms_id: "future".into(),
            source_sha256: "a".repeat(64), formula, side, quantity: Decimal::ONE,
            limit: Decimal::from(100), fee_bound: money(5), at: 2_u64.into(), expires_at: 5_u64.into(),
        };
        let first = intent("first", "long", Side::Buy);
        let second = intent("second", "short", Side::Sell);
        let snapshot = orders.reserve(&projection, &book, first.clone(), 2_u64.into()).unwrap();
        assert_eq!(snapshot.order_reserve, money(155));
        assert_eq!(snapshot.available().unwrap(), money(145));
        assert!(orders.reserve(&projection, &book, second.clone(), 2_u64.into()).is_err());
        assert_eq!(orders.collateral(&projection, &book, 2_u64.into()).unwrap(), snapshot);
        orders.cancel("first", 2_u64.into()).unwrap();
        assert!(orders.reserve(&projection, &book, first, 2_u64.into()).is_err());
        assert_eq!(orders.reserve(&projection, &book, second, 2_u64.into()).unwrap().order_reserve, money(185));
        let event = |price: i64, fee: i128| FinancialEvent {
            scope: scope.clone(), event_id: "fill".into(), source_sha256: "b".repeat(64),
            effective_at: 3_u64.into(), available_at: 3_u64.into(), sequence: 1, expected_revision: 0,
            action: FinancialAction::Fill { position_id: "short".into(), instrument, terms_id: "future".into(),
                treatment: PositionTreatment::Futures(formula), trade_id: "trade".into(),
                delta: -Decimal::ONE, price: Decimal::from(price), accrued_per_bond: None, commission: money(fee) },
        };
        assert!(orders.execute(&mut projection, &book, "second", event(99, 5), 3_u64.into()).is_err());
        assert!(orders.execute(&mut projection, &book, "second", event(100, 6), 3_u64.into()).is_err());
        assert_eq!(projection.revision(), 0);
        orders.execute(&mut projection, &book, "second", event(100, 5), 3_u64.into()).unwrap();
        let after = orders.collateral(&projection, &book, 3_u64.into()).unwrap();
        assert_eq!(after.cash, money(295));
        assert_eq!(after.order_reserve, money(0));
        assert_eq!(after.position_initial, money(180));
        assert_eq!(after.position_maintenance, money(120));
        assert_eq!(after.available().unwrap(), money(115));
        assert!(orders.execute(&mut projection, &book, "second", event(100, 5), 3_u64.into()).is_err());

        // Two separate trades consume one reservation and its cumulative fee
        // ceiling. A repeated event must not reduce the remaining quantity.
        let mut partial = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        let mut wallet = FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(1000)]).unwrap();
        let mut order = intent("partial", "short", Side::Sell);
        order.quantity = Decimal::from(2);
        partial.reserve(&wallet, &book, order, 2_u64.into()).unwrap();
        let slice = event(100, 2);
        partial.execute_partial(&mut wallet, &book, "partial", slice.clone(), 3_u64.into()).unwrap();
        let remainder = partial.order("partial").unwrap();
        assert_eq!(remainder.quantity, Decimal::ONE);
        assert_eq!(remainder.fee_bound, money(3));
        let snapshot = partial.collateral(&wallet, &book, 3_u64.into()).unwrap();
        assert_eq!(snapshot.order_reserve, money(183));
        assert_eq!(snapshot.position_initial, money(180));
        assert!(partial.execute(&mut wallet, &book, "partial", slice, 3_u64.into()).is_err());
        assert_eq!(partial.collateral(&wallet, &book, 3_u64.into()).unwrap(), snapshot);
        let mut last = event(100, 4);
        last.event_id = "last".into();
        last.sequence = 2;
        last.expected_revision = 1;
        if let FinancialAction::Fill { trade_id, .. } = &mut last.action { *trade_id = "last-trade".into(); }
        assert!(partial.execute(&mut wallet, &book, "partial", last.clone(), 3_u64.into()).is_err());
        if let FinancialAction::Fill { commission, .. } = &mut last.action { *commission = money(3); }
        partial.execute(&mut wallet, &book, "partial", last, 3_u64.into()).unwrap();
        assert_eq!(wallet.balance(currency), Some(money(995).amount_nanos));
        assert_eq!(wallet.position("short").unwrap().quantity(), Decimal::from(-2));
        assert!(partial.order("partial").is_none());

        // A separate short account falls below maintenance at clearing.
        // Closing it does not require the impossible additional order reserve.
        let mut stressed = FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(200)]).unwrap();
        let mut forced = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        stressed.apply(&book, event(100, 0)).unwrap();
        let clearing = FinancialEvent {
            scope: scope.clone(), event_id: "clearing".into(), source_sha256: "a".repeat(64),
            effective_at: 4_u64.into(), available_at: 4_u64.into(), sequence: 2, expected_revision: 1,
            action: FinancialAction::Clearing { position_id: "short".into(), instrument,
                terms_id: "future".into(), price: Decimal::from(110) },
        };
        stressed.apply(&book, clearing).unwrap();
        assert_eq!(forced.collateral(&stressed, &book, 4_u64.into()).unwrap().cash_status(),
            FuturesCashMarginStatus::MaintenanceDeficit);
        let mut exit = event(110, 1);
        exit.event_id = "forced-close".into();
        exit.effective_at = 5_u64.into();
        exit.available_at = 5_u64.into();
        exit.sequence = 3;
        exit.expected_revision = 2;
        if let FinancialAction::Fill { delta, trade_id, .. } = &mut exit.action {
            *delta = -Decimal::ONE;
            *trade_id = "forced-trade".into();
        }
        assert!(forced.execute_cash_liquidation(&mut stressed, &book, exit.clone(), 5_u64.into()).is_err());
        assert_eq!(stressed.revision(), 2);
        if let FinancialAction::Fill { delta, .. } = &mut exit.action { *delta = Decimal::ONE; }
        forced.execute_cash_liquidation(&mut stressed, &book, exit.clone(), 5_u64.into()).unwrap();
        assert_eq!(stressed.balance(currency), Some(money(99).amount_nanos));
        assert_eq!(stressed.position("short").unwrap().quantity(), Decimal::ZERO);
        assert_eq!(forced.collateral(&stressed, &book, 5_u64.into()).unwrap().cash_status(),
            FuturesCashMarginStatus::Funded);
        assert!(forced.execute_cash_liquidation(&mut stressed, &book, exit, 5_u64.into()).is_err());

        // Before clearing the same short has funded cash but distressed equity.
        // A stale/favorable risk mark must never authorize the reduction.
        let mut marked = FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(200)]).unwrap();
        let mut forced = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        marked.apply(&book, event(100, 0)).unwrap();
        let now = UnixNanos::from(4_u64);
        let mut mark = FuturesRiskMark { instrument, terms_id: "future".into(),
            source_sha256: "c".repeat(64), observed_at: now, available_at: now,
            price: Decimal::from(110), formula };
        let mut exit = event(110, 1);
        exit.event_id = "equity-close".into();
        exit.effective_at = now;
        exit.available_at = now;
        exit.sequence = 2;
        exit.expected_revision = 1;
        if let FinancialAction::Fill { delta, trade_id, .. } = &mut exit.action {
            *delta = Decimal::ONE;
            *trade_id = "equity-trade".into();
        }
        assert_eq!(forced.collateral(&marked, &book, now).unwrap().cash_status(),
            FuturesCashMarginStatus::Funded);
        assert_eq!(forced.marked_equity(&marked, &book, &[mark.clone()], now).unwrap(), money(100));
        assert!(forced.execute_cash_liquidation(&mut marked, &book, exit.clone(), now).is_err());
        mark.observed_at = 3_u64.into();
        assert!(forced.execute_equity_liquidation(&mut marked, &book, exit.clone(), &[mark.clone()], now).is_err());
        mark.observed_at = now;
        mark.price = Decimal::from(100);
        assert!(forced.execute_equity_liquidation(&mut marked, &book, exit.clone(), &[mark.clone()], now).is_err());
        assert_eq!(marked.revision(), 1);
        assert_eq!(marked.balance(currency), Some(money(200).amount_nanos));
        mark.price = Decimal::from(110);
        forced.execute_equity_liquidation(&mut marked, &book, exit, &[mark.clone()], now).unwrap();
        assert_eq!(marked.balance(currency), Some(money(99).amount_nanos));
        assert_eq!(forced.marked_equity(&marked, &book, &[mark], now).unwrap(), money(99));
        assert_eq!(marked.position("short").unwrap().quantity(), Decimal::ZERO);

        let mut other = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        let empty = FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(300)]).unwrap();
        other.reserve(&empty, &book, intent("expiring", "long", Side::Buy), 2_u64.into()).unwrap();
        assert_eq!(other.expire(5_u64.into()).unwrap(), vec!["expiring".to_string()]);
        assert_eq!(other.collateral(&empty, &book, 5_u64.into()).unwrap().order_reserve, money(0));
    }
}

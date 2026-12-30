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

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    financial::{
        CashAuthority, ExactMoney, FinancialProjection, PublishedBondQuote, QuantityUnit, TermsBook,
    },
    identifiers::{AccountId, InstrumentId},
    instruments::Bond,
    types::Currency,
};
use rust_decimal::Decimal;

/// Point-in-time valuation evidence. No market price or ACI is synthesized.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BondMark {
    pub bond: Bond,
    pub quote: PublishedBondQuote,
}

/// Limit-order requirements in settlement currency nanounits and individual
/// securities. No cash, title or market liquidity has been reserved.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.portfolio")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.portfolio", frozen, get_all, from_py_object)
)]
pub struct BondOrderRequirements {
    pub currency: Currency,
    pub settlement_ns: u64,
    pub clean_nanos: i128,
    pub accrued_nanos: i128,
    pub dirty_nanos: i128,
    pub fee_bound_nanos: i128,
    pub cash_required_nanos: i128,
    pub title_required: Decimal,
}

/// Exact per-instrument values; unsettled trades are separate from title.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.portfolio")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.portfolio", frozen, get_all, from_py_object)
)]
pub struct BondExposure {
    /// Components of the settled and unsettled marks for this issue.
    pub bond_values: crate::mixed::MixedBondValues,
    pub instrument: InstrumentId,
    pub settled_quantity: Decimal,
    /// Settled units remaining after issuer tenders, open sales and unsettled sales.
    pub available_quantity: Decimal,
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
    /// Marked components before netting trade-date and settled quantities.
    pub bond_values: crate::mixed::MixedBondValues,
}

impl BondAccountSnapshot {
    pub(crate) fn instrument_values(
        &self,
        projection: &FinancialProjection,
    ) -> anyhow::Result<BTreeMap<InstrumentId, crate::mixed::MixedInstrumentValue>> {
        let mut rows = BTreeMap::new();
        for entry in &self.exposures {
            rows.insert(
                entry.instrument,
                crate::mixed::MixedInstrumentValue {
                    bond_values: Some(entry.bond_values),
                    signed_notional_nanos: add(
                        entry.settled_value_nanos,
                        entry.unsettled_value_nanos,
                    )?,
                    realized_nanos: entry.realized_nanos,
                    unrealized_nanos: entry.unrealized_nanos,
                },
            );
        }
        // Detached coupons affect PnL independently of the remaining securities.
        // The account snapshot already includes their contribution once.
        for (_, claim) in projection.claims() {
            let row = rows.entry(claim.instrument()).or_default();
            let outstanding = claim.outstanding().context("unknown coupon receivable")?;
            row.realized_nanos = add(row.realized_nanos, claim.realized())?;
            row.unrealized_nanos = add(
                row.unrealized_nanos,
                sub(outstanding, claim.outstanding_basis())?,
            )?;
        }
        Ok(rows)
    }
}

fn add(a: i128, b: i128) -> anyhow::Result<i128> {
    a.checked_add(b).context("bond valuation overflow")
}
fn sub(a: i128, b: i128) -> anyhow::Result<i128> {
    a.checked_sub(b).context("bond valuation overflow")
}
fn exact(value: ExactMoney, currency: Currency) -> anyhow::Result<i128> {
    anyhow::ensure!(
        value.currency == currency,
        "bond valuation currency mismatch"
    );
    Ok(value.amount_nanos)
}
fn exposure(id: InstrumentId) -> BondExposure {
    BondExposure {
        bond_values: crate::mixed::MixedBondValues::default(),
        instrument: id,
        settled_quantity: Decimal::ZERO,
        available_quantity: Decimal::ZERO,
        unsettled_delta: Decimal::ZERO,
        settled_value_nanos: 0,
        unsettled_value_nanos: 0,
        settlement_cash_nanos: 0,
        realized_nanos: 0,
        unrealized_nanos: 0,
    }
}

/// Values the financial ledger at an explicit clock using only visible marks.
/// Trade-date equity includes unsettled purchases/sales and their cash
/// obligations; coupon claims are separate assets. Open orders are not trades.
///
/// # Errors
/// Returns an error if it encounters wrong scope, mixed books, missing/stale/future marks,
/// unknown coupon amounts, invalid quote economics or overflowing arithmetic.
pub fn value_account(
    projection: &FinancialProjection,
    book: &TermsBook,
    account: AccountId,
    currency: Currency,
    marks: &[BondMark],
    at: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<BondAccountSnapshot> {
    anyhow::ensure!(
        projection.scope().account == account.to_string()
            && matches!(
                projection.scope().environment.as_str(),
                "backtest" | "sandbox"
            )
            && projection.cash_authority() == CashAuthority::Calculated
            && projection.is_single_currency_bond_book(currency),
        "bond valuation requires a single-currency calculated simulation ledger"
    );
    anyhow::ensure!(
        !at.is_zero()
            && projection.last_effective().is_none_or(|last| last <= at)
            && projection
                .next_bond_deadline()
                .is_none_or(|deadline| at < deadline),
        "bond valuation requires a current fully processed ledger"
    );
    let mut index = BTreeMap::new();

    for mark in marks {
        let quote = &mark.quote;
        anyhow::ensure!(
            quote.instrument == mark.bond.id()
                && mark.bond.currency() == currency
                && mark.bond.maturity_at().is_none_or(|end| at < end)
                && quote.trade_at <= at
                && quote.available_at <= quote.trade_at
                && at.as_u64() - quote.trade_at.as_u64() <= max_age_ns
                && quote.trade_at == quote.settlement_at,
            "bond mark must be a visible same-instant valuation observation"
        );
        mark.bond
            .consideration(book, quote, Decimal::ONE, QuantityUnit::Native)?;
        anyhow::ensure!(
            book.resolve(quote.instrument, at, at)?.id == quote.terms_id,
            "bond mark predates a visible terms revision"
        );
        anyhow::ensure!(
            index.insert(quote.instrument, mark).is_none(),
            "duplicate bond valuation mark"
        );
    }
    let mut values = BTreeMap::new();
    let mut used = HashSet::new();

    for (position_id, position) in projection.positions() {
        let id = position.instrument();
        let entry = values.entry(id).or_insert_with(|| exposure(id));
        entry.realized_nanos = add(entry.realized_nanos, position.realized(currency))?;
        let qty = position.quantity();
        anyhow::ensure!(qty >= Decimal::ZERO, "short bond position unsupported");
        if qty.is_zero() {
            continue;
        }
        let mark = index.get(&id).context("missing open bond mark")?;
        used.insert(id);
        projection.validate_bond_mark(book, position_id, &mark.quote)?;
        let amounts = mark
            .bond
            .consideration(book, &mark.quote, qty, QuantityUnit::Native)?;
        let value = exact(amounts.dirty()?, currency)?;
        entry.bond_values.settled_clean_nanos = add(
            entry.bond_values.settled_clean_nanos,
            exact(amounts.clean, currency)?,
        )?;
        entry.bond_values.settled_accrued_nanos = add(
            entry.bond_values.settled_accrued_nanos,
            exact(amounts.accrued, currency)?,
        )?;
        entry.available_quantity = entry
            .available_quantity
            .checked_add(projection.available_bond_title(position_id)?)
            .context("available bond quantity overflow")?;
        entry.settled_quantity = entry
            .settled_quantity
            .checked_add(qty)
            .context("bond quantity overflow")?;
        entry.settled_value_nanos = add(entry.settled_value_nanos, value)?;
        entry.unrealized_nanos = add(
            entry.unrealized_nanos,
            exact(mark.bond.unrealized(book, &mark.quote, position)?, currency)?,
        )?;
    }

    for pending in projection.pending_bond_fills() {
        let id = pending.quote.instrument;
        let mark = index.get(&id).context("missing unsettled bond mark")?;
        used.insert(id);
        anyhow::ensure!(
            pending.quote.trade_at <= mark.quote.trade_at,
            "mark predates confirmed trade"
        );
        let entry = values.entry(id).or_insert_with(|| exposure(id));
        let amounts = mark.bond.consideration(
            book,
            &mark.quote,
            pending.delta.abs(),
            QuantityUnit::Native,
        )?;
        let signed = |money| {
            let value = exact(money, currency)?;
            if pending.delta > Decimal::ZERO {
                Ok(value)
            } else {
                sub(0, value)
            }
        };
        let marked = signed(amounts.dirty()?)?;
        entry.bond_values.pending_clean_nanos = add(
            entry.bond_values.pending_clean_nanos,
            signed(amounts.clean)?,
        )?;
        entry.bond_values.pending_accrued_nanos = add(
            entry.bond_values.pending_accrued_nanos,
            signed(amounts.accrued)?,
        )?;
        let consideration = exact(
            pending
                .quote
                .consideration(book, pending.delta, QuantityUnit::Native)?
                .dirty()?,
            currency,
        )?;
        let cash = sub(sub(0, consideration)?, exact(pending.commission, currency)?)?;
        entry.unsettled_delta = entry
            .unsettled_delta
            .checked_add(pending.delta)
            .context("pending quantity overflow")?;
        entry.unsettled_value_nanos = add(entry.unsettled_value_nanos, marked)?;
        entry.settlement_cash_nanos = add(entry.settlement_cash_nanos, cash)?;
        entry.unrealized_nanos = add(entry.unrealized_nanos, add(marked, cash)?)?;
    }
    anyhow::ensure!(used.len() == index.len(), "unused bond valuation mark");
    let cash = projection.balance(currency).context("missing bond cash")?;
    let order_reserve = projection.reserved_bond_order_cash(currency)?;
    let settlement_reserve = projection.reserved_bond_cash(currency)?;
    let available = sub(sub(cash, order_reserve)?, settlement_reserve)?;
    anyhow::ensure!(available >= 0, "negative free bond cash");
    let mut receivable = 0;
    let mut coupon_realized = 0;
    let mut coupon_unrealized = 0;

    for (_, claim) in projection.claims() {
        let outstanding = claim.outstanding().context("unknown coupon receivable")?;
        anyhow::ensure!(
            claim.funding().iter().all(|money| money.amount_nanos == 0),
            "coupon funding requirements not supported in isolated valuation"
        );
        receivable = add(receivable, outstanding)?;
        coupon_realized = add(coupon_realized, claim.realized())?;
        coupon_unrealized = add(
            coupon_unrealized,
            sub(outstanding, claim.outstanding_basis())?,
        )?;
    }
    let mut equity = add(cash, receivable)?;
    let mut realized = coupon_realized;
    let mut unrealized = coupon_unrealized;

    let mut bond_values = crate::mixed::MixedBondValues::default();
    for entry in values.values() {
        bond_values.accumulate(entry.bond_values)?;
        equity = add(
            equity,
            add(
                entry.settled_value_nanos,
                add(entry.unsettled_value_nanos, entry.settlement_cash_nanos)?,
            )?,
        )?;
        realized = add(realized, entry.realized_nanos)?;
        unrealized = add(unrealized, entry.unrealized_nanos)?;
    }
    Ok(BondAccountSnapshot {
        account,
        currency,
        revision: projection.revision(),
        at,
        cash_nanos: cash,
        order_reserve_nanos: order_reserve,
        settlement_reserve_nanos: settlement_reserve,
        available_cash_nanos: available,
        coupon_receivable_nanos: receivable,
        coupon_realized_nanos: coupon_realized,
        coupon_unrealized_nanos: coupon_unrealized,
        equity_nanos: equity,
        realized_nanos: realized,
        unrealized_nanos: unrealized,
        exposures: values.into_values().collect(),
        bond_values,
    })
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        financial::{
            DatedTerms, FinancialAction, FinancialEvent, FinancialScope, MarginRates, MoneyTerms,
            QuoteConvention,
        },
        identifiers::Symbol,
    };

    use super::*;

    #[rstest::rstest]
    fn foreign_bond_revalues_across_fixings_and_realizes_only_on_settlement() {
        use nautilus_model::financial::{
            FuturesOrderReservations, capture_financial_archive, restore_financial_archive,
        };

        use crate::mixed::{self, MixedMark};

        let currency = Currency::RUB();
        let instrument = InstrumentId::from("BOND.MOEX");
        let account = AccountId::from("MOEX-001");
        let scope = FinancialScope {
            dataset: "foreign-bond".into(),
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let terms = |id: &str, from: u64, to: u64, rate: u32| DatedTerms {
            id: id.into(),
            instrument,
            effective_from: from.into(),
            effective_to: Some(to.into()),
            available_at: from.into(),
            source_sha256: format!("{rate:064x}"),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::TEN,
                    nominal_currency: Currency::USD(),
                    nominal_fx: Some(Decimal::from(rate)),
                },
            },
        };
        let first = terms("first", 1, 5, 90);
        let middle = terms("middle", 5, 7, 91);
        let last = terms("last", 7, 12, 92);
        let history =
            |intermediate| TermsBook::new(vec![first.clone(), intermediate, last.clone()]).unwrap();
        let book = history(middle.clone());
        let bond = Bond::new(
            instrument,
            Symbol::from("BOND"),
            1_u64.into(),
            100_u64.into(),
            1_u64.into(),
            1_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let money = |rub: i128| ExactMoney {
            currency,
            amount_nanos: rub * 1_000_000_000,
        };
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(2000)])
                .unwrap();
        let quote = |id: &str, trade: u64, settlement: u64| PublishedBondQuote {
            instrument,
            terms_id: id.into(),
            trade_at: trade.into(),
            settlement_at: settlement.into(),
            available_at: trade.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(100),
            accrued_per_bond: Decimal::from(5),
        };
        let event = |seq: u64, at: u64, action| FinancialEvent {
            scope: scope.clone(),
            event_id: format!("bond-{seq}"),
            source_sha256: "c".repeat(64),
            effective_at: at.into(),
            available_at: at.into(),
            sequence: seq,
            expected_revision: seq - 1,
            action,
        };
        projection
            .apply(
                &book,
                event(
                    1,
                    4,
                    FinancialAction::SettledBondFill {
                        position_id: "p".into(),
                        trade_id: "buy".into(),
                        quote: quote("first", 2, 4),
                        delta: Decimal::ONE,
                        commission: money(1),
                    },
                ),
            )
            .unwrap();
        let mark = BondMark {
            bond: bond.clone(),
            quote: quote("last", 7, 7),
        };
        let value = |book: &TermsBook| {
            value_account(
                &projection,
                book,
                account,
                currency,
                std::slice::from_ref(&mark),
                7_u64.into(),
                0,
            )
        };
        let snapshot = value(&book).unwrap();
        assert_eq!(snapshot.unrealized_nanos, money(20).amount_nanos);
        assert_eq!(snapshot.realized_nanos, money(-1).amount_nanos);
        assert_eq!(snapshot.equity_nanos, money(2019).amount_nanos);
        let owner = FuturesOrderReservations::new_mixed_cash(scope.clone(), currency).unwrap();
        let mixed = mixed::value_account(
            &projection,
            &owner,
            &book,
            account,
            currency,
            &[MixedMark::Bond(mark.clone())],
            7_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(mixed.equity_nanos, snapshot.equity_nanos);
        assert_eq!(mixed.unrealized_nanos, snapshot.unrealized_nanos);
        let order = event(
            2,
            7,
            FinancialAction::ReserveBondOrder {
                order_id: "sell".into(),
                position_id: "p".into(),
                bond,
                limit: quote("last", 7, 10),
                delta: -Decimal::ONE,
                fee_bound: money(1),
                expires_at: None,
            },
        );
        let live_first = DatedTerms {
            effective_to: Some(8_u64.into()),
            ..first.clone()
        };
        let live_middle = DatedTerms {
            effective_to: Some(9_u64.into()),
            supersedes: Some(first.id.clone()),
            ..middle.clone()
        };
        let live_last = DatedTerms {
            supersedes: Some(middle.id.clone()),
            ..last.clone()
        };
        let refreshed = |revision| {
            TermsBook::new(vec![live_last.clone(), revision, live_first.clone()]).unwrap()
        };
        let live = refreshed(live_middle.clone());
        assert_eq!(value(&live).unwrap().equity_nanos, snapshot.equity_nanos);
        assert_eq!(
            live.resolve(instrument, 7.into(), 4.into()).unwrap().id,
            first.id
        );
        assert_eq!(
            live.resolve(instrument, 7.into(), 6.into()).unwrap().id,
            middle.id
        );
        let mut staged = projection.clone();
        staged.apply(&live, order.clone()).unwrap();
        assert_eq!(
            staged.position("p").unwrap().clean_basis(),
            money(900).amount_nanos
        );
        let mut changed = live_middle.clone();
        changed.money.lot_size = Decimal::TEN;

        for invalid in [
            changed,
            DatedTerms {
                available_at: 6.into(),
                ..live_middle.clone()
            },
            DatedTerms {
                available_at: 4.into(),
                ..live_middle.clone()
            },
            DatedTerms {
                effective_to: Some(7.into()),
                ..live_middle.clone()
            },
            DatedTerms {
                supersedes: None,
                ..live_middle
            },
        ] {
            let broken = refreshed(invalid);
            assert!(value(&broken).is_err());
            assert!(projection.clone().apply(&broken, order.clone()).is_err());
        }
        let mut amortization = middle.clone();
        amortization.money.quotation = QuoteConvention::CleanPercent {
            nominal: Decimal::from(9),
            nominal_currency: Currency::USD(),
            nominal_fx: Some(Decimal::from(91)),
        };

        for invalid in [
            amortization,
            DatedTerms {
                effective_from: 6_u64.into(),
                ..middle.clone()
            },
            DatedTerms {
                available_at: 8_u64.into(),
                ..middle.clone()
            },
            DatedTerms {
                supersedes: Some(first.id.clone()),
                ..middle.clone()
            },
        ] {
            let broken = history(invalid);
            assert!(value(&broken).is_err());
            let mut staged = projection.clone();
            assert!(staged.apply(&broken, order.clone()).is_err());
            assert_eq!(staged.revision(), 1);
            assert_eq!(staged.balance(currency), Some(money(1094).amount_nanos));
        }
        // An expired temporary revision cannot be hidden behind matching endpoint IDs.
        let temporary = TermsBook::new(vec![
            DatedTerms {
                effective_to: last.effective_to,
                ..first.clone()
            },
            DatedTerms {
                supersedes: Some(first.id.clone()),
                ..middle
            },
        ])
        .unwrap();
        assert!(
            projection
                .validate_bond_mark(&temporary, "p", &quote("first", 7, 7))
                .is_err()
        );
        projection.apply(&book, order).unwrap();
        projection
            .apply(
                &book,
                event(
                    3,
                    8,
                    FinancialAction::ExecuteReservedBondOrder {
                        order_id: "sell".into(),
                        trade_id: "sale".into(),
                        quote: quote("last", 8, 10),
                        commission: money(1),
                    },
                ),
            )
            .unwrap();
        assert_eq!(
            projection.position("p").unwrap().clean_basis(),
            money(900).amount_nanos
        );
        let archive = capture_financial_archive(&projection, &book).unwrap();
        let (mut restored, retained) = restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope,
            CashAuthority::Calculated,
            3,
        )
        .unwrap();
        restored
            .advance_bond_deadline(&retained, 10_u64.into())
            .unwrap();
        let closed = value_account(
            &restored,
            &retained,
            account,
            currency,
            &[],
            10_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(closed.cash_nanos, money(2018).amount_nanos);
        assert_eq!(closed.realized_nanos, money(18).amount_nanos);
        assert_eq!(closed.unrealized_nanos, 0);
        assert_eq!(closed.exposures[0].settled_quantity, Decimal::ZERO);
    }

    #[rstest::rstest]
    fn everdeep_bond_portfolio_equity_continuous_across_settlement() {
        use nautilus_model::financial::{
            ClaimPayment, CouponAccrual, Entitlement, FuturesOrderReservations, RightKind,
            TitleMovement,
        };

        let currency: Currency = "RUB".parse().unwrap();
        let instrument: InstrumentId = "OFZ.MOEX".parse().unwrap();
        let account = AccountId::from("MOEX-001");
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "backtest".into(),
            account: account.to_string(),
        };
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
        let mut projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 2_000_000_000_000,
            }],
        )
        .unwrap();
        let quote = PublishedBondQuote {
            instrument,
            terms_id: "bond".into(),
            trade_at: 2_u64.into(),
            settlement_at: 5_u64.into(),
            available_at: 2_u64.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let fee = ExactMoney {
            currency,
            amount_nanos: 1_000_000_000,
        };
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
        projection
            .apply(
                &book,
                event(
                    "reserve",
                    0,
                    2,
                    FinancialAction::ReserveBondOrder {
                        order_id: "o".into(),
                        position_id: "p".into(),
                        bond: bond.clone(),
                        limit: quote.clone(),
                        delta: Decimal::from(2),
                        fee_bound: fee,
                        expires_at: Some(4_u64.into()),
                    },
                ),
            )
            .unwrap();
        let reserved =
            value_account(&projection, &book, account, currency, &[], 2_u64.into(), 0).unwrap();
        assert_eq!(reserved.equity_nanos, 2_000_000_000_000);
        assert_eq!(reserved.available_cash_nanos, 390_320_000_000);
        assert_eq!(reserved.order_reserve_nanos, 1_609_680_000_000);
        assert!(reserved.exposures.is_empty());
        projection
            .apply(
                &book,
                event(
                    "execute",
                    1,
                    2,
                    FinancialAction::ExecuteReservedBondOrder {
                        order_id: "o".into(),
                        trade_id: "trade".into(),
                        quote: quote.clone(),
                        commission: fee,
                    },
                ),
            )
            .unwrap();
        assert!(
            value_account(&projection, &book, account, currency, &[], 3_u64.into(), 0).is_err()
        );
        let mark = |at: u64| BondMark {
            bond: bond.clone(),
            quote: PublishedBondQuote {
                trade_at: at.into(),
                settlement_at: at.into(),
                available_at: at.into(),
                clean_percent: Decimal::from(100),
                accrued_per_bond: Decimal::from(15),
                ..quote.clone()
            },
        };
        let pending = value_account(
            &projection,
            &book,
            account,
            currency,
            &[mark(3)],
            3_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(pending.cash_nanos, 2_000_000_000_000);
        assert_eq!(pending.settlement_reserve_nanos, 1_609_680_000_000);
        assert_eq!(pending.exposures[0].settled_quantity, Decimal::ZERO);
        assert_eq!(pending.exposures[0].unsettled_delta, Decimal::from(2));
        assert_eq!(pending.equity_nanos, 2_020_320_000_000);
        assert_eq!(pending.unrealized_nanos, 20_320_000_000);
        assert!(
            value_account(
                &projection,
                &book,
                account,
                currency,
                &[mark(3)],
                4_u64.into(),
                0
            )
            .is_err()
        );
        assert!(
            value_account(
                &projection,
                &book,
                account,
                currency,
                &[mark(4)],
                3_u64.into(),
                10
            )
            .is_err()
        );
        assert!(
            value_account(
                &projection,
                &book,
                account,
                currency,
                &[mark(5)],
                5_u64.into(),
                0
            )
            .is_err()
        );
        projection
            .advance_bond_deadline(&book, 5_u64.into())
            .unwrap();
        let settled = value_account(
            &projection,
            &book,
            account,
            currency,
            &[mark(5)],
            5_u64.into(),
            0,
        )
        .unwrap();
        // A valid pre-maturity price must not keep an outstanding security
        // marked at or after redemption, even with an unbounded age budget.
        let owner =
            FuturesOrderReservations::new_mixed_cash(projection.scope().clone(), currency).unwrap();

        for now in [99_u64, 100, 101] {
            let isolated = value_account(
                &projection,
                &book,
                account,
                currency,
                &[mark(99)],
                now.into(),
                u64::MAX,
            );
            let mixed = crate::mixed::value_account(
                &projection,
                &owner,
                &book,
                account,
                currency,
                &[crate::mixed::MixedMark::Bond(mark(99))],
                now.into(),
                u64::MAX,
            );
            assert_eq!(isolated.is_ok(), now < 100);
            assert_eq!(mixed.is_ok(), now < 100);
        }

        assert_eq!(settled.equity_nanos, pending.equity_nanos);
        assert_eq!(settled.cash_nanos, 390_320_000_000);
        assert_eq!(settled.exposures[0].settled_quantity, Decimal::from(2));
        assert_eq!(settled.exposures[0].unsettled_delta, Decimal::ZERO);
        assert_eq!(settled.realized_nanos, -1_000_000_000);
        assert_eq!(settled.unrealized_nanos, 21_320_000_000);
        assert_eq!(
            settled.realized_nanos + settled.unrealized_nanos,
            pending.unrealized_nanos
        );

        // The outstanding coupon earns 5.32 above basis. Payment moves it
        // from unrealized to realized, less one ruble withheld.
        let mut attached = book.ordered_versions().remove(0);
        attached.effective_to = Some(6_u64.into());
        let ex = DatedTerms {
            id: "ex".into(),
            effective_from: 6_u64.into(),
            effective_to: None,
            available_at: 6_u64.into(),
            source_sha256: "c".repeat(64),
            supersedes: Some(attached.id.clone()),
            ..attached
        };
        let books = TermsBook::new(vec![attached, ex]).unwrap();
        let entitlement = Entitlement {
            claim_id: "coupon".into(),
            instrument,
            kind: RightKind::Coupon,
            terms_id: "ex".into(),
            attached_terms_id: Some("bond".into()),
            accrual: Some(CouponAccrual {
                date: "2026-12-09".parse().unwrap(),
                attached_per_unit: Decimal::from(15),
                ex_per_unit: Decimal::ZERO,
            }),
            record_at: 6_u64.into(),
            ex_at: 6_u64.into(),
            payment_at: 8_u64.into(),
            title_complete_through: 6_u64.into(),
            calendar_id: "fixture".into(),
            titles: vec![TitleMovement {
                title_id: "trade".into(),
                position_id: "p".into(),
                quantity: Decimal::from(2),
                acquired_basis_nanos: 24_680_000_000,
                trade_at: 2_u64.into(),
                settled_at: 5_u64.into(),
            }],
            amount_per_unit: Some(Decimal::from(15)),
            unavailable_reason: None,
            funding: vec![],
        };
        let payment = ClaimPayment {
            claim_id: "coupon".into(),
            instrument,
            kind: RightKind::Coupon,
            total: 30_000_000_000,
            paid: 30_000_000_000,
            tax: 1_000_000_000,
            final_payment: true,
            supersedes: None,
            funding: vec![],
        };

        for (at, action, realized, unrealized) in [
            (
                6,
                FinancialAction::DetachRight(entitlement),
                -1_000_000_000,
                21_320_000_000,
            ),
            (
                8,
                FinancialAction::PayRight(payment),
                3_320_000_000,
                16_000_000_000,
            ),
        ] {
            projection
                .apply(
                    &books,
                    event(&format!("coupon-{at}"), projection.revision(), at, action),
                )
                .unwrap();
            let mut observed = mark(at);
            observed.quote.terms_id = "ex".into();
            observed.quote.accrued_per_bond = Decimal::ZERO;
            let sample = value_account(
                &projection,
                &books,
                account,
                currency,
                &[observed],
                at.into(),
                0,
            )
            .unwrap();
            let row = sample.instrument_values(&projection).unwrap()[&instrument];
            assert_eq!(row.signed_notional_nanos, 1_600_000_000_000);
            assert_eq!(row.realized_nanos, realized);
            assert_eq!(row.unrealized_nanos, unrealized);
            assert_eq!(row.realized_nanos, sample.realized_nanos);
            assert_eq!(row.unrealized_nanos, sample.unrealized_nanos);
        }
    }
}

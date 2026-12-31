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

//! Exact read-only futures valuation: equity is cash plus unsettled variation
//! and independently marked delivered securities, not futures contract notional
//! or already settled realized gains.

use std::collections::{BTreeMap, HashSet};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    financial::{
        DeliveryTarget, ExactMoney, FinancialAction, FinancialProjection, FuturesOrderReservations,
        PositionTreatment, QuantityUnit, QuoteConvention, SettlementMode, TerminalContract,
        TermsBook, VariationFormula,
    },
    identifiers::{AccountId, InstrumentId},
    types::Currency,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Independently sourced mark and dated monetary terms. Observation and
/// availability clocks are distinct; a mark cannot look into the future.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FuturesMark {
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub source_sha256: String,
    pub observed_at: UnixNanos,
    pub available_at: UnixNanos,
    pub price: Decimal,
    pub formula: VariationFormula,
}

/// Independent spot FX mark in RUB per one unit of foreign currency.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FuturesFxMark {
    pub currency: Currency,
    pub source_sha256: String,
    pub observed_at: UnixNanos,
    pub available_at: UnixNanos,
    pub rub_per_unit: Decimal,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FuturesExposure {
    pub instrument: InstrumentId,
    pub net_quantity: Decimal,
    pub gross_quantity: Decimal,
    pub gross_notional_nanos: i128,
    pub delivered_security_value_nanos: i128,
    pub realized_nanos: i128,
    pub unrealized_nanos: i128,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FuturesAccountSnapshot {
    pub account: AccountId,
    pub currency: Currency,
    pub revision: u64,
    pub at: UnixNanos,
    pub cash_nanos: i128,
    pub initial_margin_nanos: i128,
    pub maintenance_margin_nanos: i128,
    pub order_reserve_nanos: i128,
    pub premium_reserve_nanos: i128,
    pub premium_receivable_nanos: i128,
    pub premium_payable_nanos: i128,
    pub required_collateral_nanos: i128,
    pub available_cash_nanos: i128,
    pub initial_deficit_nanos: i128,
    pub maintenance_deficit_nanos: i128,
    pub equity_nanos: i128,
    pub foreign_cash_value_nanos: i128,
    pub premium_option_value_nanos: i128,
    pub delivered_security_value_nanos: i128,
    pub realized_nanos: i128,
    pub unrealized_nanos: i128,
    pub exposures: Vec<FuturesExposure>,
}

fn add(a: i128, b: i128) -> anyhow::Result<i128> {
    a.checked_add(b).context("futures valuation overflow")
}
fn sub(a: i128, b: i128) -> anyhow::Result<i128> {
    a.checked_sub(b).context("futures valuation overflow")
}

/// Value an isolated calculated futures account without mutating cash, basis,
/// reservations, or generic Portfolio state. No external cash flows or mixed
/// financial actions are supported in this initial performance contour.
/// # Errors
/// Returns an error if it encounters stale/missing/unused marks, mismatched terms/formula,
/// unsupported cash flows or arithmetic overflow.
#[expect(
    clippy::too_many_arguments,
    reason = "the existing valuation API takes independent account, ledger, marks, and clock inputs"
)]
pub fn value_account(
    projection: &FinancialProjection,
    reservations: &FuturesOrderReservations,
    book: &TermsBook,
    account: AccountId,
    currency: Currency,
    marks: &[FuturesMark],
    at: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<FuturesAccountSnapshot> {
    value_account_with_fx(
        projection,
        reservations,
        book,
        account,
        currency,
        marks,
        &[],
        at,
        max_age_ns,
    )
}

/// Value delivered foreign cash with independently published spot rates.
/// No conversion is booked and no FX value is admitted as collateral.
///
/// # Errors
/// Returns an error if the operation encounters invalid scopes, clocks, marks, collateral, or
/// unrepresentable amounts.
#[expect(
    clippy::too_many_arguments,
    reason = "cash conversion marks are distinct from instrument marks and collateral"
)]
pub fn value_account_with_fx(
    projection: &FinancialProjection,
    reservations: &FuturesOrderReservations,
    book: &TermsBook,
    account: AccountId,
    currency: Currency,
    marks: &[FuturesMark],
    fx_marks: &[FuturesFxMark],
    at: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<FuturesAccountSnapshot> {
    anyhow::ensure!(
        projection.scope().account == account.to_string()
            && currency.code.as_str() == "RUB"
            && !at.is_zero(),
        "invalid futures valuation scope or clock"
    );
    let collateral = reservations.collateral(projection, book, at)?;
    let mut fx_index = BTreeMap::new();

    for mark in fx_marks {
        anyhow::ensure!(
            mark.currency != currency
                && mark.rub_per_unit > Decimal::ZERO
                && !mark.observed_at.is_zero()
                && mark.observed_at <= mark.available_at
                && mark.available_at <= at
                && at.as_u64() - mark.observed_at.as_u64() <= max_age_ns
                && mark.source_sha256.len() == 64
                && mark
                    .source_sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "stale, invalid or future FX mark"
        );
        anyhow::ensure!(
            fx_index.insert(mark.currency.code.as_str(), mark).is_none(),
            "duplicate FX mark"
        );
    }
    let mut foreign_value = 0;
    let mut foreign_cash: Vec<_> = projection
        .cash_balances()
        .filter(|cash| cash.currency != currency && cash.amount_nanos != 0)
        .collect();
    foreign_cash.sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));
    for cash in foreign_cash {
        let mark = fx_index
            .remove(cash.currency.code.as_str())
            .context("missing independent FX mark")?;
        foreign_value = add(
            foreign_value,
            cash.convert_at_rate(currency, mark.rub_per_unit)?
                .amount_nanos,
        )?;
    }
    anyhow::ensure!(fx_index.is_empty(), "unused FX mark");
    anyhow::ensure!(!projection.committed_events().iter().any(|(event, _)|
        !match &event.action {
            FinancialAction::Fill { .. } | FinancialAction::Clearing { .. } | FinancialAction::PerpetualClearing { .. }
                | FinancialAction::DeferredOptionFill(_) | FinancialAction::PayPremium { .. } => true,
            FinancialAction::ExternalCash { money, .. } =>
                money.currency == currency && event.available_at <= at && money.amount_nanos != 0,
            FinancialAction::SettleDerivative(instruction) => matches!(
                instruction.contract, TerminalContract::Future { .. }
                    | TerminalContract::Option { .. })
                && match (&instruction.mode, &instruction.delivery) {
                    (SettlementMode::Cash, None) => true,
                    (SettlementMode::Security(instrument), Some(delivery)) =>
                        matches!(&delivery.target,
                            DeliveryTarget::Position {
                                instrument: target, treatment: PositionTreatment::Spot | PositionTreatment::Futures(_), .. }
                                if target == instrument),
                    (SettlementMode::Currency(code), Some(delivery)) =>
                        matches!(&delivery.target,
                            DeliveryTarget::Currency { currency } if currency == code),
                    _ => false,
                },
            _ => false,
        }), "unsupported futures valuation event or unpublished cash movement");
    let mut index = BTreeMap::new();

    for mark in marks {
        anyhow::ensure!(
            !mark.observed_at.is_zero()
                && mark.observed_at <= mark.available_at
                && mark.available_at <= at
                && at.as_u64() - mark.observed_at.as_u64() <= max_age_ns
                && mark.source_sha256.len() == 64
                && mark
                    .source_sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "stale, invalid or future futures mark"
        );
        let terms = book.resolve(mark.instrument, mark.observed_at, mark.available_at)?;
        anyhow::ensure!(
            terms.id == mark.terms_id
                && book.resolve(mark.instrument, at, at)?.id == terms.id
                && terms.money.currency == currency
                && matches!(
                    terms.money.quotation,
                    QuoteConvention::Points { .. } | QuoteConvention::CurrencyPerUnit
                ),
            "futures mark terms mismatch"
        );
        anyhow::ensure!(
            index.insert(mark.instrument, mark).is_none(),
            "duplicate futures valuation mark"
        );
    }
    let mut exposures = BTreeMap::new();
    let mut used = HashSet::new();
    let mut futures_unrealized = 0;
    let mut premium_value = 0;
    let mut premium_liability = 0;
    // Stable ordering makes checked accumulation deterministic.
    let mut positions: Vec<_> = projection.positions().collect();
    positions.sort_unstable_by_key(|(id, _)| *id);
    for (_, position) in positions {
        let instrument = position.instrument();
        let entry = exposures.entry(instrument).or_insert(FuturesExposure {
            instrument,
            net_quantity: Decimal::ZERO,
            gross_quantity: Decimal::ZERO,
            gross_notional_nanos: 0,
            delivered_security_value_nanos: 0,
            realized_nanos: 0,
            unrealized_nanos: 0,
        });
        entry.realized_nanos = add(entry.realized_nanos, position.realized(currency))?;
        let qty = position.quantity();
        if qty.is_zero() {
            continue;
        }
        let mark = index
            .get(&instrument)
            .context("missing open futures mark")?;
        let terms = book.resolve(instrument, at, at)?;
        let delivered = position.treatment() == PositionTreatment::Spot;
        let premium = position.treatment() == PositionTreatment::PremiumOption;
        anyhow::ensure!(
            position.last_at() <= mark.observed_at
                && if delivered {
                    matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit)
                } else if premium {
                    matches!(
                        terms.money.quotation,
                        QuoteConvention::CurrencyPerUnit | QuoteConvention::Points { .. }
                    )
                } else {
                    matches!(position.treatment(), PositionTreatment::Futures(formula)
                    | PositionTreatment::MarginedOption(formula) if formula == mark.formula)
                },
            "futures mark predates position or differs in treatment/formula"
        );
        let ExactMoney {
            amount_nanos: vm, ..
        } = position.unrealized(terms.money, at, mark.price, None)?;
        let notional = terms
            .money
            .consideration(mark.price, qty.abs(), QuantityUnit::Native)?
            .amount_nanos
            .checked_abs()
            .context("futures gross notional overflow")?;
        used.insert(instrument);
        entry.net_quantity = entry
            .net_quantity
            .checked_add(qty)
            .context("futures net quantity overflow")?;
        entry.gross_quantity = entry
            .gross_quantity
            .checked_add(qty.abs())
            .context("futures gross quantity overflow")?;
        entry.gross_notional_nanos = add(entry.gross_notional_nanos, notional)?;
        if delivered {
            entry.delivered_security_value_nanos =
                add(entry.delivered_security_value_nanos, notional)?;
        } else if premium {
            let signed_value = terms
                .money
                .consideration(mark.price, qty, QuantityUnit::Native)?
                .amount_nanos;
            premium_value = add(premium_value, signed_value)?;
            premium_liability = add(premium_liability, signed_value.min(0))?;
        } else {
            futures_unrealized = add(futures_unrealized, vm)?;
        }
        entry.unrealized_nanos = add(entry.unrealized_nanos, vm)?;
    }
    anyhow::ensure!(used.len() == index.len(), "unused futures valuation mark");
    let mut realized = 0;
    let mut unrealized = 0;
    let mut delivered_value = 0;

    for exposure in exposures.values() {
        realized = add(realized, exposure.realized_nanos)?;
        unrealized = add(unrealized, exposure.unrealized_nanos)?;
        delivered_value = add(delivered_value, exposure.delivered_security_value_nanos)?;
    }
    let cash = collateral.cash.amount_nanos;
    let mut receivable = 0;
    let mut payable = 0;

    for (_, premium) in projection.pending_premiums() {
        anyhow::ensure!(
            premium.amount.currency == currency && premium.payment_at >= at,
            "foreign or overdue option premium"
        );

        if premium.amount.amount_nanos >= 0 {
            receivable = add(receivable, premium.amount.amount_nanos)?;
        } else {
            payable = add(payable, sub(0, premium.amount.amount_nanos)?)?;
        }
    }
    let cash_and_vm = add(cash, futures_unrealized)?;
    let eligible_equity = sub(add(cash_and_vm, premium_liability)?, payable)?;
    let equity = sub(
        add(
            add(
                add(add(cash_and_vm, delivered_value)?, foreign_value)?,
                premium_value,
            )?,
            receivable,
        )?,
        payable,
    )?;
    Ok(FuturesAccountSnapshot {
        account,
        currency,
        revision: projection.revision(),
        at,
        cash_nanos: cash,
        initial_margin_nanos: collateral.position_initial.amount_nanos,
        maintenance_margin_nanos: collateral.position_maintenance.amount_nanos,
        order_reserve_nanos: collateral.order_reserve.amount_nanos,
        premium_reserve_nanos: collateral.premium_reserve.amount_nanos,
        premium_receivable_nanos: receivable,
        premium_payable_nanos: payable,
        required_collateral_nanos: collateral.required.amount_nanos,
        available_cash_nanos: collateral.available()?.amount_nanos,
        initial_deficit_nanos: sub(collateral.position_initial.amount_nanos, eligible_equity)?
            .max(0),
        maintenance_deficit_nanos: sub(
            collateral.position_maintenance.amount_nanos,
            eligible_equity,
        )?
        .max(0),
        equity_nanos: equity,
        delivered_security_value_nanos: delivered_value,
        foreign_cash_value_nanos: foreign_value,
        premium_option_value_nanos: premium_value,
        realized_nanos: realized,
        unrealized_nanos: unrealized,
        exposures: exposures.into_values().collect(),
    })
}

#[cfg(test)]
mod tests {
    use nautilus_model::financial::{
        CashAuthority, DatedTerms, FinancialEvent, FinancialScope, FuturesClearingMark,
        FuturesClearingSchedule, FuturesClearingSession, MarginRates, MoneyTerms,
    };

    use super::*;

    #[rstest::rstest]
    fn everdeep_futures_portfolio_equity_continuous_across_clearing() {
        let currency: Currency = "RUB".parse().unwrap();
        let instrument: InstrumentId = "FUT.MOEX".parse().unwrap();
        let account = AccountId::from("MOEX-001");
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let book = TermsBook::new(vec![DatedTerms {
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
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(1000)])
                .unwrap();
        let reservations = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let fill = |seq: u64, at: u64, delta: i64, price: i64, fee: i128| FinancialEvent {
            scope: scope.clone(),
            event_id: format!("fill-{seq}"),
            source_sha256: "b".repeat(64),
            effective_at: at.into(),
            available_at: at.into(),
            sequence: seq,
            expected_revision: seq - 1,
            action: FinancialAction::Fill {
                position_id: "long".into(),
                instrument,
                terms_id: "future".into(),
                treatment: PositionTreatment::Futures(formula),
                trade_id: format!("trade-{seq}"),
                delta: Decimal::from(delta),
                price: Decimal::from(price),
                accrued_per_bond: None,
                commission: money(fee),
            },
        };
        let mark = |at: u64, price: i64| FuturesMark {
            instrument,
            terms_id: "future".into(),
            source_sha256: "c".repeat(64),
            observed_at: at.into(),
            available_at: at.into(),
            price: Decimal::from(price),
            formula,
        };
        projection.apply(&book, fill(1, 2, 1, 100, 2)).unwrap();
        let before = value_account(
            &projection,
            &reservations,
            &book,
            account,
            currency,
            &[mark(3, 110)],
            3_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(before.cash_nanos, money(998).amount_nanos);
        assert_eq!(before.unrealized_nanos, money(100).amount_nanos);
        assert_eq!(before.realized_nanos, money(-2).amount_nanos);
        assert_eq!(before.equity_nanos, money(1098).amount_nanos);
        assert_eq!(
            before.exposures[0].gross_notional_nanos,
            money(1100).amount_nanos
        );
        assert!(
            value_account(
                &projection,
                &reservations,
                &book,
                account,
                currency,
                &[],
                3_u64.into(),
                0
            )
            .is_err()
        );
        assert!(
            value_account(
                &projection,
                &reservations,
                &book,
                account,
                currency,
                &[mark(4, 110)],
                3_u64.into(),
                10
            )
            .is_err()
        );
        let mut clearing = FuturesClearingSchedule::new(
            scope.clone(),
            currency,
            vec![FuturesClearingSession {
                id: "session".into(),
                at: 3_u64.into(),
                marks: vec![FuturesClearingMark {
                    perpetual: None,
                    instrument,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    available_at: 3_u64.into(),
                    price: Decimal::from(110),
                    formula,
                }],
            }],
        )
        .unwrap();
        clearing
            .advance(&mut projection, &book, 3_u64.into())
            .unwrap();
        let after = value_account(
            &projection,
            &reservations,
            &book,
            account,
            currency,
            &[mark(3, 110)],
            3_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(after.equity_nanos, before.equity_nanos);
        assert_eq!(after.cash_nanos, money(1098).amount_nanos);
        assert_eq!(after.unrealized_nanos, 0);
        assert_eq!(after.realized_nanos, money(98).amount_nanos);
        projection.apply(&book, fill(3, 4, -1, 120, 3)).unwrap();
        let closed = value_account(
            &projection,
            &reservations,
            &book,
            account,
            currency,
            &[],
            4_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(closed.equity_nanos, money(1195).amount_nanos);
        assert_eq!(closed.realized_nanos, money(195).amount_nanos);
        assert_eq!(closed.required_collateral_nanos, 0);
    }
}

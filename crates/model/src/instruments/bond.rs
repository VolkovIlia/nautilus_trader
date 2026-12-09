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

//! Checked fixed-income instrument identity and economic admission.
//!
//! Intentionally not an InstrumentAny variant until matching, account and
//! portfolio settlement paths can represent clean quotations without treating
//! them as currency-per-unit prices.

use anyhow::ensure;
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;
use serde::Serialize;

use crate::{
    enums::InstrumentClass,
    financial::{BondConsideration, PublishedBondQuote, QuantityUnit, QuoteConvention, TermsBook},
    identifiers::{InstrumentId, Symbol},
    types::{Currency, Price},
};

/// A dated bond definition, independent of changing outstanding nominal.
/// No default calendar, current accrued interest or redemption price is inferred.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Bond {
    id: InstrumentId,
    raw_symbol: Symbol,
    currency: Currency,
    lot_size: Decimal,
    price_increment: Price,
    activation_at: UnixNanos,
    maturity_at: UnixNanos,
    effective_at: UnixNanos,
    available_at: UnixNanos,
}

impl Bond {
    /// Constructs a checked same-currency fixed-income definition from
    /// independently sourced lifecycle dates and a published terms version.
    ///
    /// # Errors
    /// Rejects invalid lifecycle, non-bond terms, unsupported currency
    /// conversion, nonintegral quantities and unrepresentable quote grids.
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        id: InstrumentId,
        raw_symbol: Symbol,
        activation_at: UnixNanos,
        maturity_at: UnixNanos,
        effective_at: UnixNanos,
        available_at: UnixNanos,
        price_precision: u8,
        book: &TermsBook,
    ) -> anyhow::Result<Self> {
        ensure!(
            !activation_at.is_zero() && activation_at <= effective_at
                && effective_at < maturity_at && available_at < maturity_at,
            "invalid bond lifecycle"
        );
        let terms = book.resolve(id, effective_at, available_at)?;
        let money = terms.money;
        let QuoteConvention::CleanPercent { nominal, nominal_currency, .. } = money.quotation
        else { anyhow::bail!("bond requires clean-percent quotation"); };
        ensure!(nominal > Decimal::ZERO && nominal_currency == money.currency,
            "positive same-currency bond nominal required");
        ensure!(money.quantity_increment == Decimal::ONE && money.lot_size.fract().is_zero(),
            "bond requires integral native units and lots");
        let increment = Price::from_decimal_dp(money.price_increment, price_precision)?;
        ensure!(increment.as_decimal() == money.price_increment,
            "bond tick not exactly representable");
        Ok(Self {
            id, raw_symbol, currency: money.currency, lot_size: money.lot_size,
            price_increment: increment, activation_at, maturity_at, effective_at, available_at,
        })
    }

    #[must_use]
    pub const fn id(&self) -> InstrumentId { self.id }

    #[must_use]
    pub const fn instrument_class(&self) -> InstrumentClass { InstrumentClass::Bond }

    #[must_use]
    pub const fn currency(&self) -> Currency { self.currency }

    #[must_use]
    pub const fn maturity_at(&self) -> UnixNanos { self.maturity_at }

    #[must_use]
    pub const fn lot_size(&self) -> Decimal { self.lot_size }

    #[must_use]
    pub const fn price_increment(&self) -> Price { self.price_increment }

    /// Checks a quotation against the native identity and both trade-time and
    /// settlement-time terms before returning the exact financial components.
    /// Outstanding nominal can change; currency, lot and tick revisions require
    /// an explicit new instrument definition.
    ///
    /// # Errors
    /// Rejects unknown lifecycle or terms, mismatched quote identity, unavailable
    /// definitions, nonpositive quantities and unsupported grid revisions.
    pub fn consideration(
        &self,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        quantity: Decimal,
        unit: QuantityUnit,
    ) -> anyhow::Result<BondConsideration> {
        ensure!(
            quote.instrument == self.id && self.available_at <= quote.trade_at
                && self.activation_at <= quote.trade_at && self.effective_at <= quote.trade_at
                && quote.trade_at <= quote.settlement_at
                && quote.settlement_at < self.maturity_at
                && quantity > Decimal::ZERO,
            "bond quote outside instrument identity or lifecycle"
        );
        for at in [quote.trade_at, quote.settlement_at] {
            let terms = book.resolve(self.id, at, quote.trade_at)?;
            let money = terms.money;
            let QuoteConvention::CleanPercent { nominal, nominal_currency, .. } = money.quotation
            else { anyhow::bail!("bond terms changed instrument family"); };
            ensure!(
                nominal > Decimal::ZERO && nominal_currency == self.currency
                    && money.currency == self.currency && money.lot_size == self.lot_size
                    && money.quantity_increment == Decimal::ONE
                    && money.price_increment == self.price_increment.as_decimal(),
                "bond terms require a new instrument definition"
            );
        }
        quote.consideration(book, quantity, unit)
    }

    /// Prepares a settlement event payload from a checked bond and signed
    /// native units. The event owner supplies account scope and revision,
    /// then posts it at the explicit settlement timestamp.
    ///
    /// # Errors
    /// Rejects invalid instrument/quote identity, units or commission currency.
    pub fn settled_fill_action(
        &self,
        book: &TermsBook,
        quote: PublishedBondQuote,
        position_id: String,
        trade_id: String,
        delta: Decimal,
        commission: crate::financial::ExactMoney,
    ) -> anyhow::Result<crate::financial::FinancialAction> {
        self.consideration(book, &quote, delta.abs(), QuantityUnit::Native)?;
        ensure!(commission.currency == self.currency, "bond commission currency mismatch");
        Ok(crate::financial::FinancialAction::SettledBondFill {
            position_id, trade_id, quote, delta, commission,
        })
    }

    /// Prepares a reservation payload for a confirmed execution with deferred settlement.
    ///
    /// # Errors
    /// Rejects an invalid quote, commission currency, quantity or non-deferred settlement.
    pub fn reserve_fill_action(
        &self,
        book: &TermsBook,
        quote: PublishedBondQuote,
        position_id: String,
        trade_id: String,
        delta: Decimal,
        commission: crate::financial::ExactMoney,
    ) -> anyhow::Result<crate::financial::FinancialAction> {
        ensure!(quote.trade_at < quote.settlement_at, "deferred bond settlement required");
        self.consideration(book, &quote, delta.abs(), QuantityUnit::Native)?;
        ensure!(commission.currency == self.currency, "bond commission currency mismatch");
        Ok(crate::financial::FinancialAction::ReserveBondFill {
            position_id, trade_id, quote, delta, commission,
        })
    }

    /// Values a settled long bond position without changing cash or basis.
    /// Dirty value includes the ACI visible at the mark timestamp.
    ///
    /// # Errors
    /// Rejects a mismatched, flat, short or future-dated position and invalid
    /// published valuation terms.
    pub fn unrealized(
        &self,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        position: &crate::financial::FinancialPosition,
    ) -> anyhow::Result<crate::financial::ExactMoney> {
        ensure!(position.instrument() == self.id && position.currency() == self.currency
            && position.treatment() == crate::financial::PositionTreatment::Bond
            && position.quantity() > Decimal::ZERO && position.last_at() <= quote.trade_at,
            "bond mark position identity or chronology mismatch");
        let value = self.consideration(book, quote, position.quantity(), QuantityUnit::Native)?;
        let basis = crate::financial::ExactMoney {
            currency: self.currency,
            amount_nanos: position.clean_basis().checked_add(position.accrued_basis())
                .ok_or_else(|| anyhow::anyhow!("bond basis overflow"))?,
        };
        value.dirty()?.checked_sub(basis)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::financial::{DatedTerms, MarginRates, MoneyTerms};

    fn d(value: &str) -> Decimal { value.parse().unwrap() }

    fn terms() -> DatedTerms {
        let currency = "RUB".parse().unwrap();
        DatedTerms {
            id: "ofz-v1".into(), instrument: "OFZ.MOEX".parse().unwrap(),
            effective_from: 1_u64.into(), effective_to: Some(20_u64.into()),
            available_at: 1_u64.into(), source_sha256: "a".repeat(64), supersedes: None,
            money: MoneyTerms {
                currency, lot_size: d("10"), quantity_increment: Decimal::ONE,
                price_increment: d("0.01"), margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: d("1000"), nominal_currency: currency, nominal_fx: None,
                },
            },
        }
    }

    #[test]
    fn everdeep_bond_identity_lifecycle_and_amortized_quote() {
        let original = terms();
        let revised = DatedTerms {
            id: "ofz-v2".into(), effective_from: 20_u64.into(), effective_to: None,
            available_at: 5_u64.into(),
            money: MoneyTerms {
                quotation: QuoteConvention::CleanPercent {
                    nominal: d("800"), nominal_currency: original.money.currency, nominal_fx: None,
                },
                ..original.money
            },
            ..original.clone()
        };
        let book = TermsBook::new(vec![original.clone(), revised.clone()]).unwrap();
        let bond = Bond::new(
            original.instrument, Symbol::from("OFZ"), 1_u64.into(), 100_u64.into(),
            2_u64.into(), 2_u64.into(), 2, &book,
        ).unwrap();
        assert_eq!(bond.instrument_class(), InstrumentClass::Bond);
        assert_eq!(bond.lot_size(), d("10"));
        let quote = PublishedBondQuote {
            instrument: original.instrument, terms_id: revised.id.clone(),
            trade_at: 19_u64.into(), settlement_at: 20_u64.into(), available_at: 18_u64.into(),
            accrual_source_sha256: "b".repeat(64), clean_percent: d("99"),
            accrued_per_bond: d("12.34"),
        };
        let value = bond.consideration(&book, &quote, Decimal::ONE, QuantityUnit::Lots).unwrap();
        assert_eq!(value.dirty().unwrap().amount_nanos, 8_043_400_000_000);
        let fee = crate::financial::ExactMoney { currency: bond.currency(), amount_nanos: 0 };
        let action = bond.settled_fill_action(&book, quote.clone(), "p".into(), "trade".into(),
            Decimal::ONE, fee).unwrap();
        assert!(matches!(action, crate::financial::FinancialAction::SettledBondFill { .. }));
        assert!(bond.settled_fill_action(&book, quote.clone(), "p".into(), "trade".into(),
            Decimal::ZERO, fee).is_err());
        let empty = crate::financial::FinancialPosition::empty(
            bond.id(), crate::financial::PositionTreatment::Bond, bond.currency());
        let (position, _) = empty.prepare_fill(revised.money, "trade", 20_u64.into(),
            Decimal::ONE, d("99"), Some(d("12.34")), fee).unwrap();
        let mark = PublishedBondQuote { trade_at: 21_u64.into(), settlement_at: 22_u64.into(),
            available_at: 21_u64.into(), clean_percent: d("100"), accrued_per_bond: d("15"),
            ..quote.clone() };
        assert_eq!(bond.unrealized(&book, &mark, &position).unwrap().amount_nanos, 10_660_000_000);
        assert!(bond.unrealized(&book, &quote, &position).is_err());

        assert!(bond.consideration(&book, &quote, d("-1"), QuantityUnit::Native).is_err());
        assert!(bond.consideration(&book, &PublishedBondQuote {
            settlement_at: 100_u64.into(), ..quote.clone()
        }, Decimal::ONE, QuantityUnit::Native).is_err());
        assert!(bond.consideration(&book, &PublishedBondQuote {
            instrument: "OTHER.MOEX".parse().unwrap(), ..quote.clone()
        }, Decimal::ONE, QuantityUnit::Native).is_err());
        let changed = TermsBook::new(vec![original, DatedTerms {
            money: MoneyTerms { price_increment: d("0.05"), ..revised.money },
            ..revised
        }]).unwrap();
        assert!(bond.consideration(&changed, &quote, Decimal::ONE, QuantityUnit::Native).is_err());
    }

    #[test]
    fn everdeep_bond_definition_rejects_spot_and_future_publication() {
        let original = terms();
        let id = original.instrument;
        let spot = TermsBook::new(vec![DatedTerms {
            money: MoneyTerms { quotation: QuoteConvention::CurrencyPerUnit, ..original.money },
            ..original.clone()
        }]).unwrap();
        assert!(Bond::new(id, Symbol::from("OFZ"), 1_u64.into(), 100_u64.into(),
            2_u64.into(), 2_u64.into(), 2, &spot).is_err());
        let late = TermsBook::new(vec![DatedTerms { available_at: 3_u64.into(), ..original }]).unwrap();
        assert!(Bond::new(id, Symbol::from("OFZ"), 1_u64.into(), 100_u64.into(),
            2_u64.into(), 2_u64.into(), 2, &late).is_err());
    }
}

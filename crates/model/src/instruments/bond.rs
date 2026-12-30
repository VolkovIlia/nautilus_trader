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
//! `InstrumentAny` carries the definition for Rust metadata transport only.
//! Generic matching and monetary accounting remain blocked for the bond class.

use nautilus_core::{Params, UnixNanos};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use ustr::Ustr;

use super::{Instrument, InstrumentAny};
use crate::{
    data::{QuoteTick, TradeTick},
    enums::{AssetClass, InstrumentClass, OptionKind, OrderSide},
    financial::{
        BondConsideration, ExactMoney, PublishedBondQuote, QuantityUnit, QuoteConvention, TermsBook,
    },
    identifiers::{InstrumentId, Symbol},
    types::{Currency, Money, Price, Quantity},
};

/// Contractual maturity. Preserve the original timestamp encoding for dated bonds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BondMaturity {
    Perpetual,
    #[serde(untagged)]
    Dated(UnixNanos),
}

impl BondMaturity {
    fn contains(self, at: UnixNanos) -> bool {
        match self {
            Self::Perpetual => true,
            Self::Dated(end) => at < end,
        }
    }
}

/// A dated bond definition, independent of changing outstanding nominal.
/// No default calendar, current accrued interest or redemption price is inferred.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "BondWire")]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.model", frozen, eq, hash, from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.model")
)]
pub struct Bond {
    id: InstrumentId,
    raw_symbol: Symbol,
    currency: Currency,
    #[serde(skip_serializing_if = "Option::is_none")]
    nominal_currency: Option<Box<Currency>>,
    lot_size: Decimal,
    price_increment: Price,
    activation_at: UnixNanos,
    maturity_at: BondMaturity,
    effective_at: UnixNanos,
    available_at: UnixNanos,
    #[serde(skip_serializing_if = "Option::is_none")]
    isin: Option<Ustr>,
}

// Deserialization restores structural identity only; it never proves the
// original terms publication. Call validate_definition against a retained book.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BondWire {
    id: InstrumentId,
    raw_symbol: Symbol,
    currency: Currency,
    nominal_currency: Option<Currency>,
    lot_size: Decimal,
    price_increment: Price,
    activation_at: UnixNanos,
    maturity_at: BondMaturity,
    effective_at: UnixNanos,
    available_at: UnixNanos,
    isin: Option<Ustr>,
}

impl TryFrom<BondWire> for Bond {
    type Error = anyhow::Error;

    fn try_from(wire: BondWire) -> anyhow::Result<Self> {
        let bond = Self {
            id: wire.id,
            raw_symbol: wire.raw_symbol,
            currency: wire.currency,
            nominal_currency: wire
                .nominal_currency
                .filter(|c| *c != wire.currency)
                .map(Box::new),
            lot_size: wire.lot_size,
            price_increment: wire.price_increment,
            activation_at: wire.activation_at,
            maturity_at: wire.maturity_at,
            effective_at: wire.effective_at,
            available_at: wire.available_at,
            isin: wire.isin,
        };
        bond.validate_structure()?;
        Ok(bond)
    }
}

/// Pre-trade valuation in settlement money, never the raw clean-percent quote.
/// Cash and title reservations are requirements, not mutations or authorization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BondOrderEconomics {
    pub consideration: BondConsideration,
    pub cash_required: ExactMoney,
    pub title_required: Decimal,
}

impl BondOrderEconomics {
    /// Checks an explicit snapshot of unreserved funds and settled title.
    /// Sale proceeds and commission rebates do not fund another order.
    ///
    /// # Errors
    /// Returns an error if it encounters insufficient funds/title or inconsistent currency.
    pub fn check_available(
        &self,
        free_cash: ExactMoney,
        free_title: Decimal,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            free_cash.currency == self.cash_required.currency
                && free_cash.amount_nanos >= self.cash_required.amount_nanos
                && free_title >= self.title_required,
            "insufficient available bond cash or settled title"
        );
        Ok(())
    }
}

impl Bond {
    /// Validate both sides of a clean percentage quote against this definition.
    ///
    /// # Errors
    /// Returns an error if identity, time, spread, grid or lot size is invalid.
    pub fn validate_quote(&self, quote: &QuoteTick) -> anyhow::Result<()> {
        self.validate_tick(quote.instrument_id, quote.ts_event, quote.ts_init)?;
        self.validate_level(quote.bid_price, quote.bid_size)?;
        self.validate_level(quote.ask_price, quote.ask_size)?;
        anyhow::ensure!(quote.bid_price < quote.ask_price, "crossed bond quote");
        Ok(())
    }

    /// Validate a clean percentage trade against this definition.
    ///
    /// # Errors
    /// Returns an error if identity, time, grid or lot size is invalid.
    pub fn validate_trade(&self, trade: &TradeTick) -> anyhow::Result<()> {
        self.validate_tick(trade.instrument_id, trade.ts_event, trade.ts_init)?;
        self.validate_level(trade.price, trade.size)
    }

    fn validate_tick(
        &self,
        id: InstrumentId,
        event: UnixNanos,
        init: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(id == self.id, "bond observation instrument mismatch");
        anyhow::ensure!(
            !event.is_zero()
                && self.activation_at <= event
                && self.maturity_at.contains(event)
                && event <= init,
            "invalid bond observation time"
        );
        Ok(())
    }

    fn validate_level(&self, value: Price, size: Quantity) -> anyhow::Result<()> {
        self.validate_observation_price(value)?;
        self.validate_observation_size(size)
    }

    /// Check a clean percentage on the bond's price grid.
    ///
    /// # Errors
    /// Returns an error if precision is invalid or the price is nonpositive or off tick.
    pub fn validate_observation_price(&self, value: Price) -> anyhow::Result<()> {
        let tick = self.price_increment();
        anyhow::ensure!(
            value.is_positive()
                && !value.is_error()
                && value.precision == tick.precision
                && tick.is_positive()
                && value.raw() % tick.raw() == 0,
            "bond observation price is invalid or off tick"
        );
        Ok(())
    }

    /// Check a positive market data quantity in individual securities.
    ///
    /// # Errors
    /// Returns an error if the size is not a positive whole number of lots.
    pub fn validate_observation_size(&self, size: Quantity) -> anyhow::Result<()> {
        let lot = Quantity::from_decimal_dp(self.lot_size(), 0)?;
        anyhow::ensure!(
            lot.is_positive()
                && size.precision == lot.precision
                && size.is_positive()
                && size.raw().is_multiple_of(lot.raw()),
            "bond observation requires positive whole lots"
        );
        Ok(())
    }

    /// Constructs a checked fixed-income definition from
    /// independently sourced lifecycle dates and a published terms version.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid lifecycle, non-bond terms, unsupported currency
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
        Self::new_with_maturity(
            id,
            raw_symbol,
            activation_at,
            BondMaturity::Dated(maturity_at),
            effective_at,
            available_at,
            price_precision,
            book,
        )
    }

    /// Build a bond with a dated maturity or an explicit perpetual designation.
    ///
    /// # Errors
    /// Returns an error if the lifecycle or grid is invalid or terms are unavailable.
    #[expect(clippy::too_many_arguments)]
    pub fn new_with_maturity(
        id: InstrumentId,
        raw_symbol: Symbol,
        activation_at: UnixNanos,
        maturity_at: BondMaturity,
        effective_at: UnixNanos,
        available_at: UnixNanos,
        price_precision: u8,
        book: &TermsBook,
    ) -> anyhow::Result<Self> {
        let terms = book.resolve(id, effective_at, available_at)?;
        let money = terms.money;
        let QuoteConvention::CleanPercent {
            nominal,
            nominal_currency,
            ..
        } = money.quotation
        else {
            anyhow::bail!("bond requires clean-percent quotation");
        };
        anyhow::ensure!(nominal > Decimal::ZERO, "positive bond nominal required");
        anyhow::ensure!(
            nominal_currency == money.currency || terms.effective_to.is_some(),
            "foreign bond nominal requires bounded FX terms"
        );
        anyhow::ensure!(
            money.quantity_increment == Decimal::ONE && money.lot_size.fract().is_zero(),
            "bond requires integral native units and lots"
        );
        let increment = Price::from_decimal_dp(money.price_increment, price_precision)?;
        anyhow::ensure!(
            increment.as_decimal() == money.price_increment,
            "bond tick not exactly representable"
        );
        let bond = Self {
            id,
            raw_symbol,
            currency: money.currency,
            nominal_currency: (nominal_currency != money.currency)
                .then(|| Box::new(nominal_currency)),
            lot_size: money.lot_size,
            price_increment: increment,
            activation_at,
            maturity_at,
            effective_at,
            available_at,
            isin: None,
        };
        bond.validate_structure()?;
        Ok(bond)
    }

    /// Attach the optional security identifier from a verified listing.
    ///
    /// # Errors
    /// Returns an error if the identifier is malformed or conflicts with an existing one.
    pub fn with_isin(mut self, isin: &str) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.isin.is_none_or(|current| current.as_str() == isin),
            "conflicting bond ISIN"
        );
        Self::validate_isin(isin)?;
        self.isin = Some(Ustr::from(isin));
        Ok(self)
    }

    fn validate_isin(isin: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            isin.len() == 12
                && isin
                    .bytes()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit()),
            "invalid bond ISIN"
        );
        Ok(())
    }

    fn validate_structure(&self) -> anyhow::Result<()> {
        if let Some(isin) = self.isin {
            Self::validate_isin(isin.as_str())?;
        }

        anyhow::ensure!(
            !self.activation_at.is_zero()
                && self.activation_at <= self.effective_at
                && self.maturity_at.contains(self.effective_at)
                && self.maturity_at.contains(self.available_at),
            "invalid bond lifecycle"
        );
        anyhow::ensure!(
            self.lot_size > Decimal::ZERO && self.lot_size.fract().is_zero(),
            "positive integral bond lot required"
        );
        let quantity = Quantity::from_decimal_dp(self.lot_size, 0)?;
        anyhow::ensure!(
            quantity.as_decimal() == self.lot_size,
            "bond lot exceeds native quantity bounds"
        );
        anyhow::ensure!(
            self.price_increment.is_positive(),
            "positive bond tick required"
        );
        Ok(())
    }

    /// Whether this publication retains the same contract with nondecreasing
    /// observation times. Callers must still validate the dated terms separately.
    #[must_use]
    pub fn is_republication_of(&self, prior: &Self) -> bool {
        self.effective_at >= prior.effective_at
            && self.available_at >= prior.available_at
            && self.price_increment.precision == prior.price_increment.precision
            && *self
                == Self {
                    effective_at: self.effective_at,
                    available_at: self.available_at,
                    ..prior.clone()
                }
    }

    /// Revalidate a restored definition against its original point-in-time terms.
    /// Serialized data is not itself proof of publication or economic authority.
    ///
    /// # Errors
    /// Returns an error if it encounters malformed identity, unknown terms or changed native
    /// economics.
    pub fn validate_definition(&self, book: &TermsBook) -> anyhow::Result<()> {
        self.validate_structure()?;
        let mut rebuilt = Self::new_with_maturity(
            self.id,
            self.raw_symbol,
            self.activation_at,
            self.maturity_at,
            self.effective_at,
            self.available_at,
            self.price_increment.precision,
            book,
        )?;
        // The economic publication does not contain reference identifiers.
        rebuilt.isin = self.isin;
        anyhow::ensure!(
            &rebuilt == self,
            "bond definition disagrees with published terms"
        );
        Ok(())
    }

    #[must_use]
    pub const fn id(&self) -> InstrumentId {
        self.id
    }

    #[must_use]
    pub const fn instrument_class(&self) -> InstrumentClass {
        InstrumentClass::Bond
    }

    #[must_use]
    pub const fn currency(&self) -> Currency {
        self.currency
    }

    /// Currency of outstanding principal. Legacy definitions used settlement currency.
    #[must_use]
    pub fn nominal_currency(&self) -> Currency {
        self.nominal_currency
            .as_deref()
            .copied()
            .unwrap_or(self.currency)
    }

    #[must_use]
    pub const fn maturity_at(&self) -> Option<UnixNanos> {
        match self.maturity_at {
            BondMaturity::Dated(at) => Some(at),
            BondMaturity::Perpetual => None,
        }
    }

    #[must_use]
    pub const fn lot_size(&self) -> Decimal {
        self.lot_size
    }

    #[must_use]
    pub const fn price_increment(&self) -> Price {
        self.price_increment
    }

    /// Checks a quotation against the native identity and both trade-time and
    /// settlement-time terms before returning the exact financial components.
    /// Outstanding nominal can change; currency, lot and tick revisions require
    /// an explicit new instrument definition.
    ///
    /// # Errors
    /// Returns an error if it encounters unknown lifecycle or terms, mismatched quote identity,
    /// unavailable definitions, nonpositive quantities and unsupported grid revisions.
    pub fn consideration(
        &self,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        quantity: Decimal,
        unit: QuantityUnit,
    ) -> anyhow::Result<BondConsideration> {
        self.validate_definition(book)?;
        anyhow::ensure!(
            quote.instrument == self.id
                && self.available_at <= quote.trade_at
                && self.activation_at <= quote.trade_at
                && self.effective_at <= quote.trade_at
                && quote.trade_at <= quote.settlement_at
                && self.maturity_at.contains(quote.settlement_at)
                && quantity > Decimal::ZERO,
            "bond quote outside instrument identity or lifecycle"
        );

        for at in [quote.trade_at, quote.settlement_at] {
            let terms = book.resolve(self.id, at, quote.trade_at)?;
            let money = terms.money;
            let QuoteConvention::CleanPercent {
                nominal,
                nominal_currency,
                ..
            } = money.quotation
            else {
                anyhow::bail!("bond terms changed instrument family");
            };
            anyhow::ensure!(
                nominal > Decimal::ZERO
                    && nominal_currency == self.nominal_currency()
                    && (nominal_currency == money.currency || terms.effective_to.is_some())
                    && money.currency == self.currency
                    && money.lot_size == self.lot_size
                    && money.quantity_increment == Decimal::ONE
                    && money.price_increment == self.price_increment.as_decimal(),
                "bond terms require a new instrument definition"
            );
        }
        quote.consideration(book, quantity, unit)
    }

    /// Derives pre-trade requirements for a candidate execution at a supplied
    /// clean price, settlement timestamp and explicitly bounded commission.
    /// A caller must reserve the resulting amounts atomically before admission;
    /// this calculation does not approve or match orders.
    ///
    /// # Errors
    /// Returns an error if it encounters unavailable quotation economics, off-grid quantity,
    /// non-integral board lots, negative fee bounds, or unsupported currency.
    pub fn order_economics(
        &self,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        side: OrderSide,
        quantity: Decimal,
        fee_bound: ExactMoney,
    ) -> anyhow::Result<BondOrderEconomics> {
        anyhow::ensure!(
            fee_bound.currency == self.currency && fee_bound.amount_nanos >= 0,
            "explicit nonnegative bond fee bound required"
        );
        anyhow::ensure!(
            quantity > Decimal::ZERO
                && quantity
                    .checked_rem(self.lot_size)
                    .is_some_and(|r| r.is_zero()),
            "bond order must contain whole board lots"
        );
        let consideration = self.consideration(book, quote, quantity, QuantityUnit::Native)?;
        let (cash_required, title_required) = match side {
            OrderSide::Buy => (
                consideration.dirty()?.checked_add(fee_bound)?,
                Decimal::ZERO,
            ),
            OrderSide::Sell => (fee_bound, quantity),
        };
        Ok(BondOrderEconomics {
            consideration,
            cash_required,
            title_required,
        })
    }

    /// Prepares a settlement event payload from a checked bond and signed
    /// native units. The event owner supplies account scope and revision,
    /// then posts it at the explicit settlement timestamp.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid instrument/quote identity, units or commission
    /// currency.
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
        anyhow::ensure!(
            commission.currency == self.currency,
            "bond commission currency mismatch"
        );
        Ok(crate::financial::FinancialAction::SettledBondFill {
            position_id,
            trade_id,
            quote,
            delta,
            commission,
        })
    }

    /// Prepares a reservation payload for a confirmed execution with deferred settlement.
    ///
    /// # Errors
    /// Returns an error if it encounters an invalid quote, commission currency, quantity or
    /// non-deferred settlement.
    pub fn reserve_fill_action(
        &self,
        book: &TermsBook,
        quote: PublishedBondQuote,
        position_id: String,
        trade_id: String,
        delta: Decimal,
        commission: crate::financial::ExactMoney,
    ) -> anyhow::Result<crate::financial::FinancialAction> {
        anyhow::ensure!(
            quote.trade_at < quote.settlement_at,
            "deferred bond settlement required"
        );
        self.consideration(book, &quote, delta.abs(), QuantityUnit::Native)?;
        anyhow::ensure!(
            commission.currency == self.currency,
            "bond commission currency mismatch"
        );
        Ok(crate::financial::FinancialAction::ReserveBondFill {
            position_id,
            trade_id,
            quote,
            delta,
            commission,
        })
    }

    /// Values a settled long bond position without changing cash or basis.
    /// Dirty value includes the ACI visible at the mark timestamp.
    ///
    /// # Errors
    /// Returns an error if it encounters a mismatched, flat, short or future-dated position and
    /// invalid published valuation terms.
    pub fn unrealized(
        &self,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        position: &crate::financial::FinancialPosition,
    ) -> anyhow::Result<crate::financial::ExactMoney> {
        anyhow::ensure!(
            position.instrument() == self.id
                && position.currency() == self.currency
                && position.treatment() == crate::financial::PositionTreatment::Bond
                && position.quantity() > Decimal::ZERO
                && position.last_at() <= quote.trade_at,
            "bond mark position identity or chronology mismatch"
        );
        let value = self.consideration(book, quote, position.quantity(), QuantityUnit::Native)?;
        let basis = crate::financial::ExactMoney {
            currency: self.currency,
            amount_nanos: position
                .clean_basis()
                .checked_add(position.accrued_basis())
                .ok_or_else(|| anyhow::anyhow!("bond basis overflow"))?,
        };
        value.dirty()?.checked_sub(basis)
    }
}

#[cfg(feature = "python")]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pyo3::pymethods]
impl Bond {
    /// Restore a definition and validate against explicitly supplied dated terms.
    #[staticmethod]
    #[pyo3(name = "from_json")]
    fn py_from_json(definition: &str, terms_json: &str) -> pyo3::PyResult<Self> {
        use nautilus_core::python::to_pyvalue_err;
        let bond: Self = serde_json::from_str(definition).map_err(to_pyvalue_err)?;
        let terms = TermsBook::new(serde_json::from_str(terms_json).map_err(to_pyvalue_err)?)
            .map_err(to_pyvalue_err)?;
        bond.validate_definition(&terms).map_err(to_pyvalue_err)?;
        Ok(bond)
    }

    #[pyo3(name = "to_json")]
    fn py_to_json(&self) -> pyo3::PyResult<String> {
        serde_json::to_string(self).map_err(nautilus_core::python::to_pyvalue_err)
    }

    #[getter]
    fn type_name(&self) -> &'static str {
        "Bond"
    }

    #[getter]
    #[pyo3(name = "id")]
    fn py_id(&self) -> InstrumentId {
        self.id
    }

    #[getter]
    #[pyo3(name = "raw_symbol")]
    fn py_raw_symbol(&self) -> Symbol {
        self.raw_symbol
    }

    #[getter]
    #[pyo3(name = "asset_class")]
    fn py_asset_class(&self) -> AssetClass {
        AssetClass::Debt
    }

    #[getter]
    #[pyo3(name = "instrument_class")]
    fn py_instrument_class(&self) -> InstrumentClass {
        InstrumentClass::Bond
    }

    #[getter]
    #[pyo3(name = "quote_currency")]
    fn py_quote_currency(&self) -> Currency {
        self.currency
    }

    #[getter]
    #[pyo3(name = "nominal_currency")]
    fn py_nominal_currency(&self) -> Currency {
        self.nominal_currency()
    }

    /// Return clean, accrued and dirty amounts in settlement currency nanounits.
    /// Quantity is in individual bonds. Accrued interest is already in settlement currency.
    #[pyo3(name = "consideration_nanos")]
    fn py_consideration_nanos(
        &self,
        terms_json: &str,
        quote_json: &str,
        quantity: Decimal,
    ) -> pyo3::PyResult<(i128, i128, i128)> {
        use nautilus_core::python::to_pyvalue_err;
        let book = TermsBook::new(serde_json::from_str(terms_json).map_err(to_pyvalue_err)?)
            .map_err(to_pyvalue_err)?;
        let quote = serde_json::from_str(quote_json).map_err(to_pyvalue_err)?;
        let value = self
            .consideration(&book, &quote, quantity, QuantityUnit::Native)
            .map_err(to_pyvalue_err)?;
        let dirty = value.dirty().map_err(to_pyvalue_err)?;
        Ok((
            value.clean.amount_nanos,
            value.accrued.amount_nanos,
            dirty.amount_nanos,
        ))
    }

    #[getter]
    #[pyo3(name = "lot_size")]
    fn py_lot_size(&self) -> Decimal {
        self.lot_size
    }

    #[getter]
    #[pyo3(name = "price_increment")]
    fn py_price_increment(&self) -> Price {
        self.price_increment
    }

    #[getter]
    #[pyo3(name = "maturity_at")]
    fn py_maturity_at(&self) -> Option<u64> {
        self.maturity_at().map(|at| at.as_u64())
    }

    #[getter]
    #[pyo3(name = "ts_event")]
    fn py_ts_event(&self) -> u64 {
        Instrument::ts_event(self).as_u64()
    }

    #[getter]
    #[pyo3(name = "ts_init")]
    fn py_ts_init(&self) -> u64 {
        Instrument::ts_init(self).as_u64()
    }
}

impl Instrument for Bond {
    fn into_any(self) -> InstrumentAny {
        InstrumentAny::Bond(self)
    }
    fn id(&self) -> InstrumentId {
        self.id
    }
    fn raw_symbol(&self) -> Symbol {
        self.raw_symbol
    }
    fn asset_class(&self) -> AssetClass {
        AssetClass::Debt
    }
    fn instrument_class(&self) -> InstrumentClass {
        InstrumentClass::Bond
    }
    fn underlying(&self) -> Option<Ustr> {
        None
    }
    fn base_currency(&self) -> Option<Currency> {
        None
    }
    fn quote_currency(&self) -> Currency {
        self.currency
    }
    fn settlement_currency(&self) -> Currency {
        self.currency
    }
    fn isin(&self) -> Option<Ustr> {
        self.isin
    }
    fn option_kind(&self) -> Option<OptionKind> {
        None
    }
    fn exchange(&self) -> Option<Ustr> {
        None
    }
    fn strike_price(&self) -> Option<Price> {
        None
    }
    fn activation_ns(&self) -> Option<UnixNanos> {
        Some(self.activation_at)
    }
    // Maturity is not derivative expiration; never route it to the generic
    // contract-expiry handler. The financial lifecycle owns redemption.
    fn expiration_ns(&self) -> Option<UnixNanos> {
        None
    }
    fn is_inverse(&self) -> bool {
        false
    }
    fn price_precision(&self) -> u8 {
        self.price_increment.precision
    }
    fn size_precision(&self) -> u8 {
        0
    }
    fn price_increment(&self) -> Price {
        self.price_increment
    }
    fn size_increment(&self) -> Quantity {
        Quantity::from(1)
    }
    fn multiplier(&self) -> Quantity {
        Quantity::from(1)
    }
    fn lot_size(&self) -> Option<Quantity> {
        Quantity::from_decimal_dp(self.lot_size, 0).ok()
    }
    fn max_quantity(&self) -> Option<Quantity> {
        None
    }
    fn min_quantity(&self) -> Option<Quantity> {
        None
    }
    fn max_notional(&self) -> Option<Money> {
        None
    }
    fn min_notional(&self) -> Option<Money> {
        None
    }
    fn max_price(&self) -> Option<Price> {
        None
    }
    fn min_price(&self) -> Option<Price> {
        None
    }
    fn info(&self) -> Option<&Params> {
        None
    }
    fn ts_event(&self) -> UnixNanos {
        self.effective_at
    }
    fn ts_init(&self) -> UnixNanos {
        self.effective_at.max(self.available_at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::financial::{DatedTerms, MarginRates, MoneyTerms};

    fn d(value: &str) -> Decimal {
        value.parse().unwrap()
    }

    fn terms() -> DatedTerms {
        let currency = "RUB".parse().unwrap();
        DatedTerms {
            id: "ofz-v1".into(),
            instrument: "OFZ.MOEX".parse().unwrap(),
            effective_from: 1_u64.into(),
            effective_to: Some(20_u64.into()),
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: d("10"),
                quantity_increment: Decimal::ONE,
                price_increment: d("0.01"),
                margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: d("1000"),
                    nominal_currency: currency,
                    nominal_fx: None,
                },
            },
        }
    }

    #[rstest::rstest]
    fn reported_bond_replay_archives_closed_cycles_without_settlement_pnl() {
        use crate::{
            enums::OrderSide,
            events::order::spec::OrderFilledSpec,
            identifiers::{PositionId, TradeId},
            instruments::InstrumentAny,
            position::Position,
            types::{Money, Price, Quantity},
        };

        let row = terms();
        let book = TermsBook::new(vec![row.clone()]).unwrap();
        let bond = InstrumentAny::Bond(
            Bond::new(
                row.instrument,
                Symbol::from("OFZ"),
                1_u64.into(),
                100_u64.into(),
                2_u64.into(),
                2_u64.into(),
                2,
                &book,
            )
            .unwrap(),
        );
        let fill = |trade: &str, side| {
            OrderFilledSpec::builder()
                .instrument_id(row.instrument)
                .position_id(PositionId::from("P-BOND"))
                .trade_id(TradeId::from(trade))
                .order_side(side)
                .last_qty(Quantity::from(10))
                .last_px(Price::from("99.50"))
                .currency(Currency::RUB())
                .commission(Money::from("0.25 RUB"))
                .build()
        };
        let mut position =
            Position::from_reported_bond_fill(&bond, fill("T-1", OrderSide::Buy)).unwrap();
        position.try_apply(&fill("T-2", OrderSide::Sell)).unwrap();
        assert!(position.replay_closed_cycles().unwrap().is_empty());
        position.try_apply(&fill("T-3", OrderSide::Buy)).unwrap();
        position.try_apply(&fill("T-4", OrderSide::Sell)).unwrap();
        position.try_apply(&fill("T-5", OrderSide::Buy)).unwrap();
        let cycles = position.replay_closed_cycles().unwrap();
        assert_eq!(cycles.len(), 2);
        for (cycle, trade) in cycles.iter().zip(["T-1", "T-3"]) {
            assert!(cycle.is_closed());
            assert_eq!(cycle.realized_pnl, None);
            assert_eq!(cycle.events.len(), 2);
            assert_eq!(cycle.events[0].trade_id, TradeId::from(trade));
            assert_eq!(cycle.commissions(), vec![Money::from("0.50 RUB")]);
        }
        assert_eq!(position.events.len(), 1);
        assert_eq!(position.events[0].trade_id, TradeId::from("T-5"));
    }

    #[rstest::rstest]
    fn foreign_nominal_reprices_only_with_visible_settlement_terms() {
        let mut original = terms();
        original.money.quotation = QuoteConvention::CleanPercent {
            nominal: d("1000"),
            nominal_currency: Currency::USD(),
            nominal_fx: Some(d("90")),
        };
        let mut revised = DatedTerms {
            id: "v2".into(),
            effective_from: 20_u64.into(),
            effective_to: Some(30_u64.into()),
            available_at: 19_u64.into(),
            ..original.clone()
        };
        revised.money.quotation = QuoteConvention::CleanPercent {
            nominal: d("800"),
            nominal_currency: Currency::USD(),
            nominal_fx: Some(d("90.25")),
        };
        let book = TermsBook::new(vec![original.clone(), revised.clone()]).unwrap();
        let bond = Bond::new(
            original.instrument,
            Symbol::from("OFZ"),
            1_u64.into(),
            100_u64.into(),
            2_u64.into(),
            2_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let mut definition = serde_json::to_value(&bond).unwrap();
        let restored: Bond = serde_json::from_value(definition.clone()).unwrap();
        assert_eq!(bond, restored);
        assert_eq!(bond.nominal_currency(), Currency::USD());
        definition
            .as_object_mut()
            .unwrap()
            .remove("nominal_currency");
        let substituted: Bond = serde_json::from_value(definition).unwrap();
        assert!(substituted.validate_definition(&book).is_err());
        let quote = PublishedBondQuote {
            instrument: original.instrument,
            terms_id: revised.id.clone(),
            trade_at: 19_u64.into(),
            settlement_at: 20_u64.into(),
            available_at: 18_u64.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: d("99"),
            accrued_per_bond: d("12.34"),
        };
        let fee = ExactMoney {
            currency: bond.currency(),
            amount_nanos: 1_000_000_000,
        };
        let buy = restored
            .order_economics(&book, &quote, OrderSide::Buy, d("10"), fee)
            .unwrap();
        assert_eq!(buy.consideration.clean.amount_nanos, 714_780_000_000_000);
        assert_eq!(buy.consideration.accrued.amount_nanos, 123_400_000_000);
        assert_eq!(buy.cash_required.amount_nanos, 714_904_400_000_000);
        let early = PublishedBondQuote {
            trade_at: 18_u64.into(),
            ..quote.clone()
        };
        assert!(
            bond.consideration(&book, &early, Decimal::ONE, QuantityUnit::Lots)
                .is_err()
        );
        revised.money.quotation = QuoteConvention::CleanPercent {
            nominal: d("800"),
            nominal_currency: Currency::EUR(),
            nominal_fx: Some(d("90.25")),
        };
        let changed = TermsBook::new(vec![original, revised]).unwrap();
        assert!(
            bond.consideration(&changed, &quote, Decimal::ONE, QuantityUnit::Lots)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn everdeep_bond_identity_lifecycle_and_amortized_quote() {
        let original = terms();
        let revised = DatedTerms {
            id: "ofz-v2".into(),
            effective_from: 20_u64.into(),
            effective_to: None,
            available_at: 5_u64.into(),
            money: MoneyTerms {
                quotation: QuoteConvention::CleanPercent {
                    nominal: d("800"),
                    nominal_currency: original.money.currency,
                    nominal_fx: None,
                },
                ..original.money
            },
            ..original.clone()
        };
        let book = TermsBook::new(vec![original.clone(), revised.clone()]).unwrap();
        let bond = Bond::new(
            original.instrument,
            Symbol::from("OFZ"),
            1_u64.into(),
            100_u64.into(),
            2_u64.into(),
            2_u64.into(),
            2,
            &book,
        )
        .unwrap();
        assert_eq!(bond.instrument_class(), InstrumentClass::Bond);
        assert_eq!(bond.lot_size(), d("10"));
        let quote = PublishedBondQuote {
            instrument: original.instrument,
            terms_id: revised.id.clone(),
            trade_at: 19_u64.into(),
            settlement_at: 20_u64.into(),
            available_at: 18_u64.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: d("99"),
            accrued_per_bond: d("12.34"),
        };
        let value = bond
            .consideration(&book, &quote, Decimal::ONE, QuantityUnit::Lots)
            .unwrap();
        assert_eq!(value.dirty().unwrap().amount_nanos, 8_043_400_000_000);
        let fee_bound = ExactMoney {
            currency: bond.currency(),
            amount_nanos: 1_000_000_000,
        };
        let buy = bond
            .order_economics(&book, &quote, OrderSide::Buy, d("10"), fee_bound)
            .unwrap();
        assert_eq!(buy.cash_required.amount_nanos, 8_044_400_000_000);
        assert!(
            buy.check_available(
                ExactMoney {
                    currency: bond.currency(),
                    amount_nanos: 8_044_399_999_999,
                },
                Decimal::ZERO
            )
            .is_err()
        );
        buy.check_available(buy.cash_required, Decimal::ZERO)
            .unwrap();
        let sell = bond
            .order_economics(&book, &quote, OrderSide::Sell, d("10"), fee_bound)
            .unwrap();
        assert_eq!(sell.cash_required, fee_bound);
        assert_eq!(sell.title_required, d("10"));
        assert!(sell.check_available(fee_bound, d("9")).is_err());
        assert!(
            bond.order_economics(&book, &quote, OrderSide::Buy, d("9"), fee_bound)
                .is_err()
        );
        let fee = crate::financial::ExactMoney {
            currency: bond.currency(),
            amount_nanos: 0,
        };
        let action = bond
            .settled_fill_action(
                &book,
                quote.clone(),
                "p".into(),
                "trade".into(),
                Decimal::ONE,
                fee,
            )
            .unwrap();
        assert!(matches!(
            action,
            crate::financial::FinancialAction::SettledBondFill { .. }
        ));
        assert!(
            bond.settled_fill_action(
                &book,
                quote.clone(),
                "p".into(),
                "trade".into(),
                Decimal::ZERO,
                fee
            )
            .is_err()
        );
        let empty = crate::financial::FinancialPosition::empty(
            bond.id(),
            crate::financial::PositionTreatment::Bond,
            bond.currency(),
        );
        let (position, _) = empty
            .prepare_fill(
                revised.money,
                "trade",
                20_u64.into(),
                Decimal::ONE,
                d("99"),
                Some(d("12.34")),
                fee,
            )
            .unwrap();
        let mark = PublishedBondQuote {
            trade_at: 21_u64.into(),
            settlement_at: 22_u64.into(),
            available_at: 21_u64.into(),
            clean_percent: d("100"),
            accrued_per_bond: d("15"),
            ..quote.clone()
        };
        assert_eq!(
            bond.unrealized(&book, &mark, &position)
                .unwrap()
                .amount_nanos,
            10_660_000_000
        );
        assert!(bond.unrealized(&book, &quote, &position).is_err());

        assert!(
            bond.consideration(&book, &quote, d("-1"), QuantityUnit::Native)
                .is_err()
        );
        assert!(
            bond.consideration(
                &book,
                &PublishedBondQuote {
                    settlement_at: 100_u64.into(),
                    ..quote.clone()
                },
                Decimal::ONE,
                QuantityUnit::Native
            )
            .is_err()
        );
        assert!(
            bond.consideration(
                &book,
                &PublishedBondQuote {
                    instrument: "OTHER.MOEX".parse().unwrap(),
                    ..quote.clone()
                },
                Decimal::ONE,
                QuantityUnit::Native
            )
            .is_err()
        );
        let changed = TermsBook::new(vec![
            original,
            DatedTerms {
                money: MoneyTerms {
                    price_increment: d("0.05"),
                    ..revised.money
                },
                ..revised
            },
        ])
        .unwrap();
        assert!(
            bond.consideration(&changed, &quote, Decimal::ONE, QuantityUnit::Native)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn bond_isin_is_optional_and_survives_native_and_legacy_serialization() {
        let terms = terms();
        let id = terms.instrument;
        let book = TermsBook::new(vec![terms]).unwrap();
        let legacy = Bond::new(
            id,
            Symbol::from("OFZ"),
            1_u64.into(),
            100_u64.into(),
            2_u64.into(),
            2_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let old_json = serde_json::to_value(&legacy).unwrap();
        assert!(old_json.get("isin").is_none());
        let restored: Bond = serde_json::from_value(old_json).unwrap();
        assert!(restored.isin().is_none());
        assert!(restored.clone().with_isin("bad").is_err());
        let bond = restored.with_isin("RU000A1038V6").unwrap();
        assert!(bond.clone().with_isin("RU000A1038V7").is_err());
        let encoded = serde_json::to_value(&bond).unwrap();
        let decoded: Bond = serde_json::from_value(encoded.clone()).unwrap();
        decoded.validate_definition(&book).unwrap();
        assert_eq!(decoded, bond);
        let instrument = decoded.into_any();
        assert_eq!(instrument.isin().unwrap().as_str(), "RU000A1038V6");
        assert!(!instrument.same_definition(&legacy.into_any()));
        let mut malformed = encoded;
        malformed["isin"] = serde_json::json!("RU000A1038V ");
        assert!(serde_json::from_value::<Bond>(malformed).is_err());
    }

    #[rstest::rstest]
    fn everdeep_bond_serialization_revalidates_structure_and_publications() {
        let original = terms();
        let id = original.instrument;
        let book = TermsBook::new(vec![original.clone()]).unwrap();
        let bond = Bond::new(
            id,
            Symbol::from("OFZ"),
            1_u64.into(),
            100_u64.into(),
            2_u64.into(),
            2_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let value = serde_json::to_value(&bond).unwrap();
        assert_eq!(value["maturity_at"], serde_json::json!(100));
        assert!(value.get("nominal_currency").is_none());
        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove("maturity_at");
        assert!(serde_json::from_value::<Bond>(missing).is_err());
        let restored: Bond = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(restored, bond);
        restored.validate_definition(&book).unwrap();
        let instrument = restored.clone().into_any();
        assert_eq!(instrument.asset_class(), AssetClass::Debt);
        assert_eq!(instrument.instrument_class(), InstrumentClass::Bond);
        assert_eq!(instrument.lot_size(), Some(Quantity::from(10)));
        assert_eq!(instrument.expiration_ns(), None);
        let encoded = serde_json::to_vec(&instrument).unwrap();
        let decoded: InstrumentAny = serde_json::from_slice(&encoded).unwrap();
        assert!(instrument.same_definition(&decoded));
        assert!(
            decoded
                .try_calculate_notional_value(Quantity::from(10), Price::from("99"), None)
                .is_err()
        );
        assert!(
            decoded
                .try_calculate_base_quantity(Quantity::from(10), Price::from("99"))
                .is_err()
        );
        let InstrumentAny::Bond(decoded) = decoded else {
            panic!("bond variant lost");
        };
        decoded.validate_definition(&book).unwrap();
        let mut malformed = value.clone();
        malformed["lot_size"] = serde_json::json!("-10");
        assert!(serde_json::from_value::<Bond>(malformed).is_err());
        let mut changed = value;
        changed["lot_size"] = serde_json::json!("20");
        let changed: Bond = serde_json::from_value(changed).unwrap();
        assert!(changed.validate_definition(&book).is_err());
        let late = TermsBook::new(vec![DatedTerms {
            available_at: 3_u64.into(),
            ..original
        }])
        .unwrap();
        assert!(restored.validate_definition(&late).is_err());
    }

    #[rstest::rstest]
    fn everdeep_bond_definition_rejects_spot_and_future_publication() {
        let original = terms();
        let id = original.instrument;
        let spot = TermsBook::new(vec![DatedTerms {
            money: MoneyTerms {
                quotation: QuoteConvention::CurrencyPerUnit,
                ..original.money
            },
            ..original.clone()
        }])
        .unwrap();
        assert!(
            Bond::new(
                id,
                Symbol::from("OFZ"),
                1_u64.into(),
                100_u64.into(),
                2_u64.into(),
                2_u64.into(),
                2,
                &spot
            )
            .is_err()
        );
        let late = TermsBook::new(vec![DatedTerms {
            available_at: 3_u64.into(),
            ..original
        }])
        .unwrap();
        assert!(
            Bond::new(
                id,
                Symbol::from("OFZ"),
                1_u64.into(),
                100_u64.into(),
                2_u64.into(),
                2_u64.into(),
                2,
                &late
            )
            .is_err()
        );
    }
}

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

//! Pluggable margin calculation models for [`MarginAccount`](super::MarginAccount).

use std::{fmt::Debug, sync::Arc};

use rust_decimal::Decimal;

use crate::{
    enums::OrderSide,
    instruments::Instrument,
    types::{Money, Price, Quantity},
};

/// Optional futures specification in instrument info. Amounts are positive
/// decimal strings in quote currency per exchange lot, before any rounding.
/// Without a known order side the built-in models reserve the larger amount.
pub const FUTURES_MARGIN_PER_LOT: &str = "nautilus.futures_margin_per_lot.v1";

/// Optional inclusive admission deadline in instrument info for per-lot futures
/// collateral. Existing reservations remain valued after the deadline.
pub const FUTURES_MARGIN_VALID_THROUGH_NS: &str = "nautilus.futures_margin_valid_through_ns.v1";

fn fixed_futures_margin(
    instrument: &dyn Instrument,
    quantity: Quantity,
    side: Option<OrderSide>,
) -> anyhow::Result<Option<Money>> {
    if instrument.instrument_class() != crate::enums::InstrumentClass::Future {
        return Ok(None);
    }
    let Some(spec) = instrument
        .info()
        .and_then(|info| info.get(FUTURES_MARGIN_PER_LOT))
    else {
        return Ok(None);
    };
    let currency = instrument.quote_currency();
    let lot = instrument
        .lot_size()
        .ok_or_else(|| anyhow::anyhow!("missing futures lot size"))?;
    anyhow::ensure!(
        !instrument.is_inverse()
            && spec["instrument"].as_str() == Some(instrument.id().to_string().as_str())
            && spec["currency"].as_str() == Some(currency.code.as_str())
            && spec["lot_size"].as_str() == Some(lot.to_string().as_str())
            && lot.non_zero()
            && quantity.raw.is_multiple_of(lot.raw),
        "fixed futures margin requires matching contract terms and whole lots"
    );
    let amount = |key: &str| -> anyhow::Result<Money> {
        let value = spec[key]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("missing fixed margin on {key}"))?;
        let amount = Decimal::from_str_exact(value)?;
        anyhow::ensure!(amount > Decimal::ZERO, "nonpositive fixed futures margin");
        Ok(Money::from_decimal_exact(amount, currency)?)
    };
    let lots = (quantity.raw / lot.raw).try_into()?;
    let buy = amount("buy")?;
    let sell = amount("sell")?;
    let per_lot = match side {
        Some(OrderSide::Buy) => buy.raw,
        Some(OrderSide::Sell) => sell.raw,
        None => buy.raw.max(sell.raw),
    };
    let total = per_lot
        .checked_mul(lots)
        .ok_or_else(|| anyhow::anyhow!("fixed futures margin overflow"))?;
    Ok(Some(Money::from_raw_checked(total, currency)?))
}

/// Determines how margin requirements are calculated for leveraged positions.
pub trait MarginModel: Send + Sync {
    /// Returns the stable model name used in canonical backtest results.
    #[must_use]
    fn name(&self) -> &'static str;

    /// Whether fixed per-lot initial margin also covers open futures exposure.
    /// Custom models retain their own position margin policy by default.
    fn reserves_futures_position_margin(&self) -> bool {
        false
    }

    /// Calculates the initial (order) margin requirement.
    ///
    /// # Errors
    ///
    /// Returns an error if margin cannot be computed (e.g. invalid instrument).
    fn calculate_initial_margin(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
    ) -> anyhow::Result<Money>;

    /// Calculates initial margin with the order side when known.
    /// Models with symmetric rates keep their original calculation.
    ///
    /// # Errors
    /// Returns an error if the required margin cannot be computed.
    fn calculate_initial_margin_for_side(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
        _side: Option<OrderSide>,
    ) -> anyhow::Result<Money> {
        self.calculate_initial_margin(instrument, quantity, price, leverage, use_quote_for_inverse)
    }

    /// Calculates the maintenance (position) margin requirement.
    ///
    /// # Errors
    ///
    /// Returns an error if margin cannot be computed (e.g. invalid instrument).
    fn calculate_maintenance_margin(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
    ) -> anyhow::Result<Money>;
}

/// Shared runtime handle for a margin model.
#[derive(Clone)]
pub struct MarginModelHandle(Arc<dyn MarginModel>);

impl MarginModelHandle {
    /// Creates a new [`MarginModelHandle`] from a margin model.
    #[must_use]
    pub fn new<T>(model: T) -> Self
    where
        T: MarginModel + 'static,
    {
        Self(Arc::new(model))
    }

    /// Creates a new [`MarginModelHandle`] from an existing atomically reference-counted model.
    #[must_use]
    pub fn from_arc(model: Arc<dyn MarginModel>) -> Self {
        Self(model)
    }
}

impl Debug for MarginModelHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple(stringify!(MarginModelHandle))
            .field(&"<dyn MarginModel>")
            .finish()
    }
}

impl MarginModel for MarginModelHandle {
    fn name(&self) -> &'static str {
        self.0.name()
    }

    fn reserves_futures_position_margin(&self) -> bool {
        self.0.reserves_futures_position_margin()
    }

    fn calculate_initial_margin(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
    ) -> anyhow::Result<Money> {
        self.0.calculate_initial_margin(
            instrument,
            quantity,
            price,
            leverage,
            use_quote_for_inverse,
        )
    }

    fn calculate_initial_margin_for_side(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
        side: Option<OrderSide>,
    ) -> anyhow::Result<Money> {
        self.0.calculate_initial_margin_for_side(
            instrument,
            quantity,
            price,
            leverage,
            use_quote_for_inverse,
            side,
        )
    }

    fn calculate_maintenance_margin(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
    ) -> anyhow::Result<Money> {
        self.0.calculate_maintenance_margin(
            instrument,
            quantity,
            price,
            leverage,
            use_quote_for_inverse,
        )
    }
}

/// Enum dispatch for [`MarginModel`] implementations.
#[derive(Clone, Debug)]
pub enum MarginModelAny {
    Standard(StandardMarginModel),
    Leveraged(LeveragedMarginModel),
    #[cfg(feature = "python")]
    Python(crate::python::account::margin_model::PythonMarginModel),
}

impl MarginModel for MarginModelAny {
    fn name(&self) -> &'static str {
        match self {
            Self::Standard(model) => model.name(),
            Self::Leveraged(model) => model.name(),
            #[cfg(feature = "python")]
            Self::Python(model) => model.name(),
        }
    }

    fn reserves_futures_position_margin(&self) -> bool {
        match self {
            Self::Standard(model) => model.reserves_futures_position_margin(),
            Self::Leveraged(model) => model.reserves_futures_position_margin(),
            #[cfg(feature = "python")]
            Self::Python(model) => model.reserves_futures_position_margin(),
        }
    }

    fn calculate_initial_margin(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
    ) -> anyhow::Result<Money> {
        self.calculate_initial_margin_for_side(
            instrument,
            quantity,
            price,
            leverage,
            use_quote_for_inverse,
            None,
        )
    }

    fn calculate_initial_margin_for_side(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
        side: Option<OrderSide>,
    ) -> anyhow::Result<Money> {
        match self {
            Self::Standard(m) => m.calculate_initial_margin_for_side(
                instrument,
                quantity,
                price,
                leverage,
                use_quote_for_inverse,
                side,
            ),
            Self::Leveraged(m) => m.calculate_initial_margin_for_side(
                instrument,
                quantity,
                price,
                leverage,
                use_quote_for_inverse,
                side,
            ),
            #[cfg(feature = "python")]
            Self::Python(m) => m.calculate_initial_margin_for_side(
                instrument,
                quantity,
                price,
                leverage,
                use_quote_for_inverse,
                side,
            ),
        }
    }

    fn calculate_maintenance_margin(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
    ) -> anyhow::Result<Money> {
        match self {
            Self::Standard(m) => m.calculate_maintenance_margin(
                instrument,
                quantity,
                price,
                leverage,
                use_quote_for_inverse,
            ),
            Self::Leveraged(m) => m.calculate_maintenance_margin(
                instrument,
                quantity,
                price,
                leverage,
                use_quote_for_inverse,
            ),
            #[cfg(feature = "python")]
            Self::Python(m) => m.calculate_maintenance_margin(
                instrument,
                quantity,
                price,
                leverage,
                use_quote_for_inverse,
            ),
        }
    }
}

impl Default for MarginModelAny {
    fn default() -> Self {
        Self::Leveraged(LeveragedMarginModel)
    }
}

impl Default for MarginModelHandle {
    fn default() -> Self {
        MarginModelAny::default().into()
    }
}

impl From<MarginModelAny> for MarginModelHandle {
    fn from(model: MarginModelAny) -> Self {
        Self::new(model)
    }
}

/// Uses fixed margin percentages without leverage division.
///
/// Margin is calculated as `notional_value * margin_rate`, ignoring the
/// account leverage. Appropriate for execution providers where margin
/// requirements are fixed percentages of notional value.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.model", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.model")
)]
pub struct StandardMarginModel;

impl MarginModel for StandardMarginModel {
    fn name(&self) -> &'static str {
        "standard"
    }

    fn reserves_futures_position_margin(&self) -> bool {
        true
    }

    fn calculate_initial_margin(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
    ) -> anyhow::Result<Money> {
        self.calculate_initial_margin_for_side(
            instrument,
            quantity,
            price,
            leverage,
            use_quote_for_inverse,
            None,
        )
    }

    fn calculate_initial_margin_for_side(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        _leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
        side: Option<OrderSide>,
    ) -> anyhow::Result<Money> {
        if let Some(required) = fixed_futures_margin(instrument, quantity, side)? {
            return Ok(required);
        }

        let use_quote = use_quote_for_inverse.unwrap_or(false);
        let notional = instrument.try_calculate_notional_value(quantity, price, Some(use_quote))?;
        // Spreads and options may quote negative, which carries the sign into the notional.
        // A requirement is a reserve against exposure magnitude, so take it on `abs`.
        let margin = notional
            .as_decimal()
            .abs()
            .checked_mul(instrument.margin_init())
            .ok_or_else(|| anyhow::anyhow!("initial margin calculation overflow"))?;
        Money::from_decimal(margin, notional.currency).map_err(Into::into)
    }

    fn calculate_maintenance_margin(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        _leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
    ) -> anyhow::Result<Money> {
        let use_quote = use_quote_for_inverse.unwrap_or(false);
        let notional = instrument.try_calculate_notional_value(quantity, price, Some(use_quote))?;
        let margin = notional
            .as_decimal()
            .abs()
            .checked_mul(instrument.margin_maint())
            .ok_or_else(|| anyhow::anyhow!("maintenance margin calculation overflow"))?;
        Money::from_decimal(margin, notional.currency).map_err(Into::into)
    }
}

/// Divides notional value by leverage before applying margin rates.
///
/// Margin is calculated as `(notional_value / leverage) * margin_rate`.
/// This is the default model, appropriate for crypto exchanges and venues
/// where leverage directly reduces margin requirements.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.model", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.model")
)]
pub struct LeveragedMarginModel;

impl MarginModel for LeveragedMarginModel {
    fn name(&self) -> &'static str {
        "leveraged"
    }

    fn reserves_futures_position_margin(&self) -> bool {
        true
    }

    fn calculate_initial_margin(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
    ) -> anyhow::Result<Money> {
        self.calculate_initial_margin_for_side(
            instrument,
            quantity,
            price,
            leverage,
            use_quote_for_inverse,
            None,
        )
    }

    fn calculate_initial_margin_for_side(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
        side: Option<OrderSide>,
    ) -> anyhow::Result<Money> {
        if leverage <= Decimal::ZERO {
            anyhow::bail!("Invalid leverage {leverage} for {}", instrument.id());
        }

        if let Some(required) = fixed_futures_margin(instrument, quantity, side)? {
            return Ok(required);
        }

        let use_quote = use_quote_for_inverse.unwrap_or(false);
        let notional = instrument.try_calculate_notional_value(quantity, price, Some(use_quote))?;
        let margin = notional
            .as_decimal()
            .abs()
            .checked_div(leverage)
            .and_then(|adjusted| adjusted.checked_mul(instrument.margin_init()))
            .ok_or_else(|| anyhow::anyhow!("initial margin calculation overflow"))?;
        Money::from_decimal(margin, notional.currency).map_err(Into::into)
    }

    fn calculate_maintenance_margin(
        &self,
        instrument: &dyn Instrument,
        quantity: Quantity,
        price: Price,
        leverage: Decimal,
        use_quote_for_inverse: Option<bool>,
    ) -> anyhow::Result<Money> {
        if leverage <= Decimal::ZERO {
            anyhow::bail!("Invalid leverage {leverage} for {}", instrument.id());
        }

        let use_quote = use_quote_for_inverse.unwrap_or(false);
        let notional = instrument.try_calculate_notional_value(quantity, price, Some(use_quote))?;
        let margin = notional
            .as_decimal()
            .abs()
            .checked_div(leverage)
            .and_then(|adjusted| adjusted.checked_mul(instrument.margin_maint()))
            .ok_or_else(|| anyhow::anyhow!("maintenance margin calculation overflow"))?;
        Money::from_decimal(margin, notional.currency).map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use ustr::Ustr;

    use super::*;
    use crate::{
        enums::AssetClass,
        identifiers::{InstrumentId, Symbol},
        instruments::{
            CryptoFuture, CryptoPerpetual, FuturesSpread, Instrument,
            stubs::{btcusd_inverse_perp, crypto_perpetual_ethusdt, ethbtc_quanto},
        },
        types::{Currency, Price, Quantity},
    };

    struct FixedMarginModel {
        initial: Money,
        maintenance: Money,
    }

    impl MarginModel for FixedMarginModel {
        fn name(&self) -> &'static str {
            "fixed"
        }

        fn calculate_initial_margin(
            &self,
            _instrument: &dyn Instrument,
            _quantity: Quantity,
            _price: Price,
            _leverage: Decimal,
            _use_quote_for_inverse: Option<bool>,
        ) -> anyhow::Result<Money> {
            Ok(self.initial)
        }

        fn calculate_maintenance_margin(
            &self,
            _instrument: &dyn Instrument,
            _quantity: Quantity,
            _price: Price,
            _leverage: Decimal,
            _use_quote_for_inverse: Option<bool>,
        ) -> anyhow::Result<Money> {
            Ok(self.maintenance)
        }
    }

    fn ethusdt() -> CryptoPerpetual {
        crypto_perpetual_ethusdt()
    }

    #[rstest]
    fn test_leveraged_initial_margin() {
        let model = LeveragedMarginModel;
        let instrument = ethusdt();
        let quantity = Quantity::from("10.000");
        let price = Price::from("5000.00");
        let leverage = dec!(10);

        let margin = model
            .calculate_initial_margin(&instrument, quantity, price, leverage, None)
            .unwrap();

        // notional = 10 * 5000 = 50000, adjusted = 50000/10 = 5000
        // margin = 5000 * margin_init
        let expected = Decimal::from(50000) / leverage * instrument.margin_init();
        assert_eq!(margin.as_decimal(), expected);
        assert_eq!(margin.currency, Currency::USDT());
    }

    #[rstest]
    #[case("15.000000001", "10")]
    #[case("10", "15.000000001")]
    fn fixed_margin_uses_whole_lots_without_price_or_leverage_scaling(
        #[case] buy: &str,
        #[case] sell: &str,
    ) {
        use nautilus_core::Params;
        use serde_json::json;

        let mut future = crate::instruments::stubs::futures_contract_es(None, None);
        future.lot_size = Quantity::from(5);
        let spec = json!({
            "instrument": future.id.to_string(), "currency": "USD",
            "lot_size": "5", "buy": buy, "sell": sell,
        });
        let info = |value| {
            Params::new(
                [(FUTURES_MARGIN_PER_LOT.to_string(), value)]
                    .into_iter()
                    .collect(),
            )
        };
        future.info = Some(info(spec.clone()));
        let calculate = |model: &dyn MarginModel, contract: &dyn Instrument, units: u64, price| {
            model.calculate_initial_margin(contract, Quantity::from(units), price, dec!(10), None)
        };
        let expected = Money::from_decimal_exact(dec!(30.000000002), Currency::USD()).unwrap();

        for price in ["-50.00", "0.00", "1000.00"] {
            for model in [
                &StandardMarginModel as &dyn MarginModel,
                &LeveragedMarginModel,
            ] {
                assert_eq!(
                    calculate(model, &future, 10_u64, Price::from(price)).unwrap(),
                    expected
                );
            }
        }
        let account_model = MarginModelHandle::default();

        for (side, amount) in [(OrderSide::Buy, buy), (OrderSide::Sell, sell)] {
            let required = account_model
                .calculate_initial_margin_for_side(
                    &future,
                    Quantity::from(5),
                    Price::from("20.00"),
                    dec!(10),
                    None,
                    Some(side),
                )
                .unwrap();
            assert_eq!(
                required.as_decimal(),
                Decimal::from_str_exact(amount).unwrap()
            );
        }
        let price = Price::from("75.00");
        assert!(calculate(&StandardMarginModel, &future, 6, price).is_err());

        for (field, invalid) in [
            ("currency", json!("EUR")),
            ("instrument", json!("OTHER.GLBX")),
            ("lot_size", json!("1")),
            ("buy", json!("-1")),
            ("sell", json!("0")),
            ("buy", json!(1)),
            ("sell", json!(null)),
            ("sell", json!("1e100")),
        ] {
            let mut changed = spec.clone();
            changed[field] = invalid;
            future.info = Some(info(changed));
            assert!(calculate(&LeveragedMarginModel, &future, 10, price).is_err());
        }
        future.info = None;
        future.margin_init = dec!(0.1);
        assert_eq!(
            calculate(&StandardMarginModel, &future, 10, price)
                .unwrap()
                .as_decimal(),
            dec!(75) * future.multiplier.as_decimal(),
        );
    }

    #[rstest]
    fn test_standard_ignores_leverage() {
        let model = StandardMarginModel;
        let instrument = ethusdt();
        let quantity = Quantity::from("10.000");
        let price = Price::from("5000.00");

        let margin_low = model
            .calculate_initial_margin(&instrument, quantity, price, dec!(2), None)
            .unwrap();
        let margin_high = model
            .calculate_initial_margin(&instrument, quantity, price, dec!(100), None)
            .unwrap();

        // StandardMarginModel ignores leverage so both should be equal
        assert_eq!(margin_low, margin_high);
    }

    /// A spread carrying non-zero margin rates, so the assertions below cannot pass on a
    /// zero requirement. `FuturesSpread` is one of the classes permitting a negative
    /// price (see `InstrumentClass::allows_negative_price`).
    fn negative_price_spread() -> FuturesSpread {
        FuturesSpread::builder()
            .instrument_id(InstrumentId::from("ESM4-ESU4.GLBX"))
            .raw_symbol(Symbol::from("ESM4-ESU4"))
            .asset_class(AssetClass::Index)
            .underlying(Ustr::from("ES"))
            .strategy_type(Ustr::from("EQ"))
            .activation_ns(1_000.into())
            .expiration_ns(2_000.into())
            .currency(Currency::USD())
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .multiplier(Quantity::from(50))
            .lot_size(Quantity::from(1))
            .margin_init(dec!(0.01))
            .margin_maint(dec!(0.02))
            .ts_event(1.into())
            .ts_init(2.into())
            .build()
            .unwrap()
    }

    #[rstest]
    fn test_standard_margin_is_positive_for_a_negative_price() {
        let model = StandardMarginModel;
        let instrument = negative_price_spread();
        let quantity = Quantity::from(2);
        let positive = Price::from("2.00");
        let negative = Price::from("-2.00");

        let initial = model
            .calculate_initial_margin(&instrument, quantity, negative, dec!(1), None)
            .unwrap();
        let maintenance = model
            .calculate_maintenance_margin(&instrument, quantity, negative, dec!(1), None)
            .unwrap();

        // notional magnitude = 2 * 50 * 2.00 = 200
        assert_eq!(initial.as_decimal(), dec!(2));
        assert_eq!(maintenance.as_decimal(), dec!(4));
        // A negative quote reserves the same as the equivalent positive one.
        assert_eq!(
            initial,
            model
                .calculate_initial_margin(&instrument, quantity, positive, dec!(1), None)
                .unwrap()
        );
    }

    #[rstest]
    fn test_leveraged_margin_is_positive_for_a_negative_price() {
        let model = LeveragedMarginModel;
        let instrument = negative_price_spread();
        let quantity = Quantity::from(2);
        let negative = Price::from("-2.00");
        let leverage = dec!(10);

        let initial = model
            .calculate_initial_margin(&instrument, quantity, negative, leverage, None)
            .unwrap();
        let maintenance = model
            .calculate_maintenance_margin(&instrument, quantity, negative, leverage, None)
            .unwrap();

        // notional magnitude = 200, adjusted = 200 / 10 = 20
        assert_eq!(initial.as_decimal(), dec!(0.2));
        assert_eq!(maintenance.as_decimal(), dec!(0.4));
    }

    #[rstest]
    #[case::zero(Decimal::ZERO)]
    #[case::negative(dec!(-1))]
    fn test_leveraged_rejects_non_positive_leverage(#[case] leverage: Decimal) {
        let model = LeveragedMarginModel;
        let instrument = ethusdt();
        let quantity = Quantity::from("1.000");
        let price = Price::from("5000.00");
        let expected = format!("Invalid leverage {leverage} for {}", instrument.id());

        let initial = model.calculate_initial_margin(&instrument, quantity, price, leverage, None);
        let maintenance =
            model.calculate_maintenance_margin(&instrument, quantity, price, leverage, None);

        assert_eq!(initial.unwrap_err().to_string(), expected);
        assert_eq!(maintenance.unwrap_err().to_string(), expected);
    }

    #[rstest]
    fn test_leveraged_margin_decimal_overflow_returns_error() {
        let model = LeveragedMarginModel;
        let instrument = ethusdt();
        let quantity = Quantity::from("1.000");
        let price = Price::from("5000.00");
        let leverage = Decimal::new(1, 28);

        let initial = model.calculate_initial_margin(&instrument, quantity, price, leverage, None);
        let maintenance =
            model.calculate_maintenance_margin(&instrument, quantity, price, leverage, None);

        assert_eq!(
            initial.unwrap_err().to_string(),
            "initial margin calculation overflow"
        );
        assert_eq!(
            maintenance.unwrap_err().to_string(),
            "maintenance margin calculation overflow"
        );
    }

    #[rstest]
    fn test_margin_model_any_default_is_leveraged() {
        let model = MarginModelAny::default();
        assert!(model.reserves_futures_position_margin());
        assert!(MarginModelHandle::new(StandardMarginModel).reserves_futures_position_margin());
        let instrument = ethusdt();
        let quantity = Quantity::from("10.000");
        let price = Price::from("5000.00");
        let leverage = dec!(10);

        let initial = model
            .calculate_initial_margin(&instrument, quantity, price, leverage, None)
            .unwrap();
        let maintenance = model
            .calculate_maintenance_margin(&instrument, quantity, price, leverage, None)
            .unwrap();

        // notional = 10 * 5000 = 50000, adjusted = 50000 / 10 = 5000
        assert!(matches!(model, MarginModelAny::Leveraged(_)));
        assert_eq!(model.name(), "leveraged");
        assert_eq!(
            initial.as_decimal(),
            Decimal::from(5000) * instrument.margin_init()
        );
        assert_eq!(
            maintenance.as_decimal(),
            Decimal::from(5000) * instrument.margin_maint()
        );
    }

    #[rstest]
    fn test_margin_model_any_standard_dispatches_to_the_standard_model() {
        let model = MarginModelAny::Standard(StandardMarginModel);
        let instrument = ethusdt();
        let quantity = Quantity::from("10.000");
        let price = Price::from("5000.00");
        let leverage = dec!(10);

        let initial = model
            .calculate_initial_margin(&instrument, quantity, price, leverage, None)
            .unwrap();
        let maintenance = model
            .calculate_maintenance_margin(&instrument, quantity, price, leverage, None)
            .unwrap();

        // notional = 10 * 5000 = 50000, which the standard model reserves against in full
        assert_eq!(model.name(), "standard");
        assert_eq!(
            initial.as_decimal(),
            Decimal::from(50000) * instrument.margin_init()
        );
        assert_eq!(
            maintenance.as_decimal(),
            Decimal::from(50000) * instrument.margin_maint()
        );
        assert_eq!(initial.currency, Currency::USDT());
    }

    #[rstest]
    fn test_margin_model_handle_calls_custom_model() {
        let initial = Money::from("12.34 USDT");
        let maintenance = Money::from("5.67 USDT");

        let model: Arc<dyn MarginModel> = Arc::new(FixedMarginModel {
            initial,
            maintenance,
        });

        let handle = MarginModelHandle::from_arc(model);
        let cloned_handle = handle.clone();
        drop(handle);
        let instrument = ethusdt();

        let initial_result = cloned_handle
            .calculate_initial_margin(
                &instrument,
                Quantity::from("1.000"),
                Price::from("5000.00"),
                dec!(10),
                None,
            )
            .unwrap();
        let maintenance_result = cloned_handle
            .calculate_maintenance_margin(
                &instrument,
                Quantity::from("1.000"),
                Price::from("5000.00"),
                dec!(10),
                None,
            )
            .unwrap();

        assert_eq!(cloned_handle.name(), "fixed");
        assert!(!cloned_handle.reserves_futures_position_margin());
        assert_eq!(initial_result, initial);
        assert_eq!(maintenance_result, maintenance);
    }

    #[rstest]
    fn test_maintenance_margin() {
        let model = LeveragedMarginModel;
        let instrument = ethusdt();
        let quantity = Quantity::from("10.000");
        let price = Price::from("5000.00");
        let leverage = dec!(10);

        let margin = model
            .calculate_maintenance_margin(&instrument, quantity, price, leverage, None)
            .unwrap();

        let expected = Decimal::from(50000) / leverage * instrument.margin_maint();
        assert_eq!(margin.as_decimal(), expected);
    }

    // Rates are 0.1 initial and 0.05 maintenance, notionals are 50000 USDT (linear),
    // 2 BTC (inverse) and 5 USDT (quanto), halved by the leveraged model at 2x leverage.
    #[rstest]
    #[case::standard_linear(
        MarginModelAny::Standard(StandardMarginModel),
        "linear",
        "5000 USDT",
        "2500 USDT"
    )]
    #[case::standard_inverse(
        MarginModelAny::Standard(StandardMarginModel),
        "inverse",
        "0.2 BTC",
        "0.1 BTC"
    )]
    #[case::standard_quanto(
        MarginModelAny::Standard(StandardMarginModel),
        "quanto",
        "0.5 USDT",
        "0.25 USDT"
    )]
    #[case::leveraged_linear(
        MarginModelAny::Leveraged(LeveragedMarginModel),
        "linear",
        "2500 USDT",
        "1250 USDT"
    )]
    #[case::leveraged_inverse(
        MarginModelAny::Leveraged(LeveragedMarginModel),
        "inverse",
        "0.1 BTC",
        "0.05 BTC"
    )]
    #[case::leveraged_quanto(
        MarginModelAny::Leveraged(LeveragedMarginModel),
        "quanto",
        "0.25 USDT",
        "0.125 USDT"
    )]
    fn test_margin_amount_and_currency(
        #[case] model: MarginModelAny,
        #[case] contract: &str,
        #[case] expected_initial: &str,
        #[case] expected_maintenance: &str,
        mut crypto_perpetual_ethusdt: CryptoPerpetual,
        mut btcusd_inverse_perp: CryptoPerpetual,
        mut ethbtc_quanto: CryptoFuture,
    ) {
        let (instrument, quantity, price) = match contract {
            "linear" => {
                crypto_perpetual_ethusdt.margin_init = dec!(0.1);
                crypto_perpetual_ethusdt.margin_maint = dec!(0.05);
                let quantity = Quantity::from("10.000");

                (
                    crypto_perpetual_ethusdt.into_any(),
                    quantity,
                    Price::from("5000.00"),
                )
            }
            "inverse" => {
                btcusd_inverse_perp.margin_init = dec!(0.1);
                btcusd_inverse_perp.margin_maint = dec!(0.05);
                let quantity = Quantity::from("100000");

                (
                    btcusd_inverse_perp.into_any(),
                    quantity,
                    Price::from("50000.0"),
                )
            }
            "quanto" => {
                ethbtc_quanto.margin_init = dec!(0.1);
                ethbtc_quanto.margin_maint = dec!(0.05);
                let quantity = Quantity::from("100.000");
                (ethbtc_quanto.into_any(), quantity, Price::from("0.05000"))
            }
            _ => unreachable!(),
        };

        let initial = model
            .calculate_initial_margin(&instrument, quantity, price, dec!(2), None)
            .unwrap();
        let maintenance = model
            .calculate_maintenance_margin(&instrument, quantity, price, dec!(2), None)
            .unwrap();

        assert_eq!(initial, Money::from(expected_initial));
        assert_eq!(maintenance, Money::from(expected_maintenance));
    }
}

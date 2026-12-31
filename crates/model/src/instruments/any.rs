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

use std::ops::Range;

use enum_dispatch::enum_dispatch;
use nautilus_core::{UnixNanos, correctness::CorrectnessResult};
use serde::{Deserialize, Serialize};

use super::{
    Instrument, betting::BettingInstrument, binary_option::BinaryOption, bond::Bond, cfd::Cfd,
    commodity::Commodity, crypto_future::CryptoFuture, crypto_futures_spread::CryptoFuturesSpread,
    crypto_option::CryptoOption, crypto_option_spread::CryptoOptionSpread,
    crypto_perpetual::CryptoPerpetual, currency_pair::CurrencyPair, equity::Equity,
    futures_contract::FuturesContract, futures_spread::FuturesSpread,
    index_instrument::IndexInstrument, option_contract::OptionContract,
    option_spread::OptionSpread, perpetual_contract::PerpetualContract,
    tokenized_asset::TokenizedAsset,
};
use crate::{
    data::{InstrumentClose, QuoteTick, TradeTick},
    enums::{InstrumentCloseType, OptionKind, OptionPremiumStyle},
    events::{OrderDeniedReason, OrderPriceField},
    types::{Currency, Price, Quantity},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[enum_dispatch(Instrument)]
pub enum InstrumentAny {
    Betting(BettingInstrument),
    BinaryOption(BinaryOption),
    Cfd(Cfd),
    Commodity(Commodity),
    CryptoFuture(CryptoFuture),
    CryptoFuturesSpread(CryptoFuturesSpread),
    CryptoOption(CryptoOption),
    CryptoOptionSpread(CryptoOptionSpread),
    CryptoPerpetual(CryptoPerpetual),
    CurrencyPair(CurrencyPair),
    Equity(Equity),
    FuturesContract(FuturesContract),
    FuturesSpread(FuturesSpread),
    IndexInstrument(IndexInstrument),
    OptionContract(OptionContract),
    OptionSpread(OptionSpread),
    PerpetualContract(PerpetualContract),
    TokenizedAsset(TokenizedAsset),
    // Append to preserve the discriminant order of existing serialized variants.
    Bond(Bond),
}

impl InstrumentAny {
    /// Returns the half-open lifetime of a MOEX derivative with a reusable symbol.
    #[must_use]
    pub fn moex_derivative_lifetime(&self) -> Option<Range<UnixNanos>> {
        let id = self.id();

        if id.venue.as_str() != "MOEX" {
            return None;
        }

        match self {
            Self::FuturesContract(f) if id.symbol.as_str().ends_with("-SPBFUT") => {
                Some(f.activation_ns..f.expiration_ns)
            }
            Self::OptionContract(o) if id.symbol.as_str().ends_with("-SPBOPT") => {
                Some(o.activation_ns..o.expiration_ns)
            }
            _ => None,
        }
    }

    /// Returns the trading interval without changing the series expiry or settlement window.
    /// Invalid last trade metadata closes the interval.
    #[must_use]
    pub fn moex_trading_window(&self) -> Option<Range<UnixNanos>> {
        let mut window = self.moex_derivative_lifetime()?;
        if let Self::OptionContract(option) = self
            && let Some(value) = option
                .info
                .as_ref()
                .and_then(|info| info.get(OptionContract::MOEX_LAST_TRADE_NS))
        {
            window.end = window
                .end
                .min(value.as_u64().map_or(window.start, UnixNanos::from));
        }
        Some(window)
    }

    /// Returns when matching stops and the engine must resolve outstanding orders.
    /// A MOEX equity option can require a later receipt to settle an open position.
    #[must_use]
    pub fn matching_expiration_ns(&self) -> Option<UnixNanos> {
        if let Self::OptionContract(option) = self
            && let Some(expiry) = option.moex_equity_expiry()
        {
            return Some(expiry);
        }

        self.expiration_ns()
    }

    /// Checks the order of the definition timestamps and its receipt by the cutoff.
    #[must_use]
    pub fn definition_visible_at(&self, at: UnixNanos) -> bool {
        let received = Instrument::ts_init(self);
        self.ts_event() <= received && received <= at
    }

    /// Checks whether a reusable MOEX contract is active and its definition has arrived.
    #[must_use]
    pub fn contract_available_at(&self, at: UnixNanos) -> bool {
        self.moex_trading_window()
            .is_none_or(|window| self.definition_visible_at(at) && window.contains(&at))
    }

    /// Checks the exchange and receipt clocks of a point price for a reusable MOEX symbol.
    #[must_use]
    pub fn accepts_price_time(&self, event: UnixNanos, received: UnixNanos) -> bool {
        self.moex_trading_window()
            .is_none_or(|window| event <= received && window.contains(&event))
    }

    /// Checks an end-stamped bar, including the last trading boundary.
    #[must_use]
    pub fn accepts_bar_close_time(&self, event: UnixNanos, received: UnixNanos) -> bool {
        self.moex_trading_window()
            .is_none_or(|window| event <= received && window.start < event && event <= window.end)
    }

    /// Includes both boundary instants for exchange status and settlement messages.
    #[must_use]
    pub fn accepts_lifecycle_time(&self, event: UnixNanos, received: UnixNanos) -> bool {
        self.moex_derivative_lifetime()
            .is_none_or(|window| event <= received && window.start <= event && event <= window.end)
    }

    /// Checks the lifecycle and the exercise time and payout of MOEX equity options.
    #[must_use]
    pub fn accepts_instrument_close(&self, close: &InstrumentClose) -> bool {
        if self.id() != close.instrument_id
            || !self.accepts_lifecycle_time(close.ts_event, close.ts_init)
        {
            return false;
        }

        if close.close_type == InstrumentCloseType::ContractExpired
            && let Self::OptionContract(option) = self
            && option.requires_moex_equity_close()
        {
            let price = close.close_price;
            return option.moex_equity_expiry() == Some(close.ts_event)
                && !price.is_sentinel()
                && price.raw >= 0
                && (option.option_kind != OptionKind::Put || price < option.strike_price);
        }
        true
    }

    /// Checks the venue's mandatory price increment without rounding the observation.
    /// Venues with other tick rules retain their own validation.
    #[must_use]
    pub fn matches_required_price_increment(&self, price: Price) -> bool {
        if self.id().venue.as_str() != "MOEX" {
            return true;
        }
        let tick = self.price_increment();
        tick.is_positive()
            && !price.is_error()
            && !price.is_undefined()
            && price.raw().checked_rem(tick.raw()) == Some(0)
    }

    /// Checks mandatory venue rules for a market price used in valuation or execution.
    #[must_use]
    pub fn meets_market_price_rules(&self, price: Price) -> bool {
        self.id().venue.as_str() != "MOEX"
            || (self.matches_required_price_increment(price)
                && (price.is_positive() || self.allows_negative_price()))
    }

    /// Checks the venue's requirements for a complete two-sided quote.
    #[must_use]
    pub fn meets_quote_rules(&self, quote: &QuoteTick) -> bool {
        self.id().venue.as_str() != "MOEX"
            || (quote.instrument_id == self.id()
                && quote.ts_event <= quote.ts_init
                && self.accepts_price_time(quote.ts_event, quote.ts_init)
                && quote.bid_size.is_positive()
                && quote.ask_size.is_positive()
                && quote.bid_price <= quote.ask_price
                && self.meets_market_price_rules(quote.bid_price)
                && self.meets_market_price_rules(quote.ask_price))
    }

    /// Checks the venue's requirements for a last trade observation.
    #[must_use]
    pub fn meets_trade_rules(&self, trade: &TradeTick) -> bool {
        self.id().venue.as_str() != "MOEX"
            || (trade.instrument_id == self.id()
                && trade.ts_event <= trade.ts_init
                && self.accepts_price_time(trade.ts_event, trade.ts_init)
                && trade.size.is_positive()
                && self.meets_market_price_rules(trade.price))
    }

    /// Returns the local denial for an order price outside the mandatory tick grid.
    #[must_use]
    pub fn order_tick_rejection(
        &self,
        price: Price,
        field: OrderPriceField,
    ) -> Option<OrderDeniedReason> {
        (!self.matches_required_price_increment(price)).then(|| {
            OrderDeniedReason::PriceNotMultipleOfTick {
                field,
                price,
                tick: self.price_increment(),
            }
        })
    }

    /// Returns the mandatory order lot in base units. On other venues the
    /// reported lot can be descriptive and odd lots may trade.
    #[must_use]
    pub fn required_order_lot(&self) -> Option<Quantity> {
        if self.id().venue.as_str() == "MOEX" {
            self.lot_size()
        } else {
            None
        }
    }

    /// Checks the submitted amount, independently of position and data precision.
    #[must_use]
    pub fn order_lot_rejection(
        &self,
        quantity: Quantity,
        is_quote_quantity: bool,
    ) -> Option<OrderDeniedReason> {
        let lot_size = self.required_order_lot()?;

        if is_quote_quantity {
            return Some(OrderDeniedReason::unsupported_quote_quantity());
        }

        if quantity.raw().checked_rem(lot_size.raw()) != Some(0) {
            return Some(OrderDeniedReason::QuantityNotMultipleOfLot { quantity, lot_size });
        }

        None
    }

    /// Checks a replacement against both the current lot and the quantity
    /// still eligible for execution. A zero remainder requires cancellation.
    #[must_use]
    pub fn amendment_lot_rejection(
        &self,
        quantity: Quantity,
        is_quote_quantity: bool,
        filled: Quantity,
        non_reopened_voided: Quantity,
    ) -> Option<OrderDeniedReason> {
        let lot_size = self.required_order_lot()?;
        let remaining = quantity
            .saturating_sub(filled)
            .saturating_sub(non_reopened_voided);

        if remaining.is_zero() {
            return Some(OrderDeniedReason::QuantityBelowMinimum {
                effective_quantity: remaining,
                min_quantity: lot_size,
            });
        }
        self.order_lot_rejection(quantity, is_quote_quantity)
            .or_else(|| self.order_lot_rejection(remaining, false))
    }

    /// Returns the asset reserved and delivered in a multi-currency cash account.
    /// Commodity delivery units are local to the venue and do not define an FX rate.
    ///
    /// # Errors
    ///
    /// Returns an error if a stored commodity has invalid delivery metadata.
    pub fn cash_asset_currency(&self) -> CorrectnessResult<Option<Currency>> {
        match self {
            Self::Commodity(item) => Commodity::delivery_currency(
                item.info.as_ref(),
                item.quote_currency,
                item.size_precision,
            ),
            _ => Ok(self.base_currency()),
        }
    }

    #[must_use]
    pub fn get_base_quantity(&self, quantity: Quantity, last_px: Price) -> Quantity {
        self.calculate_base_quantity(quantity, last_px)
    }

    /// Returns the premium style specified on a vanilla option.
    #[must_use]
    pub const fn premium_style(&self) -> Option<OptionPremiumStyle> {
        match self {
            Self::CryptoOption(option) => option.premium_style,
            Self::OptionContract(option) => option.premium_style,
            _ => None,
        }
    }

    /// Returns true if the instrument is a spread instrument.
    #[must_use]
    pub fn is_spread(&self) -> bool {
        matches!(
            self,
            Self::FuturesSpread(_)
                | Self::OptionSpread(_)
                | Self::CryptoFuturesSpread(_)
                | Self::CryptoOptionSpread(_)
        )
    }

    /// Compares the serialized instrument definitions, ignoring their event and initialization timestamps.
    ///
    /// Returns false if either definition cannot be serialized.
    #[must_use]
    pub fn same_definition(&self, other: &Self) -> bool {
        fn normalized(instrument: &InstrumentAny) -> Option<serde_json::Value> {
            let mut value = serde_json::to_value(instrument).ok()?;
            if let Some(definition) = value
                .as_object_mut()
                .and_then(|obj| obj.values_mut().next())
                .and_then(serde_json::Value::as_object_mut)
            {
                definition.remove("ts_event");
                definition.remove("ts_init");
            }

            Some(value)
        }

        // A serialization failure compares as changed so updates are never suppressed
        match (normalized(self), normalized(other)) {
            (Some(a), Some(b)) => a == b,
            _ => false,
        }
    }
}

impl PartialEq for InstrumentAny {
    fn eq(&self, other: &Self) -> bool {
        self.id() == other.id()
    }
}

impl crate::data::HasTsInit for InstrumentAny {
    fn ts_init(&self) -> nautilus_core::UnixNanos {
        Instrument::ts_init(self)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::instruments::stubs::*;

    #[rstest]
    #[case::betting(InstrumentAny::Betting(betting()), "3.33")]
    #[case::binary_option(InstrumentAny::BinaryOption(binary_option()), "3.33")]
    #[case::cfd(InstrumentAny::Cfd(cfd_gold()), "3")]
    #[case::commodity(InstrumentAny::Commodity(commodity_gold()), "3")]
    #[case::crypto_future(
        InstrumentAny::CryptoFuture(crypto_future_btcusdt(
            2,
            6,
            Price::from("0.01"),
            Quantity::from("0.000001"),
        )),
        "3.333333"
    )]
    #[case::crypto_futures_spread(
        InstrumentAny::CryptoFuturesSpread(crypto_futures_spread_btc_deribit()),
        "3"
    )]
    #[case::crypto_option(
        InstrumentAny::CryptoOption(crypto_option_btc_deribit(
            3,
            1,
            Price::from("0.001"),
            Quantity::from("0.1"),
        )),
        "3.3"
    )]
    #[case::crypto_option_spread(
        InstrumentAny::CryptoOptionSpread(crypto_option_spread_btc_deribit()),
        "3.3"
    )]
    #[case::crypto_perpetual(InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt()), "3.333")]
    #[case::currency_pair(InstrumentAny::CurrencyPair(currency_pair_btcusdt()), "3.333333")]
    #[case::equity(InstrumentAny::Equity(equity_aapl()), "3")]
    #[case::futures_contract(InstrumentAny::FuturesContract(futures_contract_es(None, None)), "3")]
    #[case::futures_spread(InstrumentAny::FuturesSpread(futures_spread_es()), "3")]
    #[case::index(InstrumentAny::IndexInstrument(index_instrument_spx()), "3")]
    #[case::option_contract(InstrumentAny::OptionContract(option_contract_appl()), "3")]
    #[case::option_spread(InstrumentAny::OptionSpread(option_spread()), "3")]
    #[case::perpetual_contract(InstrumentAny::PerpetualContract(perpetual_contract_eurusd()), "3")]
    #[case::tokenized_asset(InstrumentAny::TokenizedAsset(tokenized_asset_aaplx()), "3.3333")]
    fn test_get_base_quantity(#[case] instrument: InstrumentAny, #[case] expected: &str) {
        let quantity = instrument.get_base_quantity(Quantity::from("10"), Price::from("3"));
        let expected = Quantity::from(expected);

        assert_eq!(quantity.as_decimal(), expected.as_decimal());
        assert_eq!(quantity.precision, expected.precision);
    }

    #[rstest]
    #[case::futures_spread(InstrumentAny::FuturesSpread(futures_spread_es()), true)]
    #[case::option_spread(InstrumentAny::OptionSpread(option_spread()), true)]
    #[case::crypto_futures_spread(
        InstrumentAny::CryptoFuturesSpread(crypto_futures_spread_btc_deribit()),
        true
    )]
    #[case::crypto_option_spread(
        InstrumentAny::CryptoOptionSpread(crypto_option_spread_btc_deribit()),
        true
    )]
    #[case::crypto_future(
        InstrumentAny::CryptoFuture(crypto_future_btcusdt(
            2,
            6,
            crate::types::Price::from("0.01"),
            crate::types::Quantity::from("0.000001"),
        )),
        false
    )]
    #[case::crypto_option(
        InstrumentAny::CryptoOption(crypto_option_btc_deribit(
            3,
            1,
            crate::types::Price::from("0.001"),
            crate::types::Quantity::from("0.1"),
        )),
        false
    )]
    fn test_is_spread(#[case] instrument: InstrumentAny, #[case] expected: bool) {
        assert_eq!(instrument.is_spread(), expected);
    }
}

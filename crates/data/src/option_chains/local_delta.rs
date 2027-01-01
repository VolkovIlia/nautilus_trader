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

//! Subscription-local valuation for trade-referenced MOEX option chains.

use std::collections::{HashMap, HashSet};

use anyhow::Context;
use nautilus_common::{
    cache::Cache, greeks::valid_option_trade_quote, messages::data::SubscribeOptionChain,
};
use nautilus_core::{Params, UnixNanos};
use nautilus_model::{
    data::{
        QuoteTick,
        greeks::{OPTION_PRICING_YEAR, OptionGreekValues, imply_vol_and_greeks_checked},
        option_chain::{OptionChainSlice, OptionGreeks, StrikeRange},
    },
    enums::{ExerciseStyle, GreeksConvention, OptionKind, OptionPremiumStyle, PriceType},
    identifiers::InstrumentId,
    instruments::InstrumentAny,
    types::{Price, fixed::check_float_precision},
};

const RATE: &str = "moex_interest_rate";
const YIELD: &str = "moex_dividend_yield";

#[derive(Debug)]
pub(crate) struct LocalDelta {
    interest: f64,
    dividend: f64,
    target: f64,
    tolerance: f64,
    legs: HashMap<InstrumentId, (Price, UnixNanos)>,
}

impl LocalDelta {
    pub(crate) fn requested(cmd: &SubscribeOptionChain) -> bool {
        cmd.series_id.venue.as_str() == "MOEX"
            && cmd
                .params
                .as_ref()
                .is_some_and(|p| p.contains_key(RATE) || p.contains_key(YIELD))
    }

    pub(crate) fn feed_params(cmd: &SubscribeOptionChain) -> Option<Params> {
        if !Self::requested(cmd) {
            return cmd.params.clone();
        }
        let mut params = cmd.params.as_ref()?.to_shared_map();
        params.shift_remove(RATE);
        params.shift_remove(YIELD);
        params.shift_remove("greeks_convention");
        (!params.is_empty()).then(|| Params::from_shared(params))
    }

    pub(crate) fn resolve(
        cmd: &SubscribeOptionChain,
        cache: &Cache,
        ids: impl Iterator<Item = InstrumentId>,
    ) -> anyhow::Result<Self> {
        let StrikeRange::Delta { target, tolerance } = cmd.strike_range else {
            anyhow::bail!("local valuation requires a delta range");
        };
        StrikeRange::delta(target, tolerance)?;
        anyhow::ensure!(
            cmd.greeks_convention()? == GreeksConvention::BlackScholes,
            "expected Black-Scholes Greeks"
        );
        let params = cmd.params.as_ref().context("missing model rates")?;
        let rate = |key| {
            params
                .get_f64(key)
                .filter(|v| v.is_finite())
                .context("both model rates must be finite numbers")
        };
        let mut legs = HashMap::new();

        for id in ids {
            let Some(InstrumentAny::OptionContract(leg)) = cache.instrument(&id) else {
                anyhow::bail!("expected a listed option");
            };
            anyhow::ensure!(
                leg.exercise_style == Some(ExerciseStyle::European)
                    && leg.premium_style == Some(OptionPremiumStyle::Upfront)
                    && leg.strike_currency == leg.quote_currency
                    && leg.strike_currency == leg.settlement_currency
                    && leg.strike_price.is_positive()
                    && leg.price_increment.is_positive(),
                "unsupported local option pricing terms"
            );
            legs.insert(id, (leg.price_increment, leg.activation_ns));
        }
        anyhow::ensure!(!legs.is_empty(), "missing option series");
        Ok(Self {
            interest: rate(RATE)?,
            dividend: rate(YIELD)?,
            target,
            tolerance,
            legs,
        })
    }

    fn price_leg(
        &self,
        quote: &QuoteTick,
        strike: Price,
        kind: OptionKind,
        spot: Price,
        expiry: UnixNanos,
        now: UnixNanos,
    ) -> Option<OptionGreeks> {
        let &(tick, start) = self.legs.get(&quote.instrument_id)?;
        if now >= expiry || quote.ts_event < start || !valid_option_trade_quote(quote, tick) {
            return None;
        }
        let mid = quote.extract_price(PriceType::Mid).ok()?;

        for price in [spot, strike, mid] {
            check_float_precision(price.precision).ok()?;
        }
        let result = imply_vol_and_greeks_checked(
            spot.as_f64(),
            self.interest,
            self.interest - self.dividend,
            kind == OptionKind::Call,
            strike.as_f64(),
            (expiry - now).as_secs_f64() / OPTION_PRICING_YEAR.as_secs_f64(),
            mid.as_f64(),
            1.0,
            None,
        )
        .ok()?;
        Some(OptionGreeks {
            instrument_id: quote.instrument_id,
            convention: GreeksConvention::BlackScholes,
            greeks: OptionGreekValues {
                delta: result.delta,
                gamma: result.gamma,
                vega: result.vega,
                theta: result.theta,
                rho: result.rho,
            },
            mark_iv: Some(result.vol),
            bid_iv: None,
            ask_iv: None,
            underlying_price: Some(spot.as_f64()),
            open_interest: None,
            ts_event: now,
            ts_init: now,
        })
    }

    // Reprice every fresh candidate at the selected reference, including buffered
    // quotes after a sampling tick. Never fall back to ATM strikes on missing IV.
    pub(super) fn select(&self, slice: &mut OptionChainSlice, spot: Price) {
        let mut selected = HashSet::new();
        let now = slice.ts_init;
        let expiry = slice.series_id.expiration_ns;

        for (kind, legs) in [
            (OptionKind::Call, &mut slice.calls),
            (OptionKind::Put, &mut slice.puts),
        ] {
            legs.retain(|strike, data| {
                let Some(quote) = data.quote.as_ref() else {
                    return false;
                };
                let Some(greeks) = self.price_leg(quote, *strike, kind, spot, expiry, now) else {
                    return false;
                };

                if (greeks.delta.abs() - self.target).abs() <= self.tolerance {
                    selected.insert(*strike);
                }
                data.greeks = Some(greeks);
                true
            });
        }
        slice.calls.retain(|strike, _| selected.contains(strike));
        slice.puts.retain(|strike, _| selected.contains(strike));
        slice.ts_event = now;
    }
}

#[cfg(test)]
mod tests {
    use nautilus_core::UUID4;
    use nautilus_model::{
        data::option_chain::OptionStrikeData,
        identifiers::{OptionSeriesId, Venue},
        types::Quantity,
    };
    use rstest::rstest;
    use serde_json::json;

    use super::*;

    fn series(venue: &str) -> OptionSeriesId {
        OptionSeriesId::new_derived(
            Venue::from(venue),
            "SBER".into(),
            "RUB".into(),
            (OPTION_PRICING_YEAR.as_u64() + 1).into(),
        )
    }

    #[rstest]
    fn local_rates_do_not_change_other_venues_or_reach_wire_feeds() {
        let params = Params::new(
            [
                (RATE.to_string(), json!(0.01)),
                (YIELD.to_string(), json!(0.02)),
                ("depth".to_string(), json!(4)),
            ]
            .into(),
        );

        for venue in ["MOEX", "DERIBIT"] {
            let id = series(venue);
            let cmd = SubscribeOptionChain::new(
                id,
                StrikeRange::delta(0.5, 0.1).unwrap(),
                None,
                UUID4::new(),
                1.into(),
                None,
                Some(id.venue),
                Some(params.clone()),
            )
            .unwrap();
            let wire = LocalDelta::feed_params(&cmd).unwrap();
            assert_eq!(LocalDelta::requested(&cmd), venue == "MOEX");
            assert_eq!(wire.contains_key(RATE), venue != "MOEX");
            assert_eq!(wire.contains_key(YIELD), venue != "MOEX");
            assert_eq!(wire.get_u64("depth"), Some(4));
            assert_eq!(cmd.params.as_ref(), Some(&params));
        }
    }

    #[rstest]
    fn local_delta_reprices_buffered_quotes_and_never_uses_atm_fallback() {
        let id = InstrumentId::from("PUT.MOEX");
        let strike = Price::from("100.00");
        let quote = QuoteTick::new(
            id,
            Price::from("4.90"),
            Price::from("5.10"),
            Quantity::from(1),
            Quantity::from(1),
            1.into(),
            1.into(),
        );
        let model = LocalDelta {
            interest: 0.0,
            dividend: 0.0,
            target: 0.5,
            tolerance: 0.05,
            legs: HashMap::from([(id, (Price::from("0.10"), 1.into()))]),
        };
        let mut slice = OptionChainSlice {
            series_id: series("MOEX"),
            atm_strike: Some(strike),
            calls: std::collections::BTreeMap::new(),
            puts: [(
                strike,
                OptionStrikeData {
                    quote: Some(quote),
                    trade: None,
                    greeks: None,
                },
            )]
            .into(),
            ts_event: 1.into(),
            ts_init: 1.into(),
        };
        model.select(&mut slice, strike);
        let greeks = slice.puts[&strike].greeks.unwrap();
        assert!((greeks.delta + 0.475).abs() < 0.001);
        assert!(greeks.mark_iv.unwrap() > 0.0);
        let mut invalid = slice.clone();
        model.select(&mut invalid, Price::from("80"));
        assert!(invalid.is_empty());
        model.select(&mut slice, Price::from("120"));
        assert!(slice.is_empty());
    }
}

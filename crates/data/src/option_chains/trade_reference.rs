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

//! Historical underlying trades for a verified, fixed catalog of option legs.

use std::collections::HashMap;

use anyhow::Context;
use nautilus_common::cache::Cache;
use nautilus_core::{DurationNanos, UnixNanos};
use nautilus_model::{
    data::TradeTick,
    enums::AssetClass,
    identifiers::{InstrumentId, OptionSeriesId},
    instruments::{Instrument, InstrumentAny},
    types::{Price, Quantity},
};

#[derive(Debug)]
pub(crate) struct TradeReference {
    pub(super) instrument_id: InstrumentId,
    tick: Price,
    start: UnixNanos,
    end: UnixNanos,
    last: Option<UnixNanos>,
}

impl TradeReference {
    pub(crate) fn resolve(
        cache: &Cache,
        series: OptionSeriesId,
        legs: impl Iterator<Item = InstrumentId>,
        sources: &HashMap<InstrumentId, (InstrumentId, u64)>,
    ) -> anyhow::Result<Option<Self>> {
        let legs: Vec<_> = legs.collect();
        let Some(&(instrument_id, _)) = legs.iter().find_map(|id| sources.get(id)) else {
            return Ok(None);
        };
        let asset = cache
            .instrument(&instrument_id)
            .context("missing underlying instrument")?;
        let tick = asset.price_increment();
        anyhow::ensure!(
            instrument_id.venue == series.venue
                && asset.raw_symbol().as_str() == series.underlying.as_str()
                && asset.option_kind().is_none()
                && tick.is_positive(),
            "invalid underlying trade source"
        );
        let mut start = asset.activation_ns().unwrap_or_default();
        let mut end = asset
            .expiration_ns()
            .unwrap_or(series.expiration_ns)
            .min(series.expiration_ns);

        for id in legs {
            let &(source, until) = sources
                .get(&id)
                .context("missing option leg trade source")?;
            let Some(InstrumentAny::OptionContract(leg)) = cache.instrument(&id) else {
                anyhow::bail!("expected an option contract");
            };
            let compatible = match (leg.asset_class, asset) {
                (AssetClass::FX, InstrumentAny::CurrencyPair(_) | InstrumentAny::Commodity(_)) => {
                    asset.cash_asset_currency()?.is_some()
                        && asset.multiplier() == Quantity::from(1)
                }
                _ => leg.asset_class == asset.asset_class(),
            };
            anyhow::ensure!(
                compatible
                    && source == instrument_id
                    && leg.underlying_instrument_id.is_none_or(|v| v == source)
                    && leg.strike_currency == asset.quote_currency(),
                "inconsistent option trade source"
            );
            start = start.max(leg.activation_ns);
            end = end.min(UnixNanos::from(until));
        }
        anyhow::ensure!(start < end, "empty option trading window");
        Ok(Some(Self {
            instrument_id,
            tick,
            start,
            end,
            last: None,
        }))
    }

    pub(super) fn observe(&mut self, trade: &TradeTick, now: UnixNanos) -> bool {
        if trade.instrument_id != self.instrument_id
            || trade.ts_event < self.start
            || trade.ts_event > trade.ts_init
            || trade.ts_init > now
            || self.last.is_some_and(|last| trade.ts_event < last)
            || !self.fresh(trade.ts_event, now)
            || !trade.price.is_positive()
            || trade.price.raw() % self.tick.raw() != 0
        {
            return false;
        }
        self.last = Some(trade.ts_event);
        true
    }

    fn fresh(&self, event: UnixNanos, now: UnixNanos) -> bool {
        event <= now
            && now < self.end
            && now.saturating_duration_since(event) <= DurationNanos::from_secs(30)
    }

    pub(super) fn ready(&self, now: UnixNanos) -> bool {
        self.last.is_some_and(|event| self.fresh(event, now))
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{enums::AggressorSide, identifiers::TradeId, types::Quantity};
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn replay_uses_only_observed_on_grid_trades_until_the_exclusive_cutoff() {
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let mut reference = TradeReference {
            instrument_id: id,
            tick: Price::from("0.01"),
            start: 10.into(),
            end: 60_000_000_000_u64.into(),
            last: None,
        };
        let trade = TradeTick::new(
            id,
            Price::from("270.01"),
            Quantity::from(10),
            AggressorSide::Buy,
            TradeId::new("1"),
            10.into(),
            12.into(),
        );
        assert!(!reference.ready(12.into()));
        assert!(!reference.observe(&trade, 11.into()));
        assert!(!reference.observe(
            &TradeTick {
                ts_event: 9.into(),
                ..trade
            },
            12.into()
        ));
        assert!(!reference.observe(
            &TradeTick {
                ts_event: 13.into(),
                ..trade
            },
            15.into()
        ));
        assert!(!reference.observe(
            &TradeTick {
                price: Price::from("270.005"),
                ..trade
            },
            12.into()
        ));
        assert!(!reference.observe(
            &TradeTick {
                instrument_id: InstrumentId::from("SBER-TQTF.MOEX"),
                ..trade
            },
            12.into()
        ));
        assert!(reference.observe(&trade, 12.into()));
        assert!(reference.ready(30_000_000_010_u64.into()));
        assert!(!reference.ready(30_000_000_011_u64.into()));
        assert!(!reference.observe(&trade, 30_000_000_011_u64.into()));
        let later = TradeTick {
            ts_event: 31_000_000_000_u64.into(),
            ts_init: 31_000_000_001_u64.into(),
            ..trade
        };
        assert!(reference.observe(&later, later.ts_init));
        assert!(!reference.observe(&trade, 20.into()));
        assert!(!reference.ready(reference.end));
        assert!(!reference.observe(&later, reference.end));
    }
}

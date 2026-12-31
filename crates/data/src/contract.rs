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

//! Issue boundaries for MOEX symbols reused across derivative maturities.

use jiff::{civil::Date, tz::TimeZone};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{DataRef, HasTsInit},
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};

#[derive(serde::Deserialize)]
struct Settlement {
    instrument_id: InstrumentId,
    trade_date: String,
}

#[derive(serde::Deserialize)]
struct IndicativeRate {
    base_currency: String,
}

/// Exchange event times and settlement days of a single MOEX derivative issue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContractWindow {
    start: UnixNanos,
    end: UnixNanos,
    trading_end: UnixNanos,
    option: bool,
}

impl ContractWindow {
    /// Returns the issue for a supported MOEX derivative, or None for other markets.
    ///
    /// # Errors
    ///
    /// Returns an error if the lifetime is invalid.
    pub fn from_instrument(instrument: &InstrumentAny) -> anyhow::Result<Option<Self>> {
        let Some(lifetime) = instrument.moex_derivative_lifetime() else {
            return Ok(None);
        };
        let id = instrument.id();
        let start = lifetime.start;
        let end = lifetime.end;
        let option = matches!(instrument, InstrumentAny::OptionContract(_));
        anyhow::ensure!(start < end, "Invalid contract lifetime for {id}");
        let trading_end = instrument
            .moex_trading_window()
            .map_or(end, |window| window.end);
        anyhow::ensure!(start < trading_end, "Invalid trading window for {id}");
        Ok(Some(Self {
            start,
            end,
            trading_end,
            option,
        }))
    }

    pub(crate) fn check_refresh(self, next: Option<Self>, id: InstrumentId) -> anyhow::Result<()> {
        // A provider can correct the trading cutoff. A disjoint lifetime is
        // another issue and must not inherit the active cache and subscriptions.
        anyhow::ensure!(
            next.is_some_and(|other| self.option == other.option
                && self.start < other.end
                && other.start < self.end),
            "Conflicting MOEX derivative issue for {id}"
        );
        Ok(())
    }

    fn includes(self, row: DataRef<'_>) -> anyhow::Result<bool> {
        let time = match row {
            DataRef::Bar(bar) => {
                return Ok(self.start < bar.ts_event
                    && bar.ts_event <= self.trading_end
                    && bar.ts_event <= bar.ts_init);
            }
            DataRef::Quote(q) => q.ts_event,
            DataRef::Trade(t) => t.ts_event,
            DataRef::BookDepth(depth) => depth.ts_event,
            DataRef::BookDelta(delta) => delta.ts_event,
            DataRef::BookDeltas(book) => {
                let inside = self.contains_time(book.ts_event) && book.ts_event <= book.ts_init;
                anyhow::ensure!(
                    book.deltas
                        .iter()
                        .all(|d| d.instrument_id == book.instrument_id
                            && (self.contains_time(d.ts_event) && d.ts_event <= d.ts_init)
                                == inside),
                    "Book event spans contract boundaries for {}",
                    book.instrument_id
                );
                return Ok(inside);
            }
            DataRef::MarkPrice(price) => price.ts_event,
            DataRef::IndexPrice(price) => price.ts_event,
            DataRef::OptionGreeks(greeks) => greeks.ts_event,
            DataRef::FundingRate(rate) => rate.ts_event,
            DataRef::InstrumentStatus(status) => {
                return Ok((self.start..=self.end).contains(&status.ts_event)
                    && status.ts_event <= status.ts_init);
            }
            DataRef::InstrumentClose(close) => {
                return Ok((self.start..=self.end).contains(&close.ts_event)
                    && close.ts_event <= close.ts_init);
            }
            DataRef::Instrument(instrument) => {
                anyhow::ensure!(
                    Self::from_instrument(instrument)? == Some(self),
                    "Contract lifetime changed during replay for {}",
                    instrument.id()
                );
                return Ok(true);
            }
            DataRef::Custom(_) => return Ok(true),
            #[cfg(feature = "defi")]
            DataRef::Defi(_) => return Ok(true),
        };
        Ok(self.contains_time(time) && time <= row.ts_init())
    }

    pub(crate) fn contains_time(self, time: UnixNanos) -> bool {
        (self.start..self.trading_end).contains(&time)
    }

    /// Tests one observation against the definition selected by its instrument ID.
    ///
    /// # Errors
    ///
    /// Returns an error if metadata conflicts, a settlement is malformed or a book event spans issues.
    pub fn accepts(
        row: DataRef<'_>,
        lookup: impl FnOnce(InstrumentId) -> anyhow::Result<Option<Self>>,
    ) -> anyhow::Result<bool> {
        if let DataRef::Custom(custom) = row {
            // A fixing is routed by currency even when no instrument definition exists.
            if custom.data_type.type_name() == "MoexIndicativeRate" {
                let fixing: IndicativeRate = serde_json::from_str(&custom.data.to_json()?)?;
                let base = fixing.base_currency.as_str();
                anyhow::ensure!(
                    base.len() == 3
                        && base != "RUB"
                        && base.bytes().all(|c| c.is_ascii_uppercase())
                        && custom.data_type.identifier() == Some(base),
                    "Inconsistent MOEX fixing currency"
                );
                return Ok(true);
            }
            // Daily observations carry receipt clocks. Read the exchange date
            // from the wire schema without linking the engine to an adapter.
            let option = match custom.data_type.type_name() {
                "MoexFuturesSettlement" => false,
                "MoexOptionSettlement" => true,
                _ => return Ok(true),
            };
            let value: Settlement = serde_json::from_str(&custom.data.to_json()?)?;
            let id = value.instrument_id;
            let day = value.trade_date.parse::<Date>()?;
            anyhow::ensure!(
                custom
                    .data_type
                    .identifier()
                    .is_none_or(|key| key == id.to_string())
                    && value.trade_date == day.to_string(),
                "Inconsistent MOEX settlement"
            );

            if let Some(issue) = lookup(id)? {
                anyhow::ensure!(
                    issue.option == option,
                    "Unexpected settlement type for {id}"
                );
                // Resolve civil dates only for daily reports, never on the tick path.
                let zone = TimeZone::get("Europe/Moscow")?;
                let first = issue.start.to_datetime_utc().to_zoned(zone.clone()).date();
                let last = issue.end.to_datetime_utc().to_zoned(zone).date();
                return Ok((first..=last).contains(&day));
            }
            return Ok(true);
        }

        match lookup(row.instrument_id())? {
            Some(issue) => issue.includes(row),
            None => Ok(true),
        }
    }
}

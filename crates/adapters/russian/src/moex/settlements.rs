//! Native observations of daily exchange publications, without inferred clearing times.

use anyhow::Context;
use jiff::{Timestamp, civil::Date, tz::TimeZone};
use nautilus_core::UnixNanos;
use nautilus_model::{
    custom_data,
    financial::{ExactMoney, PositionTreatment, TermsBook, variation_margin},
    identifiers::InstrumentId,
};
#[cfg(feature = "arrow")]
use nautilus_serialization::arrow_custom_data;
use rust_decimal::Decimal;

use super::{
    IssFuturesHistory, IssOptionHistory, MoexContractSnapshot, MoexFuturesDescription,
    MoexIndicativeRate, daily,
};

/// An RFUD daily observation. Swap amounts are monetary values, not fractional rates.
#[cfg_attr(
    feature = "arrow",
    arrow_custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")
)]
#[custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")]
pub struct MoexFuturesSettlement {
    pub instrument_id: InstrumentId,
    pub trade_date: String,
    #[custom_data_field(serde)]
    pub settle_price: Option<Decimal>,
    #[custom_data_field(serde)]
    pub swap_rate_rub: Option<Decimal>,
    #[custom_data_field(serde)]
    pub swap_rate_curr: Option<Decimal>,
    #[custom_data_field(serde)]
    pub open_position: Option<u64>,
    pub source_sha256: String,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

/// An ROPD daily observation in the original quotation units.
#[cfg_attr(
    feature = "arrow",
    arrow_custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")
)]
#[custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")]
pub struct MoexOptionSettlement {
    pub instrument_id: InstrumentId,
    pub trade_date: String,
    #[custom_data_field(serde)]
    pub settle_price: Option<Decimal>,
    #[custom_data_field(serde)]
    pub theoretical_price: Option<Decimal>,
    #[custom_data_field(serde)]
    pub traded_close: Option<Decimal>,
    #[custom_data_field(serde)]
    pub open_position: Option<u64>,
    pub volume: u64,
    pub num_trades: u64,
    pub source_sha256: String,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

/// Register the derivative observations for native custom data decoding.
pub fn register_moex_settlements() {
    #[cfg(feature = "arrow")]
    {
        nautilus_serialization::ensure_custom_data_registered::<MoexContractSnapshot>();
        nautilus_serialization::ensure_custom_data_registered::<MoexFuturesDescription>();
        nautilus_serialization::ensure_custom_data_registered::<MoexIndicativeRate>();
        nautilus_serialization::ensure_custom_data_registered::<MoexFuturesSettlement>();
        nautilus_serialization::ensure_custom_data_registered::<MoexOptionSettlement>();
    }
    #[cfg(not(feature = "arrow"))]
    {
        let _ = nautilus_model::data::ensure_custom_data_json_registered::<MoexContractSnapshot>();
        let _ =
            nautilus_model::data::ensure_custom_data_json_registered::<MoexFuturesDescription>();
        let _ = nautilus_model::data::ensure_custom_data_json_registered::<MoexIndicativeRate>();
        let _ = nautilus_model::data::ensure_custom_data_json_registered::<MoexFuturesSettlement>();
        let _ = nautilus_model::data::ensure_custom_data_json_registered::<MoexOptionSettlement>();
    }
}

fn validate(
    secid: &str,
    dates: impl Iterator<Item = Date>,
    received: UnixNanos,
    digest: &str,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        digest.len() == 64
            && digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
        "invalid ISS source digest"
    );
    let mut first = None;
    let mut previous = None;

    for date in dates {
        anyhow::ensure!(
            previous.is_none_or(|day| day < date),
            "unordered ISS observations"
        );
        daily::validate(secid, *first.get_or_insert(date), date, received)?;
        previous = Some(date);
    }
    Ok(())
}

macro_rules! daily_variation {
    ($row:ty, $suffix:literal, $treatment:ident) => {
        impl $row {
            fn valuation_price(
                &self,
                effective: UnixNanos,
                as_of: UnixNanos,
            ) -> anyhow::Result<Decimal> {
                let id = self.instrument_id.to_string();
                let secid = id
                    .strip_suffix($suffix)
                    .context("invalid ISS derivative identifier")?;
                let day = Timestamp::from_nanosecond(i128::from(effective.as_u64()))?
                    .to_zoned(TimeZone::get("Europe/Moscow")?)
                    .date();
                anyhow::ensure!(
                    day.to_string() == self.trade_date,
                    "valuation time outside ISS trade date"
                );
                anyhow::ensure!(
                    self.ts_event == self.ts_init
                        && effective <= self.ts_init
                        && self.ts_init <= as_of,
                    "invalid or unavailable ISS receipt"
                );
                validate(
                    secid,
                    std::iter::once(day),
                    self.ts_init,
                    &self.source_sha256,
                )?;
                self.settle_price.context("missing ISS settlement price")
            }

            /// Revalue a constant signed position between two published settlement prices.
            ///
            /// Supply the monetary terms and effective times for each Moscow trade date.
            /// Only terms visible at `as_of` are eligible. This price component excludes
            /// funding, dividends and fees and does not post a clearing event.
            ///
            /// # Errors
            ///
            /// Returns an error if the observations, position treatment, clocks, prices
            /// or terms are inconsistent, missing or unavailable.
            pub fn variation_margin(
                &self,
                previous: &Self,
                book: &TermsBook,
                treatment: PositionTreatment,
                contracts: i64,
                effective: (UnixNanos, UnixNanos),
                as_of: UnixNanos,
            ) -> anyhow::Result<ExactMoney> {
                let PositionTreatment::$treatment(formula) = treatment else {
                    anyhow::bail!("incompatible ISS variation margin treatment");
                };
                anyhow::ensure!(
                    self.instrument_id == previous.instrument_id
                        && previous.trade_date < self.trade_date
                        && effective.0 < effective.1,
                    "expected ordered settlement dates for one instrument"
                );
                let prior = previous.valuation_price(effective.0, as_of)?;
                let current = self.valuation_price(effective.1, as_of)?;
                let old = book.resolve(self.instrument_id, effective.0, as_of)?;
                let new = book.resolve(self.instrument_id, effective.1, as_of)?;
                variation_margin(
                    old.money,
                    new.money,
                    prior,
                    current,
                    Decimal::from(contracts),
                    formula,
                )
            }
        }
    };
}

daily_variation!(MoexFuturesSettlement, "-SPBFUT.MOEX", Futures);
daily_variation!(MoexOptionSettlement, "-SPBOPT.MOEX", MarginedOption);

impl IssFuturesHistory {
    /// Bind an entire page to one visible contract, including archived pages.
    ///
    /// # Errors
    /// Returns an error if the identity, visibility or any trading date conflicts.
    pub fn observations_for(
        &self,
        card: &MoexFuturesDescription,
        as_of: UnixNanos,
    ) -> anyhow::Result<Vec<MoexFuturesSettlement>> {
        let (first, last) = card.trading_dates(as_of)?;
        anyhow::ensure!(
            card.instrument_id.to_string() == format!("{}-SPBFUT.MOEX", self.secid)
                && !self.received_at.is_zero()
                && self.received_at <= as_of
                && self
                    .rows
                    .iter()
                    .all(|row| (first..=last).contains(&row.trade_date)),
            "RFUD history conflicts with contract or observation clock"
        );
        let mut rows = self.observations()?;

        for row in &mut rows {
            row.ts_init = row.ts_init.max(card.ts_init);
            row.ts_event = row.ts_init;
        }
        Ok(rows)
    }

    /// Preserve the source receipt as both observation clocks for every daily row.
    ///
    /// # Errors
    /// Returns an error if the identity, dates, receipt or source digest is invalid.
    pub fn observations(&self) -> anyhow::Result<Vec<MoexFuturesSettlement>> {
        validate(
            &self.secid,
            self.rows.iter().map(|row| row.trade_date),
            self.received_at,
            &self.source_sha256,
        )?;
        let instrument_id = format!("{}-SPBFUT.MOEX", self.secid).parse()?;
        Ok(self
            .rows
            .iter()
            .map(|row| MoexFuturesSettlement {
                instrument_id,
                trade_date: row.trade_date.to_string(),
                settle_price: row.settle_price,
                swap_rate_rub: row.swap_rate_rub,
                swap_rate_curr: row.swap_rate_curr,
                open_position: row.open_position,
                source_sha256: self.source_sha256.clone(),
                ts_event: self.received_at,
                ts_init: self.received_at,
            })
            .collect())
    }
}

impl IssOptionHistory {
    /// Preserve the source receipt as both observation clocks for every daily row.
    ///
    /// # Errors
    /// Returns an error if the identity, dates, receipt or source digest is invalid.
    pub fn observations(&self) -> anyhow::Result<Vec<MoexOptionSettlement>> {
        validate(
            &self.secid,
            self.rows.iter().map(|row| row.trade_date),
            self.received_at,
            &self.source_sha256,
        )?;
        let instrument_id = format!("{}-SPBOPT.MOEX", self.secid).parse()?;
        Ok(self
            .rows
            .iter()
            .map(|row| MoexOptionSettlement {
                instrument_id,
                trade_date: row.trade_date.to_string(),
                settle_price: row.settle_price,
                theoretical_price: row.theoretical_price,
                traded_close: row.traded_close,
                open_position: row.open_position,
                volume: row.volume,
                num_trades: row.num_trades,
                source_sha256: self.source_sha256.clone(),
                ts_event: self.received_at,
                ts_init: self.received_at,
            })
            .collect())
    }
}

#[cfg(all(test, feature = "arrow"))]
mod tests {
    use arrow::datatypes::DataType;
    use nautilus_serialization::arrow::{ArrowSchemaProvider, timestamp_data_type};
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn settlement_schemas_keep_exact_amounts_and_nanosecond_clocks() {
        let futures = MoexFuturesSettlement::get_schema(None);
        let options = MoexOptionSettlement::get_schema(None);

        for (schema, amounts) in [
            (futures, ["settle_price", "swap_rate_rub", "swap_rate_curr"]),
            (
                options,
                ["settle_price", "theoretical_price", "traded_close"],
            ),
        ] {
            for name in amounts {
                assert_eq!(
                    schema.field_with_name(name).unwrap().data_type(),
                    &DataType::Utf8
                );
            }

            for name in ["ts_event", "ts_init"] {
                assert_eq!(
                    schema.field_with_name(name).unwrap().data_type(),
                    &timestamp_data_type()
                );
            }
        }
    }
}

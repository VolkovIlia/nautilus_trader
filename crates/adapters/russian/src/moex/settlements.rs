//! Native observations of daily exchange publications, without inferred clearing times.

use jiff::civil::Date;
use nautilus_core::UnixNanos;
use nautilus_model::{custom_data, identifiers::InstrumentId};
#[cfg(feature = "arrow")]
use nautilus_serialization::arrow_custom_data;
use rust_decimal::Decimal;

use super::{IssFuturesHistory, IssOptionHistory, daily};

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

/// Register the daily observations for native custom data decoding.
pub fn register_moex_settlements() {
    #[cfg(feature = "arrow")]
    {
        nautilus_serialization::ensure_custom_data_registered::<MoexFuturesSettlement>();
        nautilus_serialization::ensure_custom_data_registered::<MoexOptionSettlement>();
    }
    #[cfg(not(feature = "arrow"))]
    {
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

impl IssFuturesHistory {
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

//! Current derivative reference observations from the ISS securities table.

use std::collections::HashSet;

use anyhow::Context;
use jiff::{
    Timestamp,
    civil::{Date, DateTime},
    tz::TimeZone,
};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{custom_data, identifiers::InstrumentId};
use nautilus_network::http::HttpResponse;
#[cfg(feature = "arrow")]
use nautilus_serialization::arrow_custom_data;
use rust_decimal::Decimal;
use serde::Deserialize;
use url::Url;

use super::{BASE, MAX_PAGE_BYTES, MoexIssClient, Table, board::exact_number, digest};
use crate::common::segment;

const FUTURES: &[&str] = &[
    "SECID",
    "BOARDID",
    "MINSTEP",
    "STEPPRICE",
    "LASTTRADEDATE",
    "LASTDELDATE",
    "IMTIME",
    "INITIALMARGIN",
];
const OPTIONS: &[&str] = &[
    "SECID",
    "BOARDID",
    "MINSTEP",
    "STEPPRICE",
    "LASTTRADEDATE",
    "LASTDELDATE",
    "IMTIME",
    "IMNP",
    "IMP",
    "IMBUY",
    "STRIKE",
    "OPTIONTYPE",
    "UNDERLYINGASSET",
];

#[derive(Deserialize)]
struct Response {
    securities: Table,
}

/// An RFUD or ROPD snapshot as observed at receipt. Margin fields retain ISS units.
#[cfg_attr(
    feature = "arrow",
    arrow_custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")
)]
#[custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")]
pub struct MoexContractSnapshot {
    pub instrument_id: InstrumentId,
    pub board: String,
    #[custom_data_field(serde)]
    pub min_step: Decimal,
    #[custom_data_field(serde)]
    pub step_price: Decimal,
    pub last_trade_date: String,
    pub last_delivery_date: String,
    #[custom_data_field(serde)]
    pub im_time: Option<String>,
    #[custom_data_field(serde)]
    pub initial_margin: Option<Decimal>,
    #[custom_data_field(serde)]
    pub imnp: Option<Decimal>,
    #[custom_data_field(serde)]
    pub imp: Option<Decimal>,
    #[custom_data_field(serde)]
    pub imbuy: Option<Decimal>,
    #[custom_data_field(serde)]
    pub strike: Option<Decimal>,
    #[custom_data_field(serde)]
    pub option_type: Option<String>,
    #[custom_data_field(serde)]
    pub underlying_asset: Option<String>,
    pub source_sha256: String,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

fn scope(board: &str) -> anyhow::Result<(&'static str, &'static str, &'static [&'static str])> {
    match board {
        "RFUD" => Ok(("forts", "SPBFUT", FUTURES)),
        "ROPD" => Ok(("options", "SPBOPT", OPTIONS)),
        _ => anyhow::bail!("unsupported ISS derivative board"),
    }
}

impl MoexContractSnapshot {
    /// Decode one projected securities response with its original receipt clock.
    ///
    /// # Errors
    /// Returns an error if the listing, grid, clock or schema is invalid.
    pub fn from_response(
        bytes: &[u8],
        received: UnixNanos,
        board: &str,
        secid: &str,
    ) -> anyhow::Result<Self> {
        segment(secid)?;
        let mut rows = Self::decode(bytes, received, board, Some(secid))?;
        rows.pop().context("missing ISS contract")
    }

    /// Decode an entire RFUD or ROPD securities table in publication order.
    ///
    /// # Errors
    /// Returns an error if the board is empty or contains duplicate or invalid listings.
    pub fn from_board_response(
        bytes: &[u8],
        received: UnixNanos,
        board: &str,
    ) -> anyhow::Result<Vec<Self>> {
        Self::decode(bytes, received, board, None)
    }

    fn decode(
        bytes: &[u8],
        received: UnixNanos,
        board: &str,
        expected: Option<&str>,
    ) -> anyhow::Result<Vec<Self>> {
        let (_, suffix, columns) = scope(board)?;
        anyhow::ensure!(
            !received.is_zero() && bytes.len() <= MAX_PAGE_BYTES,
            "invalid ISS contract evidence"
        );
        let table = serde_json::from_slice::<Response>(bytes)?.securities;
        anyhow::ensure!(
            table.columns == columns
                && !table.data.is_empty()
                && (expected.is_none() || table.data.len() == 1),
            "invalid ISS contract schema or row count"
        );
        let source = digest(bytes);
        let mut ids = HashSet::new();
        let mut snapshots = Vec::with_capacity(table.data.len());

        for row in &table.data {
            anyhow::ensure!(row.len() == columns.len(), "invalid ISS contract row width");
            let secid = row[0].as_str().context("missing ISS contract code")?;
            segment(secid)?;
            anyhow::ensure!(
                expected.is_none_or(|id| id == secid)
                    && row[1].as_str() == Some(board)
                    && ids.insert(secid),
                "duplicate or mismatched ISS contract"
            );
            let id = format!("{secid}-{suffix}.MOEX").parse()?;
            snapshots.push(Self::listing(row, received, board, id, &source)?);
        }
        Ok(snapshots)
    }

    fn listing(
        row: &[serde_json::Value],
        received: UnixNanos,
        board: &str,
        instrument_id: InstrumentId,
        source: &str,
    ) -> anyhow::Result<Self> {
        let field = |i: usize| row[i].as_str().context("missing ISS contract field");
        let min_step = exact_number(&row[2])?;
        let step_price = exact_number(&row[3])?;
        anyhow::ensure!(
            min_step > Decimal::ZERO && step_price > Decimal::ZERO,
            "invalid ISS contract grid"
        );
        let trade = field(4)?.parse::<Date>()?;
        let delivery = field(5)?.parse::<Date>()?;
        anyhow::ensure!(trade <= delivery, "invalid ISS contract dates");
        let im_time = if row[6].is_null() {
            None
        } else {
            let time = field(6)?;
            let stamp = time
                .parse::<DateTime>()?
                .to_zoned(TimeZone::get("Europe/Moscow")?)?
                .timestamp();
            anyhow::ensure!(
                stamp <= Timestamp::from_nanosecond(i128::from(received.as_u64()))?,
                "future ISS margin timestamp"
            );
            Some(time.to_owned())
        };
        let margin = |index: usize| -> anyhow::Result<Option<Decimal>> {
            if row[index].is_null() {
                return Ok(None);
            }
            let value = exact_number(&row[index])?;
            anyhow::ensure!(value >= Decimal::ZERO, "negative ISS margin");
            Ok(Some(value))
        };
        let option = board == "ROPD";
        let (strike, option_type, underlying_asset) = if option {
            let strike = exact_number(&row[10])?;
            let kind = field(11)?;
            let underlying = field(12)?;
            segment(underlying)?;
            anyhow::ensure!(matches!(kind, "C" | "P"), "invalid ISS option type");
            (
                Some(strike),
                Some(kind.to_owned()),
                Some(underlying.to_owned()),
            )
        } else {
            (None, None, None)
        };
        Ok(Self {
            instrument_id,
            board: board.to_owned(),
            min_step,
            step_price,
            last_trade_date: trade.to_string(),
            last_delivery_date: delivery.to_string(),
            im_time,
            initial_margin: if option { None } else { margin(7)? },
            imnp: if option { margin(7)? } else { None },
            imp: if option { margin(8)? } else { None },
            imbuy: if option { margin(9)? } else { None },
            strike,
            option_type,
            underlying_asset,
            source_sha256: source.to_owned(),
            ts_event: received,
            ts_init: received,
        })
    }
}

impl MoexIssClient {
    /// Request the current RFUD or ROPD listing without backdating its terms.
    ///
    /// # Errors
    /// Returns an error if the request fails or the listing cannot be verified.
    pub async fn contract_snapshot(
        &self,
        board: &str,
        secid: &str,
    ) -> anyhow::Result<MoexContractSnapshot> {
        segment(secid)?;
        let (response, received) = self.contract_response(board, Some(secid)).await?;
        MoexContractSnapshot::from_response(&response.body, received, board, secid)
    }

    /// Fetch all current listings in one projected ISS board response.
    ///
    /// # Errors
    /// Returns an error if the request fails or any listing is invalid.
    pub async fn contract_board(&self, board: &str) -> anyhow::Result<Vec<MoexContractSnapshot>> {
        let (response, received) = self.contract_response(board, None).await?;
        let board = board.to_owned();
        tokio::task::spawn_blocking(move || {
            MoexContractSnapshot::from_board_response(&response.body, received, &board)
        })
        .await?
    }

    async fn contract_response(
        &self,
        board: &str,
        secid: Option<&str>,
    ) -> anyhow::Result<(HttpResponse, UnixNanos)> {
        let (market, _, columns) = scope(board)?;
        let path = secid.map_or_else(String::new, |id| format!("/{id}"));
        let mut url = Url::parse(&format!(
            "{BASE}engines/futures/markets/{market}/boards/{board}/securities{path}.json"
        ))?;
        url.query_pairs_mut()
            .append_pair("iss.meta", "off")
            .append_pair("iss.only", "securities")
            .append_pair("securities.columns", &columns.join(","));
        let response = self.get_page(&url).await?;
        Ok((response, get_atomic_clock_realtime().get_time_ns()))
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::{Value, json};

    use super::*;

    fn decode(rows: &Value) -> anyhow::Result<MoexContractSnapshot> {
        let table = json!({"securities":{"columns": FUTURES, "data":rows}});
        MoexContractSnapshot::from_response(
            &serde_json::to_vec(&table)?,
            1_800_000_000_000_000_000_u64.into(),
            "RFUD",
            "USDRUBF",
        )
    }

    #[rstest]
    fn contract_board_rejects_duplicate_and_invalid_members() {
        let row = json!([
            "USDRUBF",
            "RFUD",
            0.01,
            10,
            "2100-01-01",
            "2100-01-01",
            null,
            null
        ]);
        let board = |rows| {
            let bytes =
                serde_json::to_vec(&json!({"securities":{"columns": FUTURES, "data":rows}}))
                    .unwrap();
            MoexContractSnapshot::from_board_response(&bytes, 10.into(), "RFUD")
        };
        let mut other = row.clone();
        other[0] = json!("EURRUBF");
        let snapshots = board(json!([row, other])).unwrap();
        assert_eq!(snapshots.len(), 2);
        assert_eq!(
            snapshots[1].instrument_id.to_string(),
            "EURRUBF-SPBFUT.MOEX"
        );
        assert_eq!(snapshots[0].source_sha256, snapshots[1].source_sha256);
        assert!(board(json!([row, row])).is_err());
        assert!(board(json!([row, []])).is_err());
        assert!(board(json!([])).is_err());
    }

    #[rstest]
    fn contract_requires_one_exact_listing() {
        let row = json!([
            "USDRUBF",
            "RFUD",
            0.01,
            10,
            "2100-01-01",
            "2100-01-01",
            null,
            null
        ]);
        let result = decode(&json!([row])).unwrap();
        assert_eq!(result.initial_margin, None);
        assert_eq!(result.min_step, Decimal::new(1, 2));
        assert_eq!(result.step_price, Decimal::TEN);
        assert!(decode(&json!([])).is_err());
        assert!(decode(&json!([row, row])).is_err());

        for (index, bad) in [
            (0, json!("EURRUBF")),
            (1, json!("ROPD")),
            (2, json!(0)),
            (3, json!(-1)),
            (4, json!("2101-01-01")),
            (5, json!("bad")),
            (6, json!("2100-01-01 10:00:00")),
            (7, json!(-1)),
        ] {
            let mut altered = row.clone();
            altered[index] = bad;
            assert!(decode(&json!([altered])).is_err());
        }
    }
}

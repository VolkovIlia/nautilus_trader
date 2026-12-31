//! Dated RFUD settlements and exchange funding amounts.
use anyhow::Context;
use jiff::{Timestamp, ToSpan, civil::Date, tz::TimeZone};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use super::{BASE, MAX_PAGE_BYTES, MoexIssClient, Table, board::exact_number, digest};
use crate::common::segment;

const COLUMNS: [&str; 7] = [
    "BOARDID",
    "SECID",
    "TRADEDATE",
    "SETTLEPRICE",
    "SWAPRATE",
    "SWAPRATE_CURR",
    "OPENPOSITION",
];

#[derive(Deserialize)]
struct Response {
    history: Table,
    #[serde(rename = "history.cursor")]
    cursor: Table,
}

/// Published RFUD values in exchange units. Swap amounts are not percentage rates.
#[derive(Clone, Debug)]
pub struct FuturesSettlement {
    pub trade_date: Date,
    pub settle_price: Option<Decimal>,
    pub swap_rate_rub: Option<Decimal>,
    pub swap_rate_curr: Option<Decimal>,
    pub open_position: Option<u64>,
}

/// One bounded ISS history response with its receipt clock and source digest.
#[derive(Clone, Debug)]
pub struct IssFuturesHistory {
    pub secid: String,
    pub rows: Vec<FuturesSettlement>,
    pub received_at: UnixNanos,
    pub source_sha256: String,
}

fn validate(secid: &str, from: Date, till: Date, received: UnixNanos) -> anyhow::Result<()> {
    segment(secid)?;
    let today = Timestamp::from_nanosecond(i128::from(received.as_u64()))?
        .to_zoned(TimeZone::get("Europe/Moscow")?)
        .date();
    anyhow::ensure!(
        from.year() >= 2015
            && from <= till
            && till < today
            && till <= from.checked_add(30.days())?,
        "expected up to 31 past Moscow dates from 2015"
    );
    Ok(())
}

fn amount(value: &Value) -> anyhow::Result<Option<Decimal>> {
    (!value.is_null()).then(|| exact_number(value)).transpose()
}

impl IssFuturesHistory {
    /// Decode an entire RFUD page for an inclusive range of past exchange dates.
    ///
    /// # Errors
    /// Returns an error if a page is partial, malformed, out of scope or unordered.
    pub fn from_response(
        bytes: &[u8],
        received_at: UnixNanos,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<Self> {
        validate(secid, from, till, received_at)?;
        anyhow::ensure!(bytes.len() <= MAX_PAGE_BYTES, "oversized RFUD response");
        let Response { history, cursor } = serde_json::from_slice(bytes)?;
        anyhow::ensure!(
            history.columns == COLUMNS
                && cursor.columns == ["INDEX", "TOTAL", "PAGESIZE"]
                && cursor.data.len() == 1
                && cursor.data[0].len() == 3,
            "invalid RFUD schema"
        );
        let page = &cursor.data[0];
        let count = u64::try_from(history.data.len())?;
        anyhow::ensure!(
            page[0].as_u64() == Some(0)
                && page[1].as_u64() == Some(count)
                && page[2]
                    .as_u64()
                    .is_some_and(|size| size > 0 && size >= count),
            "incomplete RFUD page"
        );
        let mut rows = Vec::new();
        let mut previous = None;

        for row in history.data {
            anyhow::ensure!(
                row.len() == COLUMNS.len() && row[0] == "RFUD" && row[1] == secid,
                "unexpected RFUD listing"
            );
            let text = row[2].as_str().context("missing RFUD date")?;
            let trade_date = text.parse::<Date>()?;
            anyhow::ensure!(
                trade_date.to_string() == text
                    && (from..=till).contains(&trade_date)
                    && previous.is_none_or(|date| date < trade_date),
                "unexpected RFUD date"
            );
            previous = Some(trade_date);
            rows.push(FuturesSettlement {
                trade_date,
                settle_price: amount(&row[3])?,
                swap_rate_rub: amount(&row[4])?,
                swap_rate_curr: amount(&row[5])?,
                open_position: (!row[6].is_null())
                    .then(|| row[6].as_u64().context("invalid open interest"))
                    .transpose()?,
            });
        }
        Ok(Self {
            secid: secid.to_owned(),
            rows,
            received_at,
            source_sha256: digest(bytes),
        })
    }
}

impl MoexIssClient {
    /// Retrieve up to 31 past Moscow dates of RFUD settlements, inclusive.
    ///
    /// # Errors
    /// Returns an error if the range, transport or response cannot be validated.
    pub async fn futures_history(
        &self,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<IssFuturesHistory> {
        validate(secid, from, till, get_atomic_clock_realtime().get_time_ns())?;
        let mut url = Url::parse(&format!(
            "{BASE}history/engines/futures/markets/forts/boards/RFUD/securities/{secid}.json"
        ))?;
        url.query_pairs_mut()
            .append_pair("from", &from.to_string())
            .append_pair("till", &till.to_string())
            .append_pair("iss.meta", "off")
            .append_pair("history.columns", &COLUMNS.join(","));
        let response = self.get_page(&url).await?;
        IssFuturesHistory::from_response(
            &response.body,
            get_atomic_clock_realtime().get_time_ns(),
            secid,
            from,
            till,
        )
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::json;

    use super::*;

    fn page() -> Value {
        json!({
            "history": {"columns": COLUMNS, "data": [
                ["RFUD","USDRUBF","2026-12-28",81.97,-0.12285,0,982_728],
                ["RFUD","USDRUBF","2026-12-29",null,null,null,null]
            ]},
            "history.cursor": {"columns":["INDEX","TOTAL","PAGESIZE"],"data":[[0,2,100]]}
        })
    }

    fn decode(value: &Value) -> anyhow::Result<IssFuturesHistory> {
        IssFuturesHistory::from_response(
            &serde_json::to_vec(value)?,
            UnixNanos::from(1_800_000_000_000_000_000_u64),
            "USDRUBF",
            "2026-12-28".parse()?,
            "2026-12-29".parse()?,
        )
    }

    #[rstest]
    fn distinguishes_missing_zero_and_signed_amounts() {
        let history = decode(&page()).unwrap();
        assert_eq!(history.rows[0].swap_rate_rub, Some(Decimal::new(-12285, 5)));
        assert_eq!(history.rows[0].swap_rate_curr, Some(Decimal::ZERO));
        assert_eq!(history.rows[0].open_position, Some(982_728));
        assert_eq!(history.rows[1].swap_rate_rub, None);
        assert_eq!(history.rows[1].open_position, None);
    }

    #[rstest]
    #[case("/history/data/1/0",json!("TQBR"))]
    #[case("/history/data/1/1",json!("SBERF"))]
    #[case("/history/data/1/2",json!("2026-12-28"))]
    #[case("/history/data/1/2",json!("2026-12-30"))]
    #[case("/history/data/1/4",json!("0.00"))]
    #[case("/history/data/1/6",json!(-1))]
    #[case("/history/columns/4",json!("SWAPRATE_CURR"))]
    #[case("/history.cursor/data/0/0",json!(1))]
    #[case("/history.cursor/data/0/1",json!(3))]
    fn rejects_inconsistent_response(#[case] path: &str, #[case] value: Value) {
        let mut data = page();
        *data.pointer_mut(path).unwrap() = value;
        assert!(decode(&data).is_err());
    }
}

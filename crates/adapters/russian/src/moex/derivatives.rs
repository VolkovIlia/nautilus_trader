//! Dated RFUD and ROPD settlements with exchange funding and trading activity.
use anyhow::Context;
use jiff::{Timestamp, ToSpan, civil::Date, tz::TimeZone};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_network::http::HttpResponse;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use super::{
    BASE, MAX_PAGE_BYTES, MoexIssClient, Table, archive_field, archive_put, archive_take,
    board::exact_number, digest,
};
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

const OPTION_COLUMNS: [&str; 9] = [
    "BOARDID",
    "SECID",
    "TRADEDATE",
    "SETTLEPRICE",
    "THEOR_PRICE",
    "OPENPOSITION",
    "CLOSE",
    "VOLUME",
    "NUMTRADES",
];

struct DailyBoard {
    market: &'static str,
    board: &'static str,
    columns: &'static [&'static str],
}

const FUTURES: DailyBoard = DailyBoard {
    market: "forts",
    board: "RFUD",
    columns: &COLUMNS,
};
const OPTIONS: DailyBoard = DailyBoard {
    market: "options",
    board: "ROPD",
    columns: &OPTION_COLUMNS,
};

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

/// Daily ROPD option observations in the exchange's quotation units.
#[derive(Clone, Debug)]
pub struct OptionSettlement {
    pub trade_date: Date,
    pub settle_price: Option<Decimal>,
    pub theoretical_price: Option<Decimal>,
    pub open_position: Option<u64>,
    pub traded_close: Option<Decimal>,
    pub volume: u64,
    pub num_trades: u64,
}

/// One complete ROPD page for an exchange security and inclusive date range.
#[derive(Clone, Debug)]
pub struct IssOptionHistory {
    pub secid: String,
    pub rows: Vec<OptionSettlement>,
    pub received_at: UnixNanos,
    pub source_sha256: String,
}

fn interest(value: &Value) -> anyhow::Result<Option<u64>> {
    (!value.is_null())
        .then(|| value.as_u64().context("invalid open interest"))
        .transpose()
}

impl DailyBoard {
    fn decode<T>(
        &self,
        bytes: &[u8],
        received_at: UnixNanos,
        secid: &str,
        from: Date,
        till: Date,
        parse: impl Fn(Date, &[Value]) -> anyhow::Result<T>,
    ) -> anyhow::Result<Vec<T>> {
        validate(secid, from, till, received_at)?;
        anyhow::ensure!(
            bytes.len() <= MAX_PAGE_BYTES,
            "oversized derivative response"
        );
        let Response { history, cursor } = serde_json::from_slice(bytes)?;
        anyhow::ensure!(
            history.columns == self.columns
                && cursor.columns == ["INDEX", "TOTAL", "PAGESIZE"]
                && cursor.data.len() == 1
                && cursor.data[0].len() == 3,
            "invalid derivative schema"
        );
        let page = &cursor.data[0];
        let count = u64::try_from(history.data.len())?;
        anyhow::ensure!(
            page[0].as_u64() == Some(0)
                && page[1].as_u64() == Some(count)
                && page[2]
                    .as_u64()
                    .is_some_and(|size| size > 0 && size >= count),
            "incomplete derivative page"
        );
        let mut rows = Vec::new();
        let mut previous = None;

        for row in history.data {
            anyhow::ensure!(
                row.len() == self.columns.len() && row[0] == self.board && row[1] == secid,
                "unexpected derivative listing"
            );
            let text = row[2].as_str().context("missing derivative date")?;
            let trade_date = text.parse::<Date>()?;
            anyhow::ensure!(
                trade_date.to_string() == text
                    && (from..=till).contains(&trade_date)
                    && previous.is_none_or(|date| date < trade_date),
                "unexpected derivative date"
            );
            previous = Some(trade_date);
            rows.push(parse(trade_date, &row)?);
        }
        Ok(rows)
    }

    fn archive(
        &self,
        body: &[u8],
        received: UnixNanos,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        let mut bytes = b"ISSDAY01".to_vec();
        archive_put(
            &mut bytes,
            &serde_json::to_vec(&(self.board, secid, from.to_string(), till.to_string()))?,
        )?;
        bytes.extend_from_slice(&received.as_u64().to_le_bytes());
        archive_put(&mut bytes, body)?;
        Ok((digest(&bytes), bytes))
    }

    fn unpack<'a>(
        &self,
        bytes: &'a [u8],
        expected: &str,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<(&'a [u8], UnixNanos)> {
        anyhow::ensure!(
            bytes.len() <= MAX_PAGE_BYTES + 512 && digest(bytes) == expected,
            "ISS settlement archive digest mismatch"
        );
        segment(secid)?;
        let mut rest = bytes;
        anyhow::ensure!(
            archive_take(&mut rest, 8)? == b"ISSDAY01"
                && archive_field(&mut rest, 256)?
                    == serde_json::to_vec(&(
                        self.board,
                        secid,
                        from.to_string(),
                        till.to_string()
                    ))?,
            "ISS settlement archive request mismatch"
        );
        let received = UnixNanos::from(u64::from_le_bytes(archive_take(&mut rest, 8)?.try_into()?));
        let body = archive_field(&mut rest, MAX_PAGE_BYTES)?;
        anyhow::ensure!(rest.is_empty(), "trailing settlement archive data");
        Ok((body, received))
    }

    async fn fetch(
        &self,
        client: &MoexIssClient,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<HttpResponse> {
        validate(secid, from, till, get_atomic_clock_realtime().get_time_ns())?;
        let mut url = Url::parse(&format!(
            "{BASE}history/engines/futures/markets/{}/boards/{}/securities/{secid}.json",
            self.market, self.board
        ))?;
        url.query_pairs_mut()
            .append_pair("from", &from.to_string())
            .append_pair("till", &till.to_string())
            .append_pair("iss.meta", "off")
            .append_pair("history.columns", &self.columns.join(","));
        client.get_page(&url).await
    }
}

impl IssFuturesHistory {
    /// Verify an RFUD archive against a separately retained digest and inclusive request.
    ///
    /// # Errors
    /// Returns an error if the request changed or the archive or page is invalid.
    pub fn from_archive(
        bytes: &[u8],
        expected: &str,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<Self> {
        let (body, received) = FUTURES.unpack(bytes, expected, secid, from, till)?;
        Self::from_response(body, received, secid, from, till)
    }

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
        let rows = FUTURES.decode(bytes, received_at, secid, from, till, |trade_date, row| {
            Ok(FuturesSettlement {
                trade_date,
                settle_price: amount(&row[3])?,
                swap_rate_rub: amount(&row[4])?,
                swap_rate_curr: amount(&row[5])?,
                open_position: interest(&row[6])?,
            })
        })?;
        Ok(Self {
            secid: secid.to_owned(),
            rows,
            received_at,
            source_sha256: digest(bytes),
        })
    }
}

impl IssOptionHistory {
    /// Verify an ROPD archive against a separately retained digest and inclusive request.
    ///
    /// # Errors
    /// Returns an error if the request changed or the archive or page is invalid.
    pub fn from_archive(
        bytes: &[u8],
        expected: &str,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<Self> {
        let (body, received) = OPTIONS.unpack(bytes, expected, secid, from, till)?;
        Self::from_response(body, received, secid, from, till)
    }

    /// Decode an entire ROPD page for an inclusive range of past exchange dates.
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
        let rows = OPTIONS.decode(bytes, received_at, secid, from, till, |trade_date, row| {
            let volume = row[7].as_u64().context("invalid ROPD volume")?;
            let num_trades = row[8].as_u64().context("invalid ROPD trade count")?;
            let close = amount(&row[6])?;
            anyhow::ensure!(
                num_trades <= volume && (num_trades == 0) == (volume == 0),
                "inconsistent ROPD activity"
            );
            let traded_close = if num_trades == 0 {
                // ISS uses a zero placeholder on days without trades.
                None
            } else {
                anyhow::ensure!(
                    close.is_some_and(|price| price > Decimal::ZERO),
                    "missing ROPD trade price"
                );
                close
            };
            Ok(OptionSettlement {
                trade_date,
                settle_price: amount(&row[3])?,
                theoretical_price: amount(&row[4])?,
                open_position: interest(&row[5])?,
                traded_close,
                volume,
                num_trades,
            })
        })?;
        Ok(Self {
            secid: secid.to_owned(),
            rows,
            received_at,
            source_sha256: digest(bytes),
        })
    }
}

impl MoexIssClient {
    /// Download and validate one RFUD page, retaining the request, receipt clock and original bytes.
    /// Keep the returned SHA-256 digest independently of the archive.
    ///
    /// # Errors
    /// Returns an error if the range, transport or response cannot be validated.
    pub async fn futures_archive(
        &self,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        let response = FUTURES.fetch(self, secid, from, till).await?;
        let received = get_atomic_clock_realtime().get_time_ns();
        IssFuturesHistory::from_response(&response.body, received, secid, from, till)?;
        FUTURES.archive(&response.body, received, secid, from, till)
    }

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
        let response = FUTURES.fetch(self, secid, from, till).await?;
        IssFuturesHistory::from_response(
            &response.body,
            get_atomic_clock_realtime().get_time_ns(),
            secid,
            from,
            till,
        )
    }

    /// Download and validate one ROPD page, retaining the request, receipt clock and original bytes.
    /// Keep the returned SHA-256 digest independently of the archive.
    ///
    /// # Errors
    /// Returns an error if the range, transport or response cannot be validated.
    pub async fn option_archive(
        &self,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        let response = OPTIONS.fetch(self, secid, from, till).await?;
        let received = get_atomic_clock_realtime().get_time_ns();
        IssOptionHistory::from_response(&response.body, received, secid, from, till)?;
        OPTIONS.archive(&response.body, received, secid, from, till)
    }

    /// Retrieve up to 31 past Moscow dates of ROPD settlements, inclusive.
    ///
    /// # Errors
    /// Returns an error if the range, transport or response cannot be validated.
    pub async fn option_history(
        &self,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<IssOptionHistory> {
        let response = OPTIONS.fetch(self, secid, from, till).await?;
        IssOptionHistory::from_response(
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

    #[rstest]
    fn settlement_archives_bind_request_and_receipt() {
        let received = UnixNanos::from(1_800_000_000_000_000_000_u64);
        let start = "2026-12-28".parse().unwrap();
        let end = "2026-12-30".parse().unwrap();
        let body = serde_json::to_vec(&page()).unwrap();
        let (hash, mut bytes) = FUTURES
            .archive(&body, received, "USDRUBF", start, end)
            .unwrap();
        let read = |b: &[u8], d: &str| IssFuturesHistory::from_archive(b, d, "USDRUBF", start, end);
        let restored = read(&bytes, &hash).unwrap();
        assert_eq!(restored.received_at, received);
        assert_eq!(restored.source_sha256, digest(&body));
        assert_eq!(
            restored.rows[0].swap_rate_rub,
            Some(Decimal::new(-12285, 5))
        );
        assert!(
            IssFuturesHistory::from_archive(
                &bytes,
                &hash,
                "USDRUBF",
                start,
                "2026-12-29".parse().unwrap()
            )
            .is_err()
        );
        assert!(IssFuturesHistory::from_archive(&bytes, &hash, "EURRUBF", start, end).is_err());
        assert!(IssOptionHistory::from_archive(&bytes, &hash, "USDRUBF", start, end).is_err());
        bytes.push(0);
        assert!(read(&bytes, &hash).is_err());
        assert!(read(&bytes, &digest(&bytes)).is_err());
        bytes.truncate(bytes.len() - 2);
        assert!(read(&bytes, &digest(&bytes)).is_err());
        let option = serde_json::to_vec(&option_page()).unwrap();
        let (hash, bytes) = OPTIONS
            .archive(&option, received, "SR280CA7", start, end)
            .unwrap();
        let restored =
            IssOptionHistory::from_archive(&bytes, &hash, "SR280CA7", start, end).unwrap();
        assert_eq!(restored.received_at, received);
        assert_eq!(restored.rows[0].traded_close, None);
        assert_eq!(restored.source_sha256, digest(&option));
    }

    fn option_page() -> Value {
        json!({
            "history": {"columns": OPTION_COLUMNS, "data": [
                ["ROPD","SR280CA7","2026-12-29",3.41,3.54,10,0,0,0],
                ["ROPD","SR280CA7","2026-12-30",3.56,4.0,95_844,2.87,2956,15]
            ]},
            "history.cursor": {"columns":["INDEX","TOTAL","PAGESIZE"],"data":[[0,2,100]]}
        })
    }

    fn options(value: &Value) -> anyhow::Result<IssOptionHistory> {
        IssOptionHistory::from_response(
            &serde_json::to_vec(value)?,
            UnixNanos::from(1_800_000_000_000_000_000_u64),
            "SR280CA7",
            "2026-12-29".parse()?,
            "2026-12-30".parse()?,
        )
    }

    #[rstest]
    fn separates_marks_and_trade_prices() {
        let history = options(&option_page()).unwrap();
        assert_eq!(history.rows[0].traded_close, None);
        assert_eq!(
            history.rows[0].theoretical_price,
            Some(Decimal::new(354, 2))
        );
        assert_eq!(history.rows[1].settle_price, Some(Decimal::new(356, 2)));
        assert_eq!(history.rows[1].traded_close, Some(Decimal::new(287, 2)));
    }

    #[rstest]
    #[case(0, json!("RFUD"))]
    #[case(6, json!(0))]
    #[case(6, json!(null))]
    #[case(7, json!(-1))]
    #[case(7, json!(1))]
    #[case(8, json!(0))]
    fn rejects_invalid_option_activity(#[case] index: usize, #[case] value: Value) {
        let mut data = option_page();
        data["history"]["data"][1][index] = value;
        assert!(options(&data).is_err());
    }
}

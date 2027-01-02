//! Dated RFUD and ROPD settlements with exchange funding and trading activity.
use anyhow::Context;
use jiff::civil::Date;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use rust_decimal::Decimal;
use serde_json::Value;

use super::{
    MoexIssClient,
    board::exact_number,
    daily::{self, DailyBoard},
    digest,
};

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

const FUTURES: DailyBoard = DailyBoard {
    engine: "futures",
    market: "forts",
    board: "RFUD",
    columns: &COLUMNS,
};
const OPTIONS: DailyBoard = DailyBoard {
    engine: "futures",
    market: "options",
    board: "ROPD",
    columns: &OPTION_COLUMNS,
};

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

// A same-day observation must never be accepted as a completed daily archive.
const OBSERVATION: &str = "RFUD-OBSERVATION";

impl FuturesSettlement {
    fn parse(trade_date: Date, row: &[Value]) -> anyhow::Result<Self> {
        Ok(Self {
            trade_date,
            settle_price: amount(&row[3])?,
            swap_rate_rub: amount(&row[4])?,
            swap_rate_curr: amount(&row[5])?,
            open_position: interest(&row[6])?,
        })
    }

    /// Restore a provisional RFUD observation and its Moscow-day receipt clock.
    /// The issuer of a final fixing must independently confirm both amounts.
    ///
    /// # Errors
    /// Returns an error if scope, digest, listing, date or payload validation fails.
    pub fn from_observation_archive(
        bytes: &[u8],
        expected: &str,
        secid: &str,
        day: Date,
    ) -> anyhow::Result<(UnixNanos, Option<Self>)> {
        let (body, received) = daily::unpack(OBSERVATION, bytes, expected, secid, day, day)?;
        let row = FUTURES.decode_observation(body, received, secid, day, Self::parse)?;
        Ok((received, row))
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
        let rows = FUTURES.decode(
            bytes,
            received_at,
            secid,
            from,
            till,
            FuturesSettlement::parse,
        )?;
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

#[cfg(unix)]
fn daily_key(security: &super::Security, from: Date, till: Date) -> anyhow::Result<String> {
    security.validate()?;
    let board = match security.board.as_str() {
        "RFUD" => &FUTURES,
        "ROPD" => &OPTIONS,
        _ => anyhow::bail!("unsupported ISS derivatives board"),
    };
    anyhow::ensure!(
        security.engine == board.engine && security.market == board.market,
        "inconsistent ISS derivative market"
    );
    crate::history_cache::HistoryCache::key(
        "moex-iss-day-v1",
        &(
            &security.engine,
            &security.market,
            &security.board,
            &security.secid,
            from.to_string(),
            till.to_string(),
        ),
    )
}

impl MoexIssClient {
    /// Index an existing ISS daily archive for offline settlement requests.
    ///
    /// The caller supplies the original inclusive dates and separately retained
    /// archive digest. Repeating the same import verifies the stored observation.
    ///
    /// # Errors
    ///
    /// Returns an error if the archive, request or receipt is invalid, storage
    /// fails or the cache has pinned a different observation.
    #[cfg(unix)]
    pub fn publish_derivative_archive(
        cache: &crate::history_cache::HistoryCache,
        security: &super::Security,
        from: Date,
        till: Date,
        archive: &[u8],
        expected: &str,
    ) -> anyhow::Result<String> {
        let key = daily_key(security, from, till)?;
        let secid = &security.secid;
        let received = match security.board.as_str() {
            "RFUD" => {
                IssFuturesHistory::from_archive(archive, expected, secid, from, till)?.received_at
            }
            "ROPD" => {
                IssOptionHistory::from_archive(archive, expected, secid, from, till)?.received_at
            }
            _ => anyhow::bail!("unsupported ISS derivatives board"),
        };
        daily::publish(cache, &key, archive, expected, received)
    }

    #[cfg(unix)]
    pub(crate) async fn cached_derivative_archive(
        &self,
        cache: &crate::history_cache::HistoryCache,
        security: &super::Security,
        from: Date,
        till: Date,
        offline: bool,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        let key = daily_key(security, from, till)?;
        daily::resolve(cache, key, async {
            anyhow::ensure!(!offline, "offline ISS daily cache miss");

            match security.board.as_str() {
                "RFUD" => self.futures_archive(&security.secid, from, till).await,
                "ROPD" => self.option_archive(&security.secid, from, till).await,
                _ => anyhow::bail!("unsupported ISS derivatives board"),
            }
        })
        .await
    }

    /// Capture today's provisional RFUD page without treating it as final history.
    ///
    /// # Errors
    /// Returns an error if the Moscow date changes during retrieval or the page is invalid.
    pub async fn futures_observation_archive(
        &self,
        secid: &str,
        day: Date,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        let response = FUTURES.fetch_observation(self, secid, day).await?;
        let received = get_atomic_clock_realtime().get_time_ns();
        FUTURES.decode_observation(
            &response.body,
            received,
            secid,
            day,
            FuturesSettlement::parse,
        )?;
        daily::archive(OBSERVATION, &response.body, received, secid, day, day)
    }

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
    use nautilus_model::financial::{PositionTreatment, TermsBook, VariationFormula};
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
    fn variation_requires_both_published_prices() {
        let history = decode(&page()).unwrap();
        let data = history.observations().unwrap();
        let error = data[1]
            .variation_margin(
                &data[0],
                &TermsBook::new(Vec::new()).unwrap(),
                PositionTreatment::Futures(VariationFormula::DifferenceOfMonetaryValues),
                1,
                (
                    UnixNanos::from(1_798_473_600_000_000_000_u64),
                    UnixNanos::from(1_798_560_000_000_000_000_u64),
                ),
                history.received_at,
            )
            .unwrap_err();
        assert_eq!(error.to_string(), "missing ISS settlement price");
    }

    #[rstest]
    fn observations_retain_source_clock_and_signed_amounts() {
        let mut history = decode(&page()).unwrap();
        let data = history.observations().unwrap();
        assert_eq!(data.len(), 2);
        assert_eq!(data[0].instrument_id.to_string(), "USDRUBF-SPBFUT.MOEX");
        assert_eq!(data[0].trade_date, "2026-12-28");
        assert_eq!(data[0].source_sha256, history.source_sha256);
        assert_eq!(data[0].ts_event, history.received_at);
        assert_eq!(data[1].ts_init, history.received_at);
        assert_eq!(data[0].swap_rate_rub, Some(Decimal::new(-12285, 5)));
        assert_eq!(data[0].swap_rate_curr, Some(Decimal::ZERO));
        assert_eq!(data[1].swap_rate_rub, None);
        history.rows.reverse();
        assert!(history.observations().is_err());
        history.rows.reverse();
        history.source_sha256.clear();
        assert!(history.observations().is_err());
    }

    #[rstest]
    fn option_observations_distinguish_theoretical_and_traded_prices() {
        let mut history = options(&option_page()).unwrap();
        let data = history.observations().unwrap();
        assert_eq!(data[0].instrument_id.to_string(), "SR280CA7-SPBOPT.MOEX");
        assert_eq!(data[0].traded_close, None);
        assert_eq!(data[0].theoretical_price, Some(Decimal::new(354, 2)));
        assert_eq!(data[1].traded_close, Some(Decimal::new(287, 2)));
        assert_eq!(data[1].ts_init, history.received_at);
        history.received_at = 1.into();
        assert!(history.observations().is_err());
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
    fn same_day_observation_cannot_replace_history() {
        let mut data = page();
        data["history"]["data"].as_array_mut().unwrap().pop();
        data["history.cursor"]["data"][0][1] = json!(1);
        let body = serde_json::to_vec(&data).unwrap();
        let day = "2026-12-28".parse().unwrap();
        let secid = "USDRUBF";
        let stamp = |s: &str| {
            UnixNanos::from(
                u64::try_from(s.parse::<jiff::Timestamp>().unwrap().as_nanosecond()).unwrap(),
            )
        };
        let received = stamp("2026-12-27T21:00:00Z");
        let archive = |at| daily::archive(OBSERVATION, &body, at, secid, day, day).unwrap();
        let (hash, bytes) = archive(received);
        let (at, row) =
            FuturesSettlement::from_observation_archive(&bytes, &hash, secid, day).unwrap();
        assert_eq!(at, received);
        assert_eq!(row.unwrap().swap_rate_rub, Some(Decimal::new(-12285, 5)));
        assert!(IssFuturesHistory::from_archive(&bytes, &hash, secid, day, day).is_err());
        assert!(IssFuturesHistory::from_response(&body, received, secid, day, day).is_err());
        assert!(
            FuturesSettlement::from_observation_archive(&bytes, &hash, "EURRUBF", day).is_err()
        );

        for at in [stamp("2026-12-27T20:59:59Z"), stamp("2026-12-28T21:00:00Z")] {
            let (digest, bad) = archive(at);
            assert!(
                FuturesSettlement::from_observation_archive(&bad, &digest, secid, day).is_err()
            );
        }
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

    #[cfg(unix)]
    #[tokio::test]
    async fn daily_cache_preserves_receipt_and_rejects_misses_and_corruption() {
        use crate::{
            history_cache::HistoryCache,
            moex::{ArchiveFormat, Security},
        };

        let directory = tempfile::tempdir().unwrap();
        let cache = HistoryCache::new(directory.path().to_owned()).unwrap();
        let received = UnixNanos::from(1_800_000_000_000_000_000_u64);
        let from = "2026-12-28".parse().unwrap();
        let till = "2026-12-30".parse().unwrap();
        let security = Security {
            engine: "futures".to_owned(),
            market: "forts".to_owned(),
            board: "RFUD".to_owned(),
            secid: "USDRUBF".to_owned(),
        };
        let client = MoexIssClient::new(1).unwrap();
        let load = |end| client.cached_derivative_archive(&cache, &security, from, end, true);
        let key = daily_key(&security, from, till).unwrap();
        let (hash, bytes) = FUTURES
            .archive(
                &serde_json::to_vec(&page()).unwrap(),
                received,
                &security.secid,
                from,
                till,
            )
            .unwrap();
        assert!(load(till).await.is_err());
        assert_eq!(directory.path().read_dir().unwrap().count(), 0);

        for _ in 0..2 {
            ArchiveFormat::DAILY
                .persist(directory.path(), &hash, &bytes)
                .unwrap();
        }

        cache.publish(&key, &hash).unwrap();
        let (winner, original) = load(till).await.unwrap();
        assert_eq!(winner, hash);
        let restored =
            IssFuturesHistory::from_archive(&original, &winner, &security.secid, from, till)
                .unwrap();
        assert_eq!(restored.received_at, received);
        assert!(load(from).await.is_err());
        assert!(
            ArchiveFormat::CANDLES
                .read(directory.path(), &hash)
                .is_err()
        );
        std::fs::write(directory.path().join(format!("{hash}.issday")), b"damaged").unwrap();
        assert!(load(till).await.is_err());
        assert!(
            ArchiveFormat::DAILY
                .persist(directory.path(), &hash, &bytes)
                .is_err()
        );
    }

    #[cfg(unix)]
    #[rstest]
    fn importing_a_daily_archive_requires_complete_and_intact_evidence() {
        use crate::{history_cache::HistoryCache, moex::Security};

        let directory = tempfile::tempdir().unwrap();
        let cache = HistoryCache::new(directory.path().to_owned()).unwrap();
        let security = Security {
            engine: "futures".to_owned(),
            market: "forts".to_owned(),
            board: "RFUD".to_owned(),
            secid: "USDRUBF".to_owned(),
        };
        let from = "2024-12-10".parse().unwrap();
        let received = UnixNanos::from(1_740_000_000_000_000_001_u64);
        let archive = |count| {
            let body = json!({
                "history": {"columns": COLUMNS, "data": []},
                "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0,count,100]]}
            });
            FUTURES
                .archive(
                    &serde_json::to_vec(&body).unwrap(),
                    received,
                    &security.secid,
                    from,
                    from,
                )
                .unwrap()
        };
        let publish = |(hash, bytes): &(String, Vec<u8>)| {
            MoexIssClient::publish_derivative_archive(&cache, &security, from, from, bytes, hash)
        };
        assert!(publish(&archive(1)).is_err());
        assert_eq!(directory.path().read_dir().unwrap().count(), 0);

        let page = archive(0);
        assert_eq!(publish(&page).unwrap(), page.0);
        let path = directory.path().join(format!("{}.issday", page.0));
        std::fs::write(&path, b"broken").unwrap();
        assert!(publish(&page).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"broken");
        std::fs::remove_file(&path).unwrap();
        assert!(publish(&page).is_err());
        assert!(!path.exists());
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

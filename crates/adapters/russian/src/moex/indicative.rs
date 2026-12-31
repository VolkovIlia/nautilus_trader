//! Dated MOEX indicative currency fixings for derivatives.

use anyhow::Context;
use jiff::{
    Timestamp, ToSpan,
    civil::{Date, DateTime, Time},
    tz::TimeZone,
};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::custom_data;
use nautilus_network::http::HttpResponse;
#[cfg(feature = "arrow")]
use nautilus_serialization::arrow_custom_data;
use rust_decimal::Decimal;
use serde::Deserialize;
use url::Url;

use super::{BASE, MAX_PAGE_BYTES, MoexIssClient, Table, board::exact_number, daily, digest};

const ARCHIVE_SCOPE: &str = "indicativerates-RUB";
const COLUMNS: [&str; 5] = ["tradedate", "tradetime", "secid", "rate", "clearing"];

#[derive(Deserialize)]
struct Response {
    securities: Table,
    #[serde(rename = "securities.cursor")]
    cursor: Table,
}

/// One published currency rate against RUB. The two clocks record availability.
#[cfg_attr(
    feature = "arrow",
    arrow_custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")
)]
#[custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")]
pub struct MoexIndicativeRate {
    pub base_currency: String,
    pub trade_date: String,
    pub trade_time: String,
    pub clearing: String,
    #[custom_data_field(serde)]
    pub rate: Decimal,
    pub source_sha256: String,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

pub(super) fn validate_base(base: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        base.len() == 3 && base.bytes().all(|c| c.is_ascii_uppercase()) && base != "RUB",
        "expected a three-letter foreign currency"
    );
    Ok(())
}

fn validate(base: &str, from: Date, till: Date, received: UnixNanos) -> anyhow::Result<DateTime> {
    validate_base(base)?;
    // Fixings carry an explicit Moscow time, unlike daily settlement totals.
    let cutoff = Timestamp::from_nanosecond(i128::from(received.as_u64()))?
        .to_zoned(TimeZone::get("Europe/Moscow")?)
        .datetime();
    anyhow::ensure!(
        from.year() >= 2015
            && from <= till
            && till <= cutoff.date()
            && till <= from.checked_add(30.days())?,
        "expected up to 31 Moscow dates from 2015 through receipt"
    );
    Ok(cutoff)
}

impl MoexIndicativeRate {
    /// Select one latest visible receipt per Moscow fixing time and currency.
    ///
    /// Results follow fixing time and currency order. Different fixing times on
    /// the same date remain separate even when delivered in one response.
    ///
    /// # Errors
    /// Returns an error if visible fixings are invalid or revisions are ambiguous.
    pub fn latest_visible(rows: &[Self], as_of: UnixNanos) -> anyhow::Result<Vec<Self>> {
        daily::latest_visible(rows, as_of, |row| {
            let day = row.trade_date.parse::<Date>()?;
            let time = row.trade_time.parse::<Time>()?;
            let cutoff = validate(&row.base_currency, day, day, row.ts_init)?;
            let stamp = DateTime::from_parts(day, time);
            daily::validate_digest(&row.source_sha256)?;
            anyhow::ensure!(
                row.ts_event == row.ts_init
                    && row.trade_date == day.to_string()
                    && row.trade_time == time.to_string()
                    && stamp <= cutoff
                    && matches!(row.clearing.as_str(), "tc" | "mc")
                    && row.rate > Decimal::ZERO,
                "invalid ISS indicative fixing"
            );
            Ok((stamp, row.base_currency.as_str()))
        })
    }

    /// Decode one currency-specific ISS page through the Moscow receipt instant.
    ///
    /// # Errors
    /// Returns an error if the response is partial, unordered or out of scope.
    pub fn from_response(
        bytes: &[u8],
        received: UnixNanos,
        base: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<Vec<Self>> {
        let cutoff = validate(base, from, till, received)?;
        anyhow::ensure!(
            bytes.len() <= MAX_PAGE_BYTES,
            "oversized ISS indicative response"
        );
        let Response { securities, cursor } = serde_json::from_slice(bytes)?;
        anyhow::ensure!(
            securities.columns == COLUMNS,
            "unexpected ISS indicative columns"
        );
        daily::validate_cursor(&cursor, securities.data.len())?;
        let pair = format!("{base}/RUB");
        let source = digest(bytes);
        let mut previous = None;
        let mut rows = Vec::with_capacity(securities.data.len());

        for row in securities.data {
            anyhow::ensure!(
                row.len() == COLUMNS.len() && row[2] == pair,
                "ISS indicative pair mismatch"
            );
            let field = |i: usize| row[i].as_str().context("missing ISS fixing field");
            let day = field(0)?.parse::<Date>()?;
            let time = field(1)?.parse::<Time>()?;
            let clearing = field(4)?;
            let rate = exact_number(&row[3])?;
            anyhow::ensure!(
                field(0)? == day.to_string()
                    && field(1)? == time.to_string()
                    && (from..=till).contains(&day)
                    && DateTime::from_parts(day, time) <= cutoff
                    && previous.is_none_or(|stamp| stamp < (day, time))
                    && matches!(clearing, "tc" | "mc")
                    && rate > Decimal::ZERO,
                "invalid ISS indicative fixing"
            );
            previous = Some((day, time));
            rows.push(Self {
                base_currency: base.to_owned(),
                trade_date: day.to_string(),
                trade_time: time.to_string(),
                clearing: clearing.to_owned(),
                rate,
                source_sha256: source.clone(),
                ts_event: received,
                ts_init: received,
            });
        }
        Ok(rows)
    }

    /// Package a retained ISS response with its original receipt and request dates.
    ///
    /// # Errors
    /// Returns an error if the range was still open at receipt or the page is invalid.
    pub fn archive_response(
        body: &[u8],
        received: UnixNanos,
        base: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        daily::validate(base, from, till, received)?;
        Self::from_response(body, received, base, from, till)?;
        daily::archive(ARCHIVE_SCOPE, body, received, base, from, till)
    }
}

/// A verified fixing page including evidence for empty exchange responses.
#[derive(Clone, Debug)]
pub struct IssIndicativeHistory {
    pub received_at: UnixNanos,
    pub source_sha256: String,
    pub rows: Vec<MoexIndicativeRate>,
}

impl IssIndicativeHistory {
    /// Verify a sealed indicative page and restore its original receipt clock.
    ///
    /// # Errors
    /// Returns an error if the digest, request, receipt date or fixing rows are invalid.
    pub fn from_archive(
        bytes: &[u8],
        expected: &str,
        base: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<Self> {
        let (body, received) = daily::unpack(ARCHIVE_SCOPE, bytes, expected, base, from, till)?;
        daily::validate(base, from, till, received)?;
        let rows = MoexIndicativeRate::from_response(body, received, base, from, till)?;
        let source_sha256 = rows
            .first()
            .map_or_else(|| digest(body), |row| row.source_sha256.clone());
        Ok(Self {
            received_at: received,
            source_sha256,
            rows,
        })
    }
}

#[cfg(unix)]
fn cache_key(base: &str, from: Date, till: Date) -> anyhow::Result<String> {
    validate_base(base)?;
    crate::history_cache::HistoryCache::key(
        "moex-iss-indicative-v1",
        &(base, "RUB", from.to_string(), till.to_string()),
    )
}

impl MoexIssClient {
    /// Read published indicative rates against RUB, including the current Moscow date.
    ///
    /// # Errors
    /// Returns an error if the range, transport or response cannot be validated.
    pub async fn indicative_rates(
        &self,
        base: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<Vec<MoexIndicativeRate>> {
        let (response, received) = self.indicative_page(base, from, till).await?;
        MoexIndicativeRate::from_response(&response.body, received, base, from, till)
    }

    /// Download verified fixings for completed Moscow dates and retain the original page.
    ///
    /// # Errors
    /// Returns an error if the range includes today or the transport or response is invalid.
    pub async fn indicative_archive(
        &self,
        base: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        daily::validate(base, from, till, get_atomic_clock_realtime().get_time_ns())?;
        let (response, received) = self.indicative_page(base, from, till).await?;
        MoexIndicativeRate::archive_response(&response.body, received, base, from, till)
    }

    /// Index a verified indicative archive for offline strategy requests.
    ///
    /// # Errors
    /// Returns an error if the page or request is invalid or conflicts with a cached receipt.
    #[cfg(unix)]
    pub fn publish_indicative_archive(
        cache: &crate::history_cache::HistoryCache,
        base: &str,
        from: Date,
        till: Date,
        archive: &[u8],
        expected: &str,
    ) -> anyhow::Result<String> {
        let key = cache_key(base, from, till)?;
        let received =
            IssIndicativeHistory::from_archive(archive, expected, base, from, till)?.received_at;
        daily::publish(cache, &key, archive, expected, received)
    }

    #[cfg(unix)]
    pub(crate) async fn cached_indicative_rates(
        &self,
        cache: &crate::history_cache::HistoryCache,
        base: &str,
        from: Date,
        till: Date,
        offline: bool,
    ) -> anyhow::Result<Vec<MoexIndicativeRate>> {
        let cutoff = validate(base, from, till, get_atomic_clock_realtime().get_time_ns())?;
        if till == cutoff.date() {
            anyhow::ensure!(
                !offline,
                "current Moscow date requires online indicative rates"
            );
            return self.indicative_rates(base, from, till).await;
        }
        let key = cache_key(base, from, till)?;
        let (hash, bytes) = daily::resolve(cache, key, async {
            anyhow::ensure!(!offline, "offline ISS indicative cache miss");
            self.indicative_archive(base, from, till).await
        })
        .await?;
        let history = IssIndicativeHistory::from_archive(&bytes, &hash, base, from, till)?;
        anyhow::ensure!(
            history.received_at <= get_atomic_clock_realtime().get_time_ns(),
            "future ISS indicative receipt"
        );
        Ok(history.rows)
    }

    async fn indicative_page(
        &self,
        base: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<(HttpResponse, UnixNanos)> {
        validate(base, from, till, get_atomic_clock_realtime().get_time_ns())?;
        let mut url = Url::parse(&format!(
            "{BASE}statistics/engines/futures/markets/indicativerates/securities/{base}/RUB.json"
        ))?;
        url.query_pairs_mut()
            .append_pair("from", &from.to_string())
            .append_pair("till", &till.to_string())
            .append_pair("iss.meta", "off")
            .append_pair("iss.only", "securities,securities.cursor");
        let response = self.get_page(&url).await?;
        Ok((response, get_atomic_clock_realtime().get_time_ns()))
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::{Value, json};

    use super::*;

    fn page() -> Value {
        json!({
            "securities":{"columns":COLUMNS,"data":[
                ["2026-12-30","14:00:00","USD/RUB",82.081,"tc"],
                ["2026-12-30","19:00:00","USD/RUB",83.0028,"mc"]
            ]},
            "securities.cursor":{"columns":["INDEX","TOTAL","PAGESIZE"],"data":[[0,2,100]]}
        })
    }

    fn decode(value: &Value, base: &str) -> anyhow::Result<Vec<MoexIndicativeRate>> {
        let day = "2026-12-30".parse()?;
        MoexIndicativeRate::from_response(
            &serde_json::to_vec(value)?,
            1_800_000_000_000_000_000_u64.into(),
            base,
            day,
            day,
        )
    }

    #[rstest]
    fn indicative_archives_require_completed_moscow_dates() {
        let day = "2026-12-30".parse().unwrap();
        let midnight = 1_798_664_400_000_000_000_u64;
        let body = serde_json::to_vec(&page()).unwrap();
        let read = |scope, at: u64| {
            let (digest, bytes) = daily::archive(scope, &body, at.into(), "USD", day, day).unwrap();
            IssIndicativeHistory::from_archive(&bytes, &digest, "USD", day, day)
        };
        assert!(read("RFUD", midnight).is_err());
        assert!(read(ARCHIVE_SCOPE, midnight - 1).is_err());
        let rows = read(ARCHIVE_SCOPE, midnight).unwrap().rows;
        assert_eq!(rows.len(), 2);
        assert!(
            rows.iter()
                .all(|row| row.ts_init.as_u64() == midnight && row.source_sha256 == digest(&body))
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn indicative_cache_is_scoped_and_verifies_each_read() {
        use crate::history_cache::HistoryCache;

        let directory = tempfile::tempdir().unwrap();
        let cache = HistoryCache::new(directory.path().to_owned()).unwrap();
        let client = MoexIssClient::new(1).unwrap();
        let day = "2024-12-30".parse().unwrap();
        let at = UnixNanos::from(1_740_000_000_000_000_001_u64);
        let body = page().to_string().replace("2026-12-30", "2024-12-30");
        let (hash, bytes) =
            daily::archive(ARCHIVE_SCOPE, body.as_bytes(), at, "USD", day, day).unwrap();
        let load =
            |base: &'static str| client.cached_indicative_rates(&cache, base, day, day, true);
        assert!(load("USD").await.is_err());
        MoexIssClient::publish_indicative_archive(&cache, "USD", day, day, &bytes, &hash).unwrap();
        assert!(load("EUR").await.is_err());
        let rows = load("USD").await.unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.ts_init == at));
        std::fs::write(directory.path().join(format!("{hash}.issday")), b"broken").unwrap();
        assert!(load("USD").await.is_err());
    }

    #[rstest]
    fn indicative_fixings_use_moscow_receipt_including_current_day() {
        let day = "2026-12-30".parse().unwrap();
        let at = 1_798_646_400_000_000_000_u64; // 19:00 Moscow
        let decode_at = |data: &Value, ns: u64, from, till| {
            MoexIndicativeRate::from_response(
                &serde_json::to_vec(data).unwrap(),
                ns.into(),
                "USD",
                from,
                till,
            )
        };
        let page = page();
        let rows = decode_at(&page, at, day, day).unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.ts_init.as_u64() == at));
        assert!(decode_at(&page, at - 1, day, day).is_err());
        assert!(decode_at(&page, at, day, "2026-12-31".parse().unwrap()).is_err());
        assert!(decode_at(&page, at, "2026-11-29".parse().unwrap(), day).is_err());
        let mut morning = page;
        morning["securities"]["data"].as_array_mut().unwrap().pop();
        morning["securities.cursor"]["data"][0][1] = json!(1);
        assert_eq!(decode_at(&morning, at - 1, day, day).unwrap().len(), 1);
        morning["securities"]["data"] = json!([]);
        morning["securities.cursor"]["data"][0][1] = json!(0);
        let midnight = at - 19 * 3_600_000_000_000;
        assert!(decode_at(&morning, midnight, day, day).unwrap().is_empty());
        assert!(decode_at(&morning, midnight - 1, day, day).is_err());
    }

    #[rstest]
    fn latest_visible_fixings_resolve_each_currency_and_time(#[values(true, false)] reverse: bool) {
        let data = decode(&page(), "USD").unwrap();
        let at = data[0].ts_init.as_u64();
        let mut eur = data[0].clone();
        eur.base_currency = "EUR".into();
        let mut changed = data[0].clone();
        changed.rate += Decimal::ONE;
        let mut revision = changed.clone();
        revision.ts_init = (at + 1).into();
        revision.ts_event = revision.ts_init;
        revision.source_sha256 = "b".repeat(64);
        let mut rows = vec![
            data[0].clone(),
            changed,
            eur.clone(),
            data[1].clone(),
            revision.clone(),
            revision.clone(),
        ];

        if reverse {
            rows.reverse();
        }
        let select = MoexIndicativeRate::latest_visible;
        assert!(select(&rows, (at - 1).into()).unwrap().is_empty());
        assert!(select(&rows, at.into()).is_err());
        assert_eq!(
            select(&rows, (at + 1).into()).unwrap(),
            vec![eur, revision, data[1].clone()]
        );
        let mut invalid = data[1].clone();
        invalid.ts_event = UnixNanos::default();
        rows.push(invalid);
        assert!(select(&rows, (at + 1).into()).is_err());
    }

    #[rstest]
    fn rates_keep_distinct_clearings_and_reject_incomplete_pages() {
        let mut value = page();
        let data = decode(&value, "USD").unwrap();
        assert_eq!(data.len(), 2);
        assert_eq!(data[0].rate, Decimal::new(82081, 3));
        assert_eq!(data[1].rate, Decimal::new(830_028, 4));
        assert_eq!(data[1].clearing, "mc");
        assert_eq!(data[0].ts_init, data[1].ts_event);
        assert!(decode(&value, "EUR").is_err());
        assert!(decode(&value, "../").is_err());
        value["securities.cursor"]["data"][0][1] = json!(3);
        assert!(decode(&value, "USD").is_err());

        for (index, bad) in [
            (0, json!("2026-12-31")),
            (1, json!("14:00:00")),
            (2, json!("USD/EUR")),
            (3, json!(0)),
            (4, json!("unknown")),
        ] {
            let mut altered = page();
            altered["securities"]["data"][1][index] = bad;
            assert!(decode(&altered, "USD").is_err());
        }
    }
}

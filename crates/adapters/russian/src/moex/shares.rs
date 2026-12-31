//! Published TQBR daily totals for checking share history.
use anyhow::Context;
use jiff::{ToSpan, civil::Date, tz::TimeZone};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::data::Bar;
use rust_decimal::Decimal;
use serde_json::Value;

use super::{MoexIssClient, board::exact_number, daily::DailyBoard, digest, validate_intervals};
use crate::BarMapping;

const SHARES: DailyBoard = DailyBoard {
    engine: "stock",
    market: "shares",
    board: "TQBR",
    columns: &[
        "BOARDID",
        "SECID",
        "TRADEDATE",
        "TRADE_SESSION_DATE",
        "TRADINGSESSION",
        "OPEN",
        "HIGH",
        "LOW",
        "CLOSE",
        "VOLUME",
        "NUMTRADES",
        "VALUE",
    ],
};

/// Session 3 totals. Preserve both exchange dates without assuming a UTC day boundary.
#[derive(Clone, Debug)]
pub struct ShareSession {
    pub trade_date: Date,
    pub session_date: Date,
    pub open: Option<Decimal>,
    pub high: Option<Decimal>,
    pub low: Option<Decimal>,
    pub close: Option<Decimal>,
    pub volume: u64,
    pub num_trades: u64,
    pub turnover: Decimal,
}

impl ShareSession {
    fn decode(trade_date: Date, row: &[Value]) -> anyhow::Result<Self> {
        let session = row[3].as_str().context("missing TQBR session date")?;
        let session_date = session.parse::<Date>()?;
        anyhow::ensure!(
            session_date.to_string() == session && row[4].as_u64() == Some(3),
            "expected TQBR session 3 and a canonical session date"
        );
        let volume = row[9].as_u64().context("invalid TQBR volume")?;
        let num_trades = row[10].as_u64().context("invalid TQBR trade count")?;
        let turnover = exact_number(&row[11])?;
        let price = |value: &Value| (!value.is_null()).then(|| exact_number(value)).transpose();
        let open = price(&row[5])?;
        let high = price(&row[6])?;
        let low = price(&row[7])?;
        let close = price(&row[8])?;
        let consistent = match (open, high, low, close) {
            (Some(o), Some(h), Some(l), Some(c)) => {
                l > Decimal::ZERO
                    && l <= o
                    && o <= h
                    && l <= c
                    && c <= h
                    && num_trades > 0
                    && volume >= num_trades
                    && turnover > Decimal::ZERO
            }
            (None, None, None, None) => volume == 0 && num_trades == 0 && turnover.is_zero(),
            _ => false,
        };
        anyhow::ensure!(consistent, "inconsistent TQBR daily totals");
        Ok(Self {
            trade_date,
            session_date,
            open,
            high,
            low,
            close,
            volume,
            num_trades,
            turnover,
        })
    }
}

/// A complete daily TQBR page with original response identity and availability.
#[derive(Clone, Debug)]
pub struct IssShareHistory {
    pub secid: String,
    pub rows: Vec<ShareSession>,
    pub received_at: UnixNanos,
    pub source_sha256: String,
}

impl IssShareHistory {
    /// Compare one published trading date with ordered external LAST bars in shares.
    ///
    /// The caller identifies the first Moscow calendar date of this session from
    /// the trading schedule, including any preceding weekend trading. A match
    /// verifies aggregate OHLCV only. It cannot certify individual trades.
    ///
    /// # Errors
    /// Returns an error if the requested total is unavailable or bars have inconsistent
    /// identities, periods, units, availability clocks or session boundaries.
    pub fn matches_bars(
        &self,
        trade_date: Date,
        first_date: Date,
        bars: &[Bar],
        as_of: UnixNanos,
    ) -> anyhow::Result<bool> {
        let row = self
            .rows
            .iter()
            .find(|row| row.trade_date == trade_date)
            .context("missing TQBR trading date")?;
        anyhow::ensure!(
            first_date <= trade_date
                && self.received_at <= as_of
                && !self
                    .rows
                    .iter()
                    .any(|r| (first_date..trade_date).contains(&r.trade_date)),
            "invalid TQBR session window or cutoff"
        );
        let Some(first) = bars.first() else {
            return Ok(row.num_trades == 0);
        };
        let id = first.bar_type.instrument_id();
        anyhow::ensure!(
            id.venue.as_str() == "MOEX" && id.symbol.as_str() == format!("{}-TQBR", self.secid),
            "unexpected TQBR instrument"
        );
        let mapping = BarMapping {
            bar_type: first.bar_type,
            price_precision: first.open.precision,
            size_precision: first.volume.precision,
            volume_multiplier: Decimal::ONE,
        };
        let minutes = mapping.minutes()?;
        validate_intervals(bars, minutes)?;
        let width = i128::try_from(minutes)? * 60_000_000_000;
        let midnight = |date: Date| -> anyhow::Result<i128> {
            Ok(date
                .at(0, 0, 0, 0)
                .to_zoned(TimeZone::get("Europe/Moscow")?)?
                .timestamp()
                .as_nanosecond())
        };
        let start = midnight(first_date)?;
        let end = midnight(trade_date.checked_add(1.day())?)?;
        let mut high = first.high;
        let mut low = first.low;
        let mut volume = Decimal::ZERO;

        for bar in bars {
            let at = i128::from(bar.ts_event.as_u64());
            anyhow::ensure!(
                bar.bar_type == first.bar_type
                    && at - width >= start
                    && at <= end
                    && bar.ts_event <= bar.ts_init
                    && bar.ts_init <= as_of
                    && !bar.volume.is_undefined()
                    && !bar.volume.is_zero()
                    && bar.volume.as_decimal().fract().is_zero()
                    && [bar.open, bar.high, bar.low, bar.close]
                        .iter()
                        .all(|p| !p.is_sentinel()
                            && p.is_positive()
                            && bar.low <= *p
                            && *p <= bar.high),
                "invalid TQBR session bar"
            );
            high = high.max(bar.high);
            low = low.min(bar.low);
            volume = volume
                .checked_add(bar.volume.as_decimal())
                .context("share volume overflow")?;
        }
        let last = bars.last().context("missing last bar")?;
        Ok(row.open == Some(first.open.as_decimal())
            && row.high == Some(high.as_decimal())
            && row.low == Some(low.as_decimal())
            && row.close == Some(last.close.as_decimal())
            && volume == Decimal::from(row.volume))
    }

    /// Verify a TQBR archive against a separately retained digest and inclusive request.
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
        let (body, received) = SHARES.unpack(bytes, expected, secid, from, till)?;
        Self::from_response(body, received, secid, from, till)
    }

    /// Decode an entire TQBR page for an inclusive range of past exchange dates.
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
        let rows = SHARES.decode(bytes, received_at, secid, from, till, ShareSession::decode)?;
        Ok(Self {
            secid: secid.to_owned(),
            rows,
            received_at,
            source_sha256: digest(bytes),
        })
    }
}

impl MoexIssClient {
    /// Download and validate one TQBR page, retaining the request, receipt clock and original bytes.
    /// Keep the returned SHA-256 digest independently of the archive.
    ///
    /// # Errors
    /// Returns an error if the range, transport or response cannot be validated.
    pub async fn share_archive(
        &self,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        let response = SHARES.fetch(self, secid, from, till).await?;
        let received = get_atomic_clock_realtime().get_time_ns();
        IssShareHistory::from_response(&response.body, received, secid, from, till)?;
        SHARES.archive(&response.body, received, secid, from, till)
    }

    /// Retrieve up to 31 past Moscow dates of TQBR share totals, inclusive.
    ///
    /// # Errors
    /// Returns an error if the range, transport or response cannot be validated.
    pub async fn share_history(
        &self,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<IssShareHistory> {
        let response = SHARES.fetch(self, secid, from, till).await?;
        IssShareHistory::from_response(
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
    use crate::moex::IssFuturesHistory;

    fn page() -> Value {
        json!({
            "history": {"columns": SHARES.columns, "data": [
                ["TQBR","SBER","2026-03-05","2026-03-05",3,311.45,315.8,311.22,314.68,21_980_101,143_132,6_901_816_206.31],
                ["TQBR","SBER","2026-03-06","2026-03-06",3,null,null,null,null,0,0,0]
            ]},
            "history.cursor": {"columns":["INDEX","TOTAL","PAGESIZE"],"data":[[0,2,100]]}
        })
    }

    #[rstest]
    fn restores_share_totals_and_clock() {
        let start = "2026-03-05".parse().unwrap();
        let end = "2026-03-06".parse().unwrap();
        let received = UnixNanos::from(1_800_000_000_000_000_000_u64);
        let body = serde_json::to_vec(&page()).unwrap();
        let (hash, bytes) = SHARES.archive(&body, received, "SBER", start, end).unwrap();
        let history = IssShareHistory::from_archive(&bytes, &hash, "SBER", start, end).unwrap();
        assert_eq!(history.source_sha256, digest(&body));
        assert_eq!(history.received_at, received);
        assert_eq!(history.rows[0].volume, 21_980_101);
        assert_eq!(history.rows[0].turnover, Decimal::new(690_181_620_631, 2));
        assert_eq!(history.rows[1].close, None);
        assert!(IssShareHistory::from_archive(&bytes, &hash, "SBERP", start, end).is_err());
        assert!(IssFuturesHistory::from_archive(&bytes, &hash, "SBER", start, end).is_err());
        assert!(IssShareHistory::from_archive(&bytes, &hash, "SBER", start, start).is_err());
        assert!(IssShareHistory::from_response(&body, 1.into(), "SBER", start, end).is_err());
    }

    #[rstest]
    #[case("/history/data/0/0",json!("TQTF"))]
    #[case("/history/data/0/3",json!("2026-02-31"))]
    #[case("/history/data/0/4",json!(1))]
    #[case("/history/data/0/5",json!(null))]
    #[case("/history/data/0/6",json!(312))]
    #[case("/history/data/0/7",json!(0))]
    #[case("/history/data/0/8",json!(300))]
    #[case("/history/data/0/9",json!(1.5))]
    #[case("/history/data/0/10",json!(0))]
    #[case("/history/data/0/11",json!(-1))]
    #[case("/history/data/1/9",json!(5))]
    #[case("/history.cursor/data/0/1",json!(3))]
    fn rejects_invalid_share_daily_page(#[case] path: &str, #[case] value: Value) {
        let mut data = page();
        *data.pointer_mut(path).unwrap() = value;
        assert!(
            IssShareHistory::from_response(
                &serde_json::to_vec(&data).unwrap(),
                UnixNanos::from(1_800_000_000_000_000_000_u64),
                "SBER",
                "2026-03-05".parse().unwrap(),
                "2026-03-06".parse().unwrap(),
            )
            .is_err()
        );
    }
}

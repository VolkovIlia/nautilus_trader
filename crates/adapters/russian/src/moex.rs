//! Moscow Exchange ISS historical data (not an execution endpoint).
use anyhow::{Context, ensure};
use jiff::Timestamp;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::data::Bar;
use nautilus_network::http::HttpClient;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crate::{BarMapping, common::{ordered, segment, transport}};

const BASE: &str = "https://iss.moex.com/iss/";

/// Identifies a specific ISS trading board; never conflates identical tickers.
#[derive(Clone, Debug)]
pub struct Security {
    pub engine: String,
    pub market: String,
    pub board: String,
    pub secid: String,
}

impl Security {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        for s in [&self.engine, &self.market, &self.board, &self.secid] {
            segment(s)?;
        }
        Ok(())
    }

    fn url(&self) -> anyhow::Result<Url> {
        self.validate()?;
        Ok(Url::parse(&format!(
            "{BASE}engines/{}/markets/{}/boards/{}/securities/{}/candles.json",
            self.engine, self.market, self.board, self.secid))?)
    }
}

#[derive(Clone, Debug)]
pub struct MoexIssClient {
    http: HttpClient,
}

#[derive(Deserialize)]
struct Table {
    columns: Vec<String>,
    data: Vec<Vec<Value>>,
}

#[derive(Deserialize)]
struct Response {
    candles: Table,
}

fn decimal(value: &Value) -> anyhow::Result<Decimal> {
    let text = match value {
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        _ => anyhow::bail!("missing or non-numeric ISS candle field"),
    };
    Ok(Decimal::from_str_exact(&text)?)
}

// ISS uses Moscow local civil timestamps. Restrict to the fixed UTC+3 era;
// older history needs explicit DST ambiguity resolution.
fn moscow_timestamp(value: &str) -> anyhow::Result<Timestamp> {
    ensure!(value.len() == 19 && value.as_bytes()[10] == b' ' &&
        value.is_ascii() && &value[..10] >= "2015-01-01",
        "unsupported ISS local timestamp (only 2015+ second precision)");
    Ok(format!("{}T{}+03:00", &value[..10], &value[11..]).parse()?)
}

fn decode(body: &[u8], mapping: BarMapping, from: Timestamp, to: Timestamp,
    received: UnixNanos) -> anyhow::Result<(usize, Vec<Bar>)> {
    let table = serde_json::from_slice::<Response>(body)?.candles;
    let col = |name: &str| -> anyhow::Result<usize> {
        let mut indices = table.columns.iter().enumerate().filter(|(_, c)| c.as_str() == name);
        let index = indices.next().context("missing ISS column")?.0;
        ensure!(indices.next().is_none(), "duplicate ISS column");
        Ok(index)
    };
    let [o,h,l,c,v,b,e] = ["open","high","low","close","volume","begin","end"]
        .map(col).into_iter().collect::<Result<Vec<_>,_>>()?
        .try_into().map_err(|_| anyhow::anyhow!("invalid ISS schema"))?;
    let mut out = Vec::new();
    let mut previous = None;
    for row in &table.data {
        ensure!(row.len() == table.columns.len(), "invalid ISS row width");
        let start = moscow_timestamp(row[b].as_str().context("missing begin")?)?;
        let inclusive_end = moscow_timestamp(row[e].as_str().context("missing end")?)?;
        let end = Timestamp::from_nanosecond(inclusive_end.as_nanosecond() + 1_000_000_000)?;
        ensure!(start < end, "invalid ISS time interval");
        ensure!(previous.is_none_or(|p| start > p), "duplicate/out-of-order ISS rows");
        previous = Some(start);
        if start < from || end > to || end.as_nanosecond() > i128::from(received.as_u64()) {
            continue;
        }
        out.push(mapping.convert([decimal(&row[o])?,decimal(&row[h])?,
            decimal(&row[l])?,decimal(&row[c])?], decimal(&row[v])?, end, received)?);
    }
    Ok((table.data.len(), out))
}

impl MoexIssClient {
    /// Constructs a disconnected client with no credentials and no implicit proxy.
    pub fn new(timeout_secs: u64) -> anyhow::Result<Self> {
        Ok(Self { http: transport(timeout_secs)? })
    }

    /// Retrieves board-specific intraday history with bounded, atomic pagination.
    /// Dates are UTC; ISS requests use Moscow calendar dates. Only fully contained
    /// closed candles are returned. Set a volume multiplier from verified ISS
    /// market/board metadata; do not assume all asset classes use the same units.
    ///
    /// # Errors
    /// Fails on unsupported intervals, malformed records, non-success HTTP
    /// responses, exhausted page budget, or duplicate bars. No partial results.
    pub async fn bars(&self, security: &Security, mapping: BarMapping,
        from: Timestamp, to: Timestamp, max_pages: usize) -> anyhow::Result<Vec<Bar>> {
        let minutes = mapping.minutes()?;
        ensure!(matches!(minutes, 1 | 10 | 60), "unsupported ISS interval");
        ensure!(from < to && (1..=1000).contains(&max_pages), "invalid range or page budget");
        let tz = jiff::tz::TimeZone::get("Europe/Moscow")?;
        let first = from.to_zoned(tz.clone()).date().to_string();
        let last = to.to_zoned(tz).date().to_string();
        ensure!(first.as_str() >= "2015-01-01", "ISS pre-2015 history is unsupported");
        let mut offset = 0usize;
        let mut all: Vec<Bar> = Vec::new();
        for _ in 0..max_pages {
            let mut url = security.url()?;
            url.query_pairs_mut().append_pair("iss.meta","off")
                .append_pair("iss.only","candles")
                .append_pair("from",&first).append_pair("till",&last)
                .append_pair("interval",&minutes.to_string())
                .append_pair("start",&offset.to_string());
            let response = self.http.get(url.to_string(), None, None, None, None).await?;
            ensure!(response.status.is_success(), "ISS HTTP {}", response.status.as_u16());
            let (count, mut bars) = decode(&response.body, mapping, from, to,
                get_atomic_clock_realtime().get_time_ns())?;
            if count == 0 {
                ordered(&all)?;
                return Ok(all);
            }
            offset = offset.checked_add(count).context("ISS pagination overflow")?;
            if let (Some(previous), Some(next)) = (all.last(), bars.first()) {
                ensure!(previous.ts_event < next.ts_event, "duplicate/out-of-order ISS pages");
            }
            all.append(&mut bars);
        }
        anyhow::bail!("ISS page budget exhausted before terminal empty page")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapping() -> BarMapping {
        BarMapping {
            bar_type: "SBER.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap(),
            price_precision: 2,
            size_precision: 0,
            volume_multiplier: Decimal::from(10),
        }
    }

    fn window() -> (Timestamp, Timestamp, UnixNanos) {
        let from: Timestamp = "2025-02-03T07:00:00Z".parse().unwrap();
        let to: Timestamp = "2025-02-03T07:02:00Z".parse().unwrap();
        let received = nautilus_core::datetime::try_datetime_to_unix_nanos(to).unwrap();
        (from, to, received)
    }

    #[test]
    fn decodes_reordered_columns_and_native_bars() {
        let body = br#"{"candles":{"columns":["volume","close","begin","open","end","low","high"],"data":[[3,102.15,"2025-02-03 10:00:00",100.25,"2025-02-03 10:00:59",99.99,103.00]]}}"#;
        let (from, to, received) = window();
        let (count, bars) = decode(body, mapping(), from, to, received).unwrap();
        assert_eq!(count, 1);
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].close.as_decimal(), Decimal::new(10215, 2));
        assert_eq!(bars[0].volume.as_decimal(), Decimal::from(30));
        assert_eq!(bars[0].ts_event.as_u64(), received.as_u64() - 60_000_000_000);
        assert_eq!(bars[0].ts_init, received);
    }

    #[test]
    fn rejects_duplicate_columns_and_unsafe_paths() {
        let body = br#"{"candles":{"columns":["open","open","high","low","close","volume","begin","end"],"data":[]}}"#;
        let (from, to, received) = window();
        assert!(decode(body, mapping(), from, to, received).is_err());
        let security = Security { engine: "stock".into(), market: "shares".into(),
            board: "TQBR".into(), secid: "../SBER".into() };
        assert!(security.validate().is_err());
    }

    #[test]
    fn maps_moscow_wall_clock() {
        let expected: Timestamp = "2025-02-03T07:00:00Z".parse().unwrap();
        assert_eq!(moscow_timestamp("2025-02-03 10:00:00").unwrap(), expected);
        assert!(moscow_timestamp("2013-10-27 02:30:00").is_err());
    }

    #[test]
    fn parses_decimal_without_float_roundtrip() {
        let value: Value = serde_json::from_str("12345678.123456789").unwrap();
        assert_eq!(decimal(&value).unwrap().to_string(), "12345678.123456789");
        assert!(decimal(&Value::Null).is_err());
    }
}

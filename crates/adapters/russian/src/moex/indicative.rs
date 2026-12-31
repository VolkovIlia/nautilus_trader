//! Dated MOEX indicative currency fixings for derivatives.

use anyhow::Context;
use jiff::civil::{Date, Time};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::custom_data;
#[cfg(feature = "arrow")]
use nautilus_serialization::arrow_custom_data;
use rust_decimal::Decimal;
use serde::Deserialize;
use url::Url;

use super::{BASE, MAX_PAGE_BYTES, MoexIssClient, Table, board::exact_number, daily, digest};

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

fn validate(base: &str, from: Date, till: Date, received: UnixNanos) -> anyhow::Result<()> {
    anyhow::ensure!(
        base.len() == 3 && base.bytes().all(|c| c.is_ascii_uppercase()) && base != "RUB",
        "expected a three-letter foreign currency"
    );
    daily::validate(base, from, till, received)
}

impl MoexIndicativeRate {
    /// Decode one complete currency-specific ISS page for up to 31 past dates.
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
        validate(base, from, till, received)?;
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
}

impl MoexIssClient {
    /// Read currency-specific indicative rates against RUB on past Moscow dates.
    ///
    /// # Errors
    /// Returns an error if the range, transport or response cannot be validated.
    pub async fn indicative_rates(
        &self,
        base: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<Vec<MoexIndicativeRate>> {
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
        MoexIndicativeRate::from_response(
            &response.body,
            get_atomic_clock_realtime().get_time_ns(),
            base,
            from,
            till,
        )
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

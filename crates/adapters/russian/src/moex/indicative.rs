//! Dated MOEX indicative currency fixings for derivatives.

use anyhow::Context;
use jiff::{
    Timestamp, ToSpan,
    civil::{Date, DateTime, Time},
    tz::TimeZone,
};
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

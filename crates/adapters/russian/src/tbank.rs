//! T-Bank Invest read-only historical data using the official REST endpoint.
use std::collections::HashMap;

use anyhow::{Context, ensure};
use jiff::Timestamp;
use nautilus_core::{UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_model::data::Bar;
use nautilus_network::http::HttpClient;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{BarMapping, common::{ordered, segment, transport}};

/// Explicit environment; no automatic fallback from sandbox to production.
#[derive(Clone, Copy, Debug)]
pub enum Environment {
    Sandbox,
    Production,
}

impl Environment {
    const fn base(self) -> &'static str {
        match self {
            Self::Sandbox => "https://sandbox-invest-public-api.tbank.ru/rest/",
            Self::Production => "https://invest-public-api.tbank.ru/rest/",
        }
    }
}

#[derive(Clone, Debug)]
pub struct TBankClient {
    http: HttpClient,
    environment: Environment,
    token: SecretString,
}

#[derive(Deserialize)]
struct Quotation {
    #[serde(default)]
    units: Option<Value>,
    #[serde(default)]
    nano: i32,
}

fn integer(value: &Value) -> anyhow::Result<i64> {
    match value {
        Value::String(s) => Ok(s.parse()?),
        Value::Number(n) => n.as_i64().context("invalid protobuf int64"),
        _ => anyhow::bail!("invalid protobuf int64"),
    }
}

impl Quotation {
    fn decimal(&self) -> anyhow::Result<Decimal> {
        let units = self.units.as_ref().map(integer).transpose()?.unwrap_or(0);
        ensure!((-999_999_999..=999_999_999).contains(&self.nano), "invalid quotation nano");
        ensure!(units == 0 || self.nano == 0 || (units > 0) == (self.nano > 0),
            "mixed-sign quotation");
        Ok(Decimal::from_i128_with_scale(i128::from(units) * 1_000_000_000 + i128::from(self.nano), 9))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Candle {
    open: Quotation,
    high: Quotation,
    low: Quotation,
    close: Quotation,
    volume: Value,
    time: Timestamp,
    #[serde(default)]
    is_complete: bool,
}

#[derive(Deserialize)]
struct Response {
    candles: Vec<Candle>,
}

pub(crate) fn interval(minutes: usize) -> anyhow::Result<&'static str> {
    match minutes {
        1 => Ok("CANDLE_INTERVAL_1_MIN"),
        5 => Ok("CANDLE_INTERVAL_5_MIN"),
        10 => Ok("CANDLE_INTERVAL_10_MIN"),
        15 => Ok("CANDLE_INTERVAL_15_MIN"),
        30 => Ok("CANDLE_INTERVAL_30_MIN"),
        60 => Ok("CANDLE_INTERVAL_HOUR"),
        _ => anyhow::bail!("unsupported T-Bank interval"),
    }
}

fn decode(body: &[u8], mapping: BarMapping, from: Timestamp, to: Timestamp,
    received: UnixNanos) -> anyhow::Result<Vec<Bar>> {
    let mut out = Vec::new();
    let minutes = mapping.minutes()?;
    let mut previous = None;
    for candle in serde_json::from_slice::<Response>(body)?.candles {
        ensure!(previous.is_none_or(|p| candle.time > p), "duplicate/out-of-order T-Bank rows");
        previous = Some(candle.time);
        if !candle.is_complete || candle.time < from {
            continue;
        }
        let end = Timestamp::from_nanosecond(candle.time.as_nanosecond()
            + i128::try_from(minutes)? * 60_000_000_000)?;
        if end > to {
            continue;
        }
        let lots = integer(&candle.volume)?;
        ensure!(lots >= 0, "negative candle volume");
        out.push(mapping.convert([candle.open.decimal()?,candle.high.decimal()?,
            candle.low.decimal()?,candle.close.decimal()?], Decimal::from(lots), end, received)?);
    }
    ordered(&out)?;
    Ok(out)
}

impl TBankClient {
    /// Creates a direct client. Token is never part of the URL or Debug output.
    pub fn new(environment: Environment, token: SecretString, timeout_secs: u64) -> anyhow::Result<Self> {
        let raw = token.expose_secret();
        ensure!(!raw.is_empty() && raw.bytes().all(|b| b.is_ascii_graphic()), "invalid API token");
        Ok(Self { http: transport(timeout_secs)?, environment, token })
    }

    /// Lists instruments for a supported asset class as provider JSON.
    /// Mapping into native instruments requires verified board, currency, lot
    /// and instrument terms; this method does not invent missing metadata.
    pub async fn instruments(&self, kind: InstrumentKind) -> anyhow::Result<Value> {
        self.post("InstrumentsService", kind.method(),
            json!({"instrumentStatus":"INSTRUMENT_STATUS_BASE"})).await
    }

    /// Retrieves complete exchange candles for an explicitly identified
    /// instrument. The supplied multiplier must be the applicable lot size.
    /// This first version limits each request to 12 hours (at most 720 bars).
    /// Split longer history into dated terms-aware windows at the caller.
    pub async fn bars(&self, instrument: &str, mapping: BarMapping,
        from: Timestamp, to: Timestamp) -> anyhow::Result<Vec<Bar>> {
        segment(instrument)?;
        let period = interval(mapping.minutes()?)?;
        ensure!(from < to && to.as_nanosecond() - from.as_nanosecond() <= 43_200_000_000_000,
            "T-Bank range must be positive and at most 12 hours");
        ensure!(mapping.volume_multiplier.fract().is_zero(), "lot size must be integral");
        let value = self.post("MarketDataService", "GetCandles", json!({
            "instrumentId":instrument, "from":from.to_string(), "to":to.to_string(),
            "interval":period, "candleSourceType":"CANDLE_SOURCE_EXCHANGE", "limit":1000
        })).await?;
        decode(&serde_json::to_vec(&value)?, mapping, from, to, get_atomic_clock_realtime().get_time_ns())
    }

    async fn post(&self, service: &str, method: &str, body: Value) -> anyhow::Result<Value> {
        let url = format!("{}tinkoff.public.invest.api.contract.v1.{service}/{method}", self.environment.base());
        let headers = HashMap::from([
            ("authorization".to_owned(), format!("Bearer {}", self.token.expose_secret())),
            ("content-type".to_owned(), "application/json".to_owned()),
        ]);
        // Do not propagate provider bodies or potentially sensitive transport errors.
        let response = self.http.post(url, None, Some(headers), Some(serde_json::to_vec(&body)?), None, None)
            .await.map_err(|_| anyhow::anyhow!("T-Bank transport failure"))?;
        ensure!(response.status.is_success(), "T-Bank HTTP {}", response.status);
        serde_json::from_slice(&response.body).map_err(|_| anyhow::anyhow!("invalid T-Bank response JSON"))
    }
}

#[derive(Clone, Copy, Debug)]
pub enum InstrumentKind {
    Shares,
    Bonds,
    Etfs,
    Futures,
    Currencies,
}

impl InstrumentKind {
    const fn method(self) -> &'static str {
        match self {
            Self::Shares => "Shares",
            Self::Bonds => "Bonds",
            Self::Etfs => "Etfs",
            Self::Futures => "Futures",
            Self::Currencies => "Currencies",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotation_exact_and_signed() {
        let q: Quotation = serde_json::from_str(r#"{"units":"-12","nano":-345678901}"#).unwrap();
        assert_eq!(q.decimal().unwrap().to_string(), "-12.345678901");
        let bad: Quotation = serde_json::from_str(r#"{"units":"-12","nano":1}"#).unwrap();
        assert!(bad.decimal().is_err());
    }

    #[test]
    fn fixed_endpoint_separates_environments() {
        assert_ne!(Environment::Sandbox.base(), Environment::Production.base());
        assert!(Environment::Sandbox.base().starts_with("https://sandbox-"));
    }
}

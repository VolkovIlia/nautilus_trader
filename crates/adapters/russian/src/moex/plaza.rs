//! Validate a trusted gateway's normalized `FORTS_CLR_REPL` snapshot.
//! The caller authenticates the exporter and pins the session and instrument mappings
//! separately. This decoder never treats an ISS observation as a clearing event.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Context;
use jiff::{ToSpan, civil::Date};
use nautilus_core::UnixNanos;
use nautilus_model::financial::{FuturesClearingMark, FuturesClearingSession, VariationFormula};
use rust_decimal::Decimal;
use serde::Deserialize;

use super::{
    PerpetualFixing, PerpetualSpecification, digest,
    perpetual::{exact, moscow},
};
use crate::common::segment;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bindings {
    sess_id: i32,
    trade_date: Date,
    date_clr: Date,
    instruments: Vec<Contract>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Contract {
    secid: String,
    isin: String,
    isin_id: i32,
    terms_id: String,
    formula: VariationFormula,
    contract: Kind,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Dated,
    Perpetual(PerpetualSpecification),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    stream: String,
    received_ns: UnixNanos,
    sys_events: Event,
    fut_sess_settl: Vec<Row>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Event {
    sess_id: i32,
    event_id: i64,
    event_type: i32,
    message: String,
    server_time_ns: UnixNanos,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    sess_id: i32,
    isin: String,
    isin_id: i32,
    date_clr: Date,
    #[serde(deserialize_with = "exact")]
    settl_price: Decimal,
    #[serde(deserialize_with = "exact")]
    swap_rate: Decimal,
    #[serde(deserialize_with = "exact")]
    index_div: Decimal,
}

impl Snapshot {
    fn validate(&self, bindings: &Bindings, as_of: UnixNanos) -> anyhow::Result<()> {
        let event = &self.sys_events;
        anyhow::ensure!(
            self.stream == "FORTS_CLR_REPL"
                && event.event_id > 0
                && event.event_type == 3
                && event.message == "clearing_data_ready"
                && event.sess_id > 0
                && event.sess_id == bindings.sess_id,
            "missing matching clearing_data_ready event"
        );
        let next = bindings.trade_date.checked_add(1.day())?;
        anyhow::ensure!(
            !event.server_time_ns.is_zero()
                && event.server_time_ns <= self.received_ns
                && self.received_ns <= as_of
                && (bindings.trade_date..=next).contains(&moscow(event.server_time_ns)?)
                && moscow(self.received_ns)? <= next,
            "invalid clearing receipt window"
        );
        anyhow::ensure!(
            (1..=4096).contains(&bindings.instruments.len())
                && bindings.instruments.len() == self.fut_sess_settl.len(),
            "incomplete clearing inventory"
        );
        Ok(())
    }
}

impl Row {
    fn mark(
        &self,
        contract: &Contract,
        day: Date,
        at: UnixNanos,
        hash: &str,
    ) -> anyhow::Result<FuturesClearingMark> {
        segment(&contract.secid)?;
        anyhow::ensure!(
            self.isin == contract.isin
                && !self.isin.is_empty()
                && self.isin.len() <= 25
                && self.isin_id > 0
                && self.isin_id == contract.isin_id,
            "mismatched clearing instrument"
        );
        anyhow::ensure!(
            self.settl_price > Decimal::ZERO
                && self.settl_price < Decimal::from(100_000_000_000_u64)
                && self.swap_rate.abs() < Decimal::from(100_000_000_000_u64)
                && self.index_div.abs() < Decimal::from(100_000_000_000_000_u64)
                && self.settl_price.scale() <= 5
                && self.swap_rate.scale() <= 5
                && self.index_div.scale() <= 4,
            "invalid clearing values"
        );
        let perpetual = match &contract.contract {
            Kind::Dated => {
                anyhow::ensure!(
                    self.swap_rate.is_zero() && self.index_div.is_zero(),
                    "unexpected perpetual adjustment"
                );
                None
            }
            Kind::Perpetual(spec) => {
                let fixing = PerpetualFixing {
                    secid: contract.secid.clone(),
                    trade_date: day,
                    funding_rub: self.swap_rate,
                    dividend_rub: self.index_div,
                    available_at: at,
                    source_sha256: hash.to_owned(),
                };
                Some(spec.settlement(&fixing, at)?)
            }
        };
        Ok(FuturesClearingMark {
            instrument: format!("{}-SPBFUT.MOEX", contract.secid).parse()?,
            terms_id: contract.terms_id.clone(),
            source_sha256: hash.to_owned(),
            available_at: at,
            price: self.settl_price,
            formula: contract.formula,
            perpetual,
        })
    }
}

/// Convert the complete projection of a committed gateway snapshot to a native session.
/// The receipt is the earliest usable time. This does not reconstruct positions held
/// at an earlier economic cutoff or authenticate the transport.
///
/// # Errors
/// Returns an error if the digest, session, clocks, contract or settlement disagree.
pub fn read_futures_clearing(
    archive: &[u8],
    expected: &str,
    bindings_json: &str,
    as_of: UnixNanos,
) -> anyhow::Result<FuturesClearingSession> {
    anyhow::ensure!(
        archive.len() <= 4_194_304 && bindings_json.len() <= 4_194_304,
        "oversized clearing input"
    );
    anyhow::ensure!(
        digest(archive) == expected,
        "clearing archive checksum mismatch"
    );
    let bindings: Bindings = serde_json::from_str(bindings_json)?;
    let snapshot: Snapshot = serde_json::from_slice(archive)?;
    snapshot.validate(&bindings, as_of)?;
    let mut rows = BTreeMap::new();
    let mut names = BTreeSet::new();

    for row in &snapshot.fut_sess_settl {
        anyhow::ensure!(
            row.sess_id == bindings.sess_id
                && row.date_clr == bindings.date_clr
                && names.insert(&row.isin)
                && rows.insert(row.isin_id, row).is_none(),
            "duplicate or mismatched clearing row"
        );
    }
    let at = snapshot.received_ns;
    let mut marks = Vec::with_capacity(rows.len());

    for contract in &bindings.instruments {
        let row = rows
            .remove(&contract.isin_id)
            .context("missing clearing instrument")?;
        marks.push(row.mark(contract, bindings.trade_date, at, expected)?);
    }
    let session = FuturesClearingSession {
        id: format!("FORTS_CLR_REPL-{}", bindings.sess_id),
        at,
        marks,
    };
    session.validate()?;
    Ok(session)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    const AT: u64 = 1_750_060_000_000_000_000;

    fn sample() -> (Value, Value) {
        let bindings = json!({
            "sess_id": 321,
            "trade_date": "2025-06-16",
            "date_clr": "2025-06-16",
            "instruments": [{
                "isin_id": 101, "isin": "SBERF", "secid": "SBERF", "terms_id": "perp",
                "formula": "PriceDifferenceCurrentPointValue",
                "contract": {"perpetual": {
                    "secid": "SBERF", "from": "2025-06-01", "till": "2025-06-30",
                    "units_per_contract": 100, "midpoint": "reject",
                    "available_at": AT - 100, "source_sha256": "a".repeat(64)
                }}
            },{
                "isin_id": 102, "isin": "SBRF-9.25", "secid": "SRU5", "terms_id": "dated",
                "formula": "PriceDifferenceCurrentPointValue", "contract": "dated"
            }]
        });
        let data = json!({
            "stream": "FORTS_CLR_REPL", "received_ns": AT,
            "sys_events": {
                "event_id": 789, "sess_id": 321, "event_type": 3,
                "message":"clearing_data_ready", "server_time_ns": AT-1
            },
            "fut_sess_settl": [{
                "isin_id": 102, "isin": "SBRF-9.25", "sess_id": 321,
                "date_clr":"2025-06-16", "settl_price":"31020",
                "swap_rate":"0", "index_div":"0"
            },{
                "isin_id": 101, "isin": "SBERF", "sess_id": 321,
                "date_clr":"2025-06-16", "settl_price":"307.20",
                "swap_rate":"-0.12340", "index_div":"0"
            }]
        });
        (bindings, data)
    }

    fn decode(bindings: &Value, snapshot: &Value) -> anyhow::Result<FuturesClearingSession> {
        let raw = serde_json::to_vec(snapshot)?;
        read_futures_clearing(&raw, &digest(&raw), &bindings.to_string(), AT.into())
    }

    #[rstest::rstest]
    fn join_by_identity_and_preserve_receipt_time() {
        let (bindings, data) = sample();
        let session = decode(&bindings, &data).unwrap();
        assert_eq!(session.at, UnixNanos::from(AT));
        assert_eq!(session.marks[0].instrument.to_string(), "SBERF-SPBFUT.MOEX");
        assert_eq!(
            session.marks[0].perpetual.as_ref().unwrap().funding_kopecks,
            -1234
        );
        assert!(session.marks[1].perpetual.is_none());
        let raw = serde_json::to_vec(&data).unwrap();
        assert!(
            read_futures_clearing(&raw, &digest(&raw), &bindings.to_string(), (AT - 1).into())
                .is_err()
        );
        assert!(
            read_futures_clearing(&raw, &"0".repeat(64), &bindings.to_string(), AT.into()).is_err()
        );
    }

    #[rstest::rstest]
    #[case("/stream", json!("FORTS_VM_REPL"))]
    #[case("/sys_events/event_type", json!(47))]
    #[case("/sys_events/message", json!("settlpricecalc_finished"))]
    #[case("/sys_events/sess_id", json!(322))]
    #[case("/sys_events/server_time_ns", json!(AT+1))]
    #[case("/fut_sess_settl/0/isin_id", json!(101))]
    #[case("/fut_sess_settl/0/isin", json!("SBRF-9.26"))]
    #[case("/fut_sess_settl/0/sess_id", json!(322))]
    #[case("/fut_sess_settl/0/swap_rate", json!("1"))]
    #[case("/fut_sess_settl/1/index_div", Value::Null)]
    #[case("/fut_sess_settl/1/swap_rate", json!(2))]
    #[case("/fut_sess_settl/1/swap_rate", json!("0.001234"))]
    #[case("/fut_sess_settl/1/date_clr", json!("2025-06-17"))]
    #[case("/fut_sess_settl/1/settl_price", json!("0"))]
    #[case("/fut_sess_settl", json!([]))]
    fn reject_invalid_publications(#[case] pointer: &str, #[case] change: Value) {
        let (bindings, mut data) = sample();
        *data.pointer_mut(pointer).unwrap() = change;
        assert!(decode(&bindings, &data).is_err());
    }
}

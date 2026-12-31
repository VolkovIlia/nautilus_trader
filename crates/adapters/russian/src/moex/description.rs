//! Contract units and execution currencies published in ISS security descriptions.

use std::collections::HashMap;

use anyhow::Context;
use jiff::{Timestamp, civil::Date, tz::TimeZone};
use nautilus_core::{Params, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    custom_data,
    data::{CustomDataTrait, DataType},
    identifiers::InstrumentId,
};
#[cfg(feature = "arrow")]
use nautilus_serialization::arrow_custom_data;
use rust_decimal::Decimal;
use serde::Deserialize;
use url::Url;

use super::{BASE, MAX_PAGE_BYTES, MoexFuturesSettlement, MoexIssClient, Table, daily, digest};
use crate::common::segment;

const DESCRIPTION: &[&str] = &[
    "name",
    "title",
    "value",
    "type",
    "sort_order",
    "is_hidden",
    "precision",
];
const BOARDS: &[&str] = &[
    "secid",
    "boardid",
    "title",
    "board_group_id",
    "market_id",
    "market",
    "engine_id",
    "engine",
    "is_traded",
    "decimals",
    "history_from",
    "history_till",
    "listed_from",
    "listed_till",
    "is_primary",
    "currencyid",
    "unit",
];

#[derive(Deserialize)]
struct Response {
    description: Table,
    boards: Table,
}

/// An RFUD security card. The contract lot and quotation text do not imply a tick value.
#[cfg_attr(
    feature = "arrow",
    arrow_custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")
)]
#[custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")]
pub struct MoexFuturesDescription {
    pub instrument_id: InstrumentId,
    pub asset_code: String,
    pub face_unit: String,
    pub quotation: String,
    #[custom_data_field(serde)]
    pub contract_lot: Decimal,
    pub listed_from: String,
    pub first_trade_date: String,
    pub last_trade_date: String,
    pub last_delivery_date: String,
    pub source_sha256: String,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

impl MoexFuturesDescription {
    pub(crate) fn trading_dates(&self, as_of: UnixNanos) -> anyhow::Result<(Date, Date)> {
        let first = self.first_trade_date.parse::<Date>()?;
        let last = self.last_trade_date.parse::<Date>()?;
        anyhow::ensure!(
            first <= last
                && first.to_string() == self.first_trade_date
                && last.to_string() == self.last_trade_date
                && self.instrument_id.to_string().ends_with("-SPBFUT.MOEX")
                && !self.ts_init.is_zero()
                && self.ts_event == self.ts_init
                && self.ts_init <= as_of
                && self.source_sha256.len() == 64
                && self
                    .source_sha256
                    .bytes()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
            "invalid or unavailable RFUD contract reference"
        );
        Ok((first, last))
    }

    pub(crate) fn check_dates(
        &self,
        from: Date,
        till: Date,
        as_of: UnixNanos,
    ) -> anyhow::Result<()> {
        let (first, last) = self.trading_dates(as_of)?;
        anyhow::ensure!(
            first <= from && from <= till && till <= last,
            "outside RFUD contract trading dates"
        );
        Ok(())
    }

    /// Check a half-open candle window in Moscow civil time.
    ///
    /// # Errors
    /// Returns an error if the reference is unavailable or the range crosses an issue boundary.
    pub fn check_bar_window(
        &self,
        from: Timestamp,
        to: Timestamp,
        as_of: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(from < to, "empty RFUD bar range");
        let zone = TimeZone::get("Europe/Moscow")?;
        let last = Timestamp::from_nanosecond(to.as_nanosecond() - 1)?;
        self.check_dates(
            from.to_zoned(zone.clone()).date(),
            last.to_zoned(zone).date(),
            as_of,
        )
    }

    /// Construct a daily strategy request for this issue at the strategy clock.
    ///
    /// # Errors
    /// Returns an error if the range is invalid or outside the visible contract.
    pub fn settlement_request(
        &self,
        from: Date,
        till: Date,
        as_of: UnixNanos,
    ) -> anyhow::Result<(DataType, Params)> {
        self.check_dates(from, till, as_of)?;
        let id = self.instrument_id.to_string();
        daily::validate(&id, from, till, as_of)?;
        let kind = DataType::new(MoexFuturesSettlement::type_name_static(), None, Some(id));
        let params = Params::new(
            [
                (
                    "trade_date_from".to_owned(),
                    serde_json::json!(from.to_string()),
                ),
                (
                    "trade_date_to".to_owned(),
                    serde_json::json!(till.to_string()),
                ),
            ]
            .into_iter()
            .collect(),
        );
        Ok((kind, params))
    }

    /// Decode an ISS security card at its original receipt time.
    ///
    /// # Errors
    /// Returns an error if identities disagree, fields repeat or terms are invalid.
    pub fn from_response(bytes: &[u8], received: UnixNanos, secid: &str) -> anyhow::Result<Self> {
        segment(secid)?;
        anyhow::ensure!(
            !received.is_zero() && bytes.len() <= MAX_PAGE_BYTES,
            "invalid ISS security receipt"
        );
        let Response {
            description,
            boards,
        } = serde_json::from_slice(bytes)?;
        anyhow::ensure!(
            description.columns == DESCRIPTION && boards.columns == BOARDS,
            "unexpected ISS description schema"
        );
        let mut listed_from = None;

        for row in boards.data {
            anyhow::ensure!(
                row.len() == BOARDS.len() && row[0] == secid,
                "unexpected ISS board identity"
            );

            if row[1] == "RFUD" {
                anyhow::ensure!(
                    listed_from.is_none()
                        && row[5] == "forts"
                        && row[7] == "futures"
                        && row[14] == 1,
                    "invalid RFUD listing"
                );
                listed_from = Some(
                    row[12]
                        .as_str()
                        .context("missing RFUD listing date")?
                        .parse::<Date>()?,
                );
            }
        }
        let mut fields = HashMap::new();

        for row in &description.data {
            anyhow::ensure!(
                row.len() == DESCRIPTION.len(),
                "invalid ISS description row"
            );
            let name = row[0].as_str().context("missing ISS field name")?;
            anyhow::ensure!(
                fields.insert(name, &row[2]).is_none(),
                "duplicate ISS security field"
            );
        }
        let field = |key: &str| {
            fields
                .get(key)
                .and_then(|v| v.as_str())
                .filter(|v| !v.trim().is_empty())
                .with_context(|| format!("missing ISS security field {key}"))
        };
        anyhow::ensure!(
            field("SECID")? == secid
                && field("GROUP")? == "futures_forts"
                && field("TYPE")? == "futures",
            "expected RFUD security"
        );
        let face = field("FACEUNIT")?;
        let lot = Decimal::from_str_exact(field("LOTSIZE")?)?;
        let first = field("FRSTTRADE")?.parse::<Date>()?;
        let last = field("LSTTRADE")?.parse::<Date>()?;
        let delivery = field("LSTDELDATE")?.parse::<Date>()?;
        anyhow::ensure!(
            face.len() == 3
                && face.bytes().all(|c| c.is_ascii_uppercase())
                && lot > Decimal::ZERO
                && first <= last
                && last <= delivery,
            "invalid RFUD security terms"
        );
        Ok(Self {
            instrument_id: format!("{secid}-SPBFUT.MOEX").parse()?,
            asset_code: field("ASSETCODE")?.to_owned(),
            face_unit: face.to_owned(),
            quotation: field("UNIT")?.to_owned(),
            contract_lot: lot,
            listed_from: listed_from.context("missing RFUD board")?.to_string(),
            first_trade_date: first.to_string(),
            last_trade_date: last.to_string(),
            last_delivery_date: delivery.to_string(),
            source_sha256: digest(bytes),
            ts_event: received,
            ts_init: received,
        })
    }
}

impl MoexIssClient {
    /// Fetch the current RFUD security card, retaining the original quotation text.
    ///
    /// # Errors
    /// Returns an error if the identifier, transport or card is invalid.
    pub async fn futures_description(&self, secid: &str) -> anyhow::Result<MoexFuturesDescription> {
        segment(secid)?;
        let mut url = Url::parse(&format!("{BASE}securities/{secid}.json"))?;
        url.query_pairs_mut()
            .append_pair("iss.meta", "off")
            .append_pair("iss.only", "description,boards");
        let response = self.get_page(&url).await?;
        MoexFuturesDescription::from_response(
            &response.body,
            get_atomic_clock_realtime().get_time_ns(),
            secid,
        )
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::{Value, json};

    use super::*;

    fn page() -> Value {
        let fields = [
            ("SECID", "APM7"),
            ("GROUP", "futures_forts"),
            ("TYPE", "futures"),
            ("ASSETCODE", "SAP"),
            ("FACEUNIT", "USD"),
            ("UNIT", "USD per receipt"),
            ("LOTSIZE", "1"),
            ("FRSTTRADE", "2026-12-14"),
            ("LSTTRADE", "2027-06-18"),
            ("LSTDELDATE", "2027-06-18"),
        ];
        let rows: Vec<_> = fields
            .into_iter()
            .map(|(key, value)| json!([key, null, value, null, null, null, null]))
            .collect();
        json!({
            "description":{"columns":DESCRIPTION,"data":rows},
            "boards":{"columns":BOARDS,"data":[["APM7","RFUD",null,45,22,"forts",4,"futures",1,2,null,null,"2026-12-13",null,1,null,"P"]]}
        })
    }

    fn decode(body: &Value) -> anyhow::Result<MoexFuturesDescription> {
        MoexFuturesDescription::from_response(&serde_json::to_vec(body)?, 10.into(), "APM7")
    }

    #[rstest]
    fn contract_scope_checks_visibility_and_half_open_moscow_windows() {
        let card = decode(&page()).unwrap();
        let start = "2026-12-13T21:00:00Z".parse::<Timestamp>().unwrap();
        let end = "2027-06-18T21:00:00Z".parse::<Timestamp>().unwrap();
        let before = Timestamp::from_nanosecond(start.as_nanosecond() - 1).unwrap();
        let after = Timestamp::from_nanosecond(end.as_nanosecond() + 1).unwrap();
        assert!(card.check_bar_window(start, end, 10.into()).is_ok());
        assert!(card.check_bar_window(before, end, 10.into()).is_err());
        assert!(card.check_bar_window(start, after, 10.into()).is_err());
        assert!(card.check_bar_window(start, start, 10.into()).is_err());
        assert!(card.check_bar_window(start, end, 9.into()).is_err());
        let day = "2026-12-14".parse::<Date>().unwrap();
        let at = 1_800_000_000_000_000_000_u64.into();
        let (kind, params) = card.settlement_request(day, day, at).unwrap();
        assert_eq!(kind.identifier(), Some("APM7-SPBFUT.MOEX"));
        assert_eq!(params.get_str("trade_date_from"), Some("2026-12-14"));
        assert!(
            card.settlement_request("2026-12-13".parse().unwrap(), day, at)
                .is_err()
        );
    }

    #[rstest]
    fn verify_card_and_reject_ambiguous_or_malformed_terms() {
        let valid = page();
        let card = decode(&valid).unwrap();
        assert_eq!(card.instrument_id.to_string(), "APM7-SPBFUT.MOEX");
        assert_eq!(card.contract_lot, Decimal::ONE);
        assert_eq!(card.listed_from, "2026-12-13");
        assert_eq!(card.first_trade_date, "2026-12-14");
        assert_eq!(card.face_unit, "USD");
        assert_eq!(card.ts_event, card.ts_init);

        for table in ["description", "boards"] {
            let mut changed = page();
            changed[table]["data"]
                .as_array_mut()
                .unwrap()
                .push(valid[table]["data"][0].clone());
            assert!(decode(&changed).is_err());
        }

        for (index, bad) in [
            (0, "APM6"),
            (1, "options"),
            (2, "bond"),
            (4, "usd"),
            (5, " "),
            (6, "0"),
            (7, "2028-01-01"),
            (9, "2026-01-01"),
        ] {
            let mut changed = page();
            changed["description"]["data"][index][2] = json!(bad);
            assert!(decode(&changed).is_err());
        }

        for (index, bad) in [
            (0, json!("APM6")),
            (1, json!("ROPD")),
            (5, json!("options")),
            (7, json!("stock")),
            (12, json!(null)),
            (14, json!(0)),
        ] {
            let mut changed = page();
            changed["boards"]["data"][0][index] = bad;
            assert!(decode(&changed).is_err());
        }
    }
}

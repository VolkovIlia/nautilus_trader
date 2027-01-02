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
use nautilus_network::http::HttpResponse;
#[cfg(feature = "arrow")]
use nautilus_serialization::arrow_custom_data;
use rust_decimal::Decimal;
use serde::Deserialize;
use url::Url;

use super::{
    BASE, MAX_PAGE_BYTES, MoexFuturesSettlement, MoexIssClient, MoexOptionSettlement, Table, daily,
    digest,
};
use crate::common::segment;

const ISS_PREMIUM: &str =
    "\u{41f}\u{440}\u{435}\u{43c}\u{438}\u{430}\u{43b}\u{44c}\u{43d}\u{44b}\u{439}";
const ISS_EUROPEAN: &str =
    "\u{415}\u{432}\u{440}\u{43e}\u{43f}\u{435}\u{439}\u{441}\u{43a}\u{438}\u{439}";
const ISS_CASH_SETTLED: &str = "\u{420}\u{430}\u{441}\u{447}\u{435}\u{442}\u{43d}\u{44b}\u{439}";

const ISS_USD_PER_BARREL: &str = "\u{432} \u{434}\u{43e}\u{43b}\u{43b}\u{430}\u{440}\u{430}\u{445} \u{421}\u{428}\u{410} \u{437}\u{430} 1 \u{431}\u{430}\u{440}\u{440}\u{435}\u{43b}\u{44c}";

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

impl Response {
    fn parse(bytes: &[u8], received: UnixNanos, secid: &str) -> anyhow::Result<Self> {
        segment(secid)?;
        anyhow::ensure!(
            !received.is_zero() && bytes.len() <= MAX_PAGE_BYTES,
            "invalid ISS security receipt"
        );
        let page: Self = serde_json::from_slice(bytes)?;
        anyhow::ensure!(
            page.description.columns == DESCRIPTION && page.boards.columns == BOARDS,
            "unexpected ISS description schema"
        );
        Ok(page)
    }

    fn fields(&self) -> anyhow::Result<HashMap<&str, &serde_json::Value>> {
        let mut fields = HashMap::new();

        for row in &self.description.data {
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
        Ok(fields)
    }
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

fn bar_dates(from: Timestamp, to: Timestamp) -> anyhow::Result<(Date, Date)> {
    let zone = TimeZone::get("Europe/Moscow")?;
    let last = Timestamp::from_nanosecond(to.as_nanosecond() - 1)?;
    Ok((
        from.to_zoned(zone.clone()).date(),
        last.to_zoned(zone).date(),
    ))
}

fn daily_request(
    instrument_id: InstrumentId,
    type_name: &str,
    from: Date,
    till: Date,
    as_of: UnixNanos,
) -> anyhow::Result<(DataType, Params)> {
    let id = instrument_id.to_string();
    daily::validate(&id, from, till, as_of)?;
    let kind = DataType::new(type_name, None, Some(id));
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
        let (first, last) = bar_dates(from, to)?;
        self.check_dates(first, last, as_of)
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
        daily_request(
            self.instrument_id,
            MoexFuturesSettlement::type_name_static(),
            from,
            till,
            as_of,
        )
    }

    /// Decode an ISS security card at its original receipt time.
    ///
    /// # Errors
    /// Returns an error if identities disagree, fields repeat or terms are invalid.
    pub fn from_response(bytes: &[u8], received: UnixNanos, secid: &str) -> anyhow::Result<Self> {
        let page = Response::parse(bytes, received, secid)?;
        let mut listed_from = None;

        for row in &page.boards.data {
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
        let fields = page.fields()?;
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
        let quotation = field("UNIT")?;
        let asset = field("ASSETCODE")?;
        // Historical Brent cards can state the quote currency only in UNIT.
        // This does not establish a settlement currency or tick value.
        let face = if asset == "BR" && quotation == ISS_USD_PER_BARREL {
            if fields.contains_key("FACEUNIT") {
                anyhow::ensure!(field("FACEUNIT")? == "USD", "conflicting Brent currency");
            }
            "USD"
        } else {
            field("FACEUNIT")?
        };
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
            asset_code: asset.to_owned(),
            face_unit: face.to_owned(),
            quotation: quotation.to_owned(),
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

/// A premium ROPD option card. Board coverage and contractual expiry are separate.
#[cfg_attr(
    feature = "arrow",
    arrow_custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")
)]
#[custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")]
pub struct MoexOptionDescription {
    pub instrument_id: InstrumentId,
    pub underlying_asset: String,
    pub option_type: String,
    #[custom_data_field(serde)]
    pub strike: Decimal,
    #[custom_data_field(serde)]
    pub contract_lot: Decimal,
    pub face_unit: String,
    pub is_traded: bool,
    pub listed_from: String,
    pub listed_till: String,
    pub first_trade_date: String,
    pub last_trade_date: String,
    pub last_delivery_date: String,
    pub expiration_time: String,
    pub source_sha256: String,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

impl MoexOptionDescription {
    pub(crate) fn coverage(&self, as_of: UnixNanos) -> anyhow::Result<(Date, Date)> {
        let start = self.listed_from.parse::<Date>()?;
        let end = self.listed_till.parse::<Date>()?;
        let last = self.last_trade_date.parse::<Date>()?;
        anyhow::ensure!(
            self.instrument_id.to_string().ends_with("-SPBOPT.MOEX")
                && self.first_trade_date.parse::<Date>()? <= start
                && start <= end
                && end <= last
                && last <= self.last_delivery_date.parse::<Date>()?
                && self.face_unit == "RUB"
                && self.contract_lot > Decimal::ZERO
                && self.strike > Decimal::ZERO
                && matches!(self.option_type.as_str(), "C" | "P")
                && self.ts_event == self.ts_init
                && !self.ts_init.is_zero()
                && self.ts_init <= as_of
                && self.source_sha256.len() == 64
                && self
                    .source_sha256
                    .bytes()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
            "invalid or unavailable ROPD option description"
        );
        segment(&self.underlying_asset)?;
        self.expiration_time.parse::<jiff::civil::Time>()?;
        Ok((start, end))
    }

    pub(crate) fn check_dates(
        &self,
        from: Date,
        till: Date,
        as_of: UnixNanos,
    ) -> anyhow::Result<()> {
        let (first, last) = self.coverage(as_of)?;
        anyhow::ensure!(
            first <= from && from <= till && till <= last,
            "outside ROPD listing dates"
        );
        Ok(())
    }

    pub(crate) fn check_refresh(&self, row: &Self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.instrument_id == row.instrument_id
                && self.underlying_asset == row.underlying_asset
                && self.option_type == row.option_type
                && self.strike == row.strike
                && self.contract_lot == row.contract_lot
                && self.face_unit == row.face_unit
                && self.first_trade_date == row.first_trade_date
                && self.last_trade_date == row.last_trade_date
                && self.last_delivery_date == row.last_delivery_date
                && self.expiration_time == row.expiration_time
                && self.listed_from == row.listed_from
                && self.listed_till <= row.listed_till
                && self.ts_init <= row.ts_init,
            "ROPD description changed contract or regressed"
        );
        Ok(())
    }

    /// Check a half-open candle window in the published Moscow listing interval.
    ///
    /// # Errors
    /// Returns an error if the reference is unavailable or the range crosses an issue boundary.
    pub fn check_bar_window(
        &self,
        from: Timestamp,
        to: Timestamp,
        as_of: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(from < to, "empty ROPD bar range");
        let (first, last) = bar_dates(from, to)?;
        self.check_dates(first, last, as_of)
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
        daily_request(
            self.instrument_id,
            MoexOptionSettlement::type_name_static(),
            from,
            till,
            as_of,
        )
    }

    /// Decode a cash-settled European premium option with its published ROPD coverage.
    ///
    /// # Errors
    /// Returns an error if the security or board terms are inconsistent or unsupported.
    pub fn from_response(bytes: &[u8], received: UnixNanos, secid: &str) -> anyhow::Result<Self> {
        let page = Response::parse(bytes, received, secid)?;
        let fields = page.fields()?;
        let field = |key: &str| {
            fields
                .get(key)
                .and_then(|v| v.as_str())
                .filter(|v| !v.trim().is_empty())
                .with_context(|| format!("missing ISS security field {key}"))
        };
        anyhow::ensure!(
            field("SECID")? == secid
                && field("GROUP")? == "futures_options"
                && matches!(
                    field("TYPE")?,
                    "option" | "option_on_shares" | "option_on_currency"
                )
                && field("MARGINSTYLE")? == ISS_PREMIUM
                && field("EXECTYPE")? == ISS_EUROPEAN
                && field("SETTLETYPE")? == ISS_CASH_SETTLED,
            "expected a European premium ROPD option"
        );
        let mut listing = None;

        for row in &page.boards.data {
            anyhow::ensure!(
                row.len() == BOARDS.len() && row[0] == secid,
                "unexpected ISS board identity"
            );

            if row[1] == "ROPD" {
                anyhow::ensure!(
                    listing.is_none() && row[5] == "options" && row[7] == "futures" && row[14] == 1,
                    "invalid ROPD listing"
                );
                listing = Some(row);
            }
        }
        let row = listing.context("missing ROPD board")?;
        let card = Self {
            instrument_id: format!("{secid}-SPBOPT.MOEX").parse()?,
            underlying_asset: field("UNDERLYINGASSET")?.to_owned(),
            option_type: field("OPTIONTYPE")?.to_owned(),
            strike: Decimal::from_str_exact(field("STRIKE")?)?,
            contract_lot: Decimal::from_str_exact(field("LOTSIZE")?)?,
            face_unit: field("FACEUNIT")?.to_owned(),
            is_traded: match row[8].as_u64() {
                Some(1) => true,
                Some(0) => false,
                _ => anyhow::bail!("invalid ROPD trading flag"),
            },
            listed_from: row[12]
                .as_str()
                .context("missing ROPD listing start")?
                .to_owned(),
            listed_till: row[13]
                .as_str()
                .context("missing ROPD listing end")?
                .to_owned(),
            first_trade_date: field("FRSTTRADE")?.to_owned(),
            last_trade_date: field("LSTTRADE")?.to_owned(),
            last_delivery_date: field("LSTDELDATE")?.to_owned(),
            expiration_time: field("EXPIRATION_TIME")?.to_owned(),
            source_sha256: digest(bytes),
            ts_event: received,
            ts_init: received,
        };
        card.coverage(received)?;
        Ok(card)
    }
}

impl MoexIssClient {
    /// Fetch the current RFUD security card, retaining the original quotation text.
    ///
    /// # Errors
    /// Returns an error if the identifier, transport or card is invalid.
    pub async fn futures_description(&self, secid: &str) -> anyhow::Result<MoexFuturesDescription> {
        let (response, received) = self.security_description(secid).await?;
        MoexFuturesDescription::from_response(&response.body, received, secid)
    }

    /// Fetch one ROPD premium option card including inactive listings.
    ///
    /// # Errors
    /// Returns an error if the identifier, transport or card is invalid.
    pub async fn option_description(&self, secid: &str) -> anyhow::Result<MoexOptionDescription> {
        let (response, received) = self.security_description(secid).await?;
        MoexOptionDescription::from_response(&response.body, received, secid)
    }

    async fn security_description(&self, secid: &str) -> anyhow::Result<(HttpResponse, UnixNanos)> {
        segment(secid)?;
        let mut url = Url::parse(&format!("{BASE}securities/{secid}.json"))?;
        url.query_pairs_mut()
            .append_pair("iss.meta", "off")
            .append_pair("iss.only", "description,boards");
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
    fn option_card_rejects_conflicting_board_and_terms() {
        let mut body = page();
        let fields = [
            ("SECID", "GK80CM7B"),
            ("GROUP", "futures_options"),
            ("TYPE", "option_on_shares"),
            ("MARGINSTYLE", ISS_PREMIUM),
            ("EXECTYPE", ISS_EUROPEAN),
            ("SETTLETYPE", ISS_CASH_SETTLED),
            ("UNDERLYINGASSET", "GMKN"),
            ("OPTIONTYPE", "P"),
            ("STRIKE", "80"),
            ("LOTSIZE", "10"),
            ("FACEUNIT", "RUB"),
            ("FRSTTRADE", "2026-12-29"),
            ("LSTTRADE", "2027-01-13"),
            ("LSTDELDATE", "2027-01-13"),
            ("EXPIRATION_TIME", "19:00:00"),
        ];
        body["description"]["data"] = Value::Array(
            fields
                .into_iter()
                .map(|(key, value)| json!([key, null, value, null, null, null, null]))
                .collect(),
        );
        body["boards"]["data"] = json!([[
            "GK80CM7B",
            "ROPD",
            null,
            35,
            24,
            "options",
            4,
            "futures",
            0,
            2,
            null,
            null,
            "2026-12-29",
            "2026-12-29",
            1,
            null,
            "P"
        ]]);
        let decode_card = |body: &Value| {
            MoexOptionDescription::from_response(
                &serde_json::to_vec(body).unwrap(),
                10.into(),
                "GK80CM7B",
            )
        };
        let card = decode_card(&body).unwrap();
        assert!(!card.is_traded);
        assert!(card.coverage(9.into()).is_err());
        assert_eq!(card.contract_lot, Decimal::TEN);

        let mut updated = card.clone();
        updated.is_traded = true;
        updated.listed_till = "2026-12-30".to_owned();
        card.check_refresh(&updated).unwrap();
        assert!(updated.check_refresh(&card).is_err());
        updated.strike += Decimal::ONE;
        assert!(card.check_refresh(&updated).is_err());
        updated.strike = card.strike;
        updated.underlying_asset = "OTHER".to_owned();
        assert!(card.check_refresh(&updated).is_err());

        for (index, bad) in [
            (0, "OTHER"),
            (3, "margin"),
            (7, "X"),
            (8, "0"),
            (10, "USD"),
            (14, "24:10:00"),
        ] {
            let mut changed = body.clone();
            changed["description"]["data"][index][2] = json!(bad);
            assert!(decode_card(&changed).is_err());
        }

        for (index, bad) in [
            (1, json!("RFUD")),
            (8, json!(2)),
            (13, json!("2026-12-28")),
            (14, json!(0)),
        ] {
            let mut changed = body.clone();
            changed["boards"]["data"][0][index] = bad;
            assert!(decode_card(&changed).is_err());
        }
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
    fn brent_card_requires_unambiguous_quote_currency() {
        let mut body = page();
        let data = &mut body["description"]["data"];
        data[3][2] = json!("BR");
        data[5][2] = json!(ISS_USD_PER_BARREL);
        data[4][2] = json!("RUB");
        assert!(decode(&body).is_err());

        body["description"]["data"]
            .as_array_mut()
            .unwrap()
            .remove(4);
        assert_eq!(decode(&body).unwrap().face_unit, "USD");
        body["description"]["data"][4][2] = json!("per barrel");
        assert!(decode(&body).is_err());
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

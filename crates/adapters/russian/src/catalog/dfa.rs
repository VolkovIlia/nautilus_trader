//! Digital financial asset reference data and data-only routing.

use std::collections::{HashMap, HashSet};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::{UnixNanos, datetime::try_datetime_to_unix_nanos};
use nautilus_model::{data::BarType, identifiers::InstrumentId, types::Price};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

use super::{CatalogIdentity, CatalogMoney, quotation};
use crate::{
    BarMapping,
    common::segment,
    market::MarketMapping,
    tbank::{InstrumentKind, TBankClient, interval},
};

/// Adapter-local data route for unlisted T-Bank DFAs.
pub const DFA_ROUTE: &str = "TBANK_DFA";

/// RUB digital financial asset. Catalog flags do not authorize execution.
#[derive(Clone, Debug)]
pub struct DfaListing {
    pub instrument_id: InstrumentId,
    pub uid: String,
    pub position_uid: String,
    pub name: String,
    pub kind: String,
    pub maturity_ns: UnixNanos,
    pub nominal_rub: Option<Decimal>,
    pub price_increment: Option<Decimal>,
    pub lot_size: u32,
    pub api_trade_available: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    #[serde(flatten)]
    identity: CatalogIdentity,
    position_uid: String,
    name: String,
    #[serde(rename = "type")]
    kind: String,
    maturity_date: Timestamp,
    currency: String,
    nominal: CatalogMoney,
    #[serde(deserialize_with = "quotation")]
    min_price_increment: Decimal,
    lot: u32,
    api_trade_available_flag: bool,
}

impl DfaListing {
    /// Decode a full Dfas response in broker order, including matured issues.
    ///
    /// # Errors
    /// Returns an error if terms or identities are invalid or ambiguous.
    pub fn from_catalog(response: Value) -> anyhow::Result<Vec<Self>> {
        #[derive(Deserialize)]
        struct Response {
            instruments: Vec<Row>,
        }
        let rows: Response = serde_json::from_value(response)?;
        let mut ids = HashSet::new();
        let mut uids = HashSet::new();
        let mut positions = HashSet::new();
        let mut listings = Vec::with_capacity(rows.instruments.len());
        for row in rows.instruments {
            let id = row.identity;
            segment(&id.uid)?;
            segment(&row.position_uid)?;
            segment(&id.ticker)?;
            anyhow::ensure!(
                id.class_code == "DFA"
                    && id.venue().is_empty()
                    && matches!(row.kind.as_str(), "debt_dfa" | "credit_portfolio_dfa"),
                "unexpected DFA identity"
            );
            let instrument_id = format!("{}-DFA.{DFA_ROUTE}", id.ticker).parse()?;
            anyhow::ensure!(
                ids.insert(instrument_id)
                    && uids.insert(id.uid.clone())
                    && positions.insert(row.position_uid.clone()),
                "ambiguous DFA identity"
            );
            anyhow::ensure!(
                row.currency.eq_ignore_ascii_case("RUB")
                    && (row.nominal.currency.eq_ignore_ascii_case("RUB")
                        || (row.nominal.currency.is_empty() && row.nominal.amount.is_zero()))
                    && row.nominal.amount >= Decimal::ZERO
                    && row.min_price_increment >= Decimal::ZERO
                    && row.lot > 0,
                "invalid RUB DFA terms for {instrument_id}"
            );
            listings.push(Self {
                instrument_id,
                uid: id.uid,
                position_uid: row.position_uid,
                name: row.name,
                kind: row.kind,
                maturity_ns: try_datetime_to_unix_nanos(row.maturity_date)?,
                nominal_rub: (!row.nominal.amount.is_zero())
                    .then(|| row.nominal.amount.normalize()),
                price_increment: (!row.min_price_increment.is_zero())
                    .then(|| row.min_price_increment.normalize()),
                lot_size: row.lot,
                api_trade_available: row.api_trade_available_flag,
            });
        }
        Ok(listings)
    }

    /// Build a data-client selection using current lot and price precision.
    ///
    /// # Errors
    /// Returns an error if the tick, instrument or bar specification is invalid.
    pub fn bar_mapping(&self, bar_type: BarType) -> anyhow::Result<(BarMapping, String)> {
        anyhow::ensure!(
            bar_type.instrument_id() == self.instrument_id,
            "DFA instrument mismatch"
        );
        let tick = self
            .price_increment
            .context("unknown DFA price increment")?;
        let price_precision = u8::try_from(tick.scale())?;
        anyhow::ensure!(
            tick > Decimal::ZERO
                && Price::from_decimal_dp(tick, price_precision)?.as_decimal() == tick,
            "invalid DFA tick"
        );
        let mapping = BarMapping {
            bar_type,
            price_precision,
            size_precision: 0,
            volume_multiplier: self.lot_size.into(),
        };
        interval(mapping.minutes()?)?;
        Ok((mapping, self.uid.clone()))
    }
}

impl TBankClient {
    /// Fetch current RUB DFA listings.
    ///
    /// # Errors
    /// Returns an error if the request fails or the catalog is invalid.
    pub async fn dfa_instruments(&self) -> anyhow::Result<Vec<DfaListing>> {
        DfaListing::from_catalog(self.instrument_catalog(InstrumentKind::Dfas).await?)
    }
}

pub(crate) fn verify(
    listings: &[DfaListing],
    selections: &[(BarMapping, &str)],
) -> anyhow::Result<()> {
    let index: HashMap<_, _> = listings
        .iter()
        .map(|listing| (listing.instrument_id, listing))
        .collect();

    for &(mapping, uid) in selections {
        let id = mapping.bar_type.instrument_id();
        let listing = index.get(&id).context("unknown DFA instrument")?;
        let (expected, expected_uid) = listing.bar_mapping(mapping.bar_type)?;
        anyhow::ensure!(
            MarketMapping::from_bar(mapping, uid)?
                == MarketMapping::from_bar(expected, &expected_uid)?,
            "DFA mapping conflicts with broker catalog for {id}"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::json;

    use super::*;

    fn issue() -> Value {
        json!({
            "uid":"issue-1","positionUid":"position-1","ticker":"NDM_TEST-07.28",
            "classCode":"DFA","type":"debt_dfa","name":"Issue",
            "currency":"RUB","maturityDate":"2028-07-01T00:00:00Z",
            "lot":3,"nominal":{"currency":"rub","units":"1000","nano":1},
            "minPriceIncrement":{"units":"0","nano":10_000_000},
            "apiTradeAvailableFlag":false
        })
    }

    #[rstest]
    fn dfa_connection_checks_current_identity_and_units() {
        let listings = DfaListing::from_catalog(json!({"instruments":[issue()]})).unwrap();
        let listing = &listings[0];
        assert_eq!(
            listing.nominal_rub,
            Some(Decimal::new(1_000_000_000_001, 9))
        );
        let bar_type = "NDM_TEST-07.28-DFA.TBANK_DFA-1-MINUTE-LAST-EXTERNAL"
            .parse()
            .unwrap();
        let (mapping, uid) = listing.bar_mapping(bar_type).unwrap();
        assert_eq!(mapping.price_precision, 2);
        assert_eq!(mapping.volume_multiplier, Decimal::from(3));
        verify(&listings, &[(mapping, &uid)]).unwrap();
        assert!(verify(&listings, &[(mapping, "wrong")]).is_err());
        assert!(verify(&[], &[(mapping, &uid)]).is_err());
        for changed in [
            BarMapping {
                price_precision: 3,
                ..mapping
            },
            BarMapping {
                size_precision: 1,
                ..mapping
            },
            BarMapping {
                volume_multiplier: Decimal::ONE,
                ..mapping
            },
        ] {
            assert!(verify(&listings, &[(changed, &uid)]).is_err());
        }
    }

    #[rstest]
    #[case("classCode",json!("TQBR"))]
    #[case("currency",json!("USD"))]
    #[case("exchange",json!("MOEX"))]
    #[case("lot",json!(0))]
    #[case("nominal",json!({"currency":"usd","units":"1","nano":0}))]
    #[case("minPriceIncrement",json!({"units":"0","nano":-1}))]
    fn dfa_rejects_invalid_catalog(#[case] field: &str, #[case] value: Value) {
        let mut row = issue();
        row[field] = value;
        assert!(DfaListing::from_catalog(json!({"instruments":[row]})).is_err());
    }

    #[rstest]
    #[case("ticker")]
    #[case("uid")]
    #[case("positionUid")]
    fn dfa_rejects_duplicate_identity(#[case] field: &str) {
        let mut other = issue();

        for key in ["ticker", "uid", "positionUid"] {
            if key != field {
                other[key] = json!("other");
            }
        }
        assert!(DfaListing::from_catalog(json!({"instruments":[issue(),other]})).is_err());
    }
}

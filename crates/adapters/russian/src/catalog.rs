//! Board-qualified reference identities for captured T-Bank catalogs.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Context;
use nautilus_model::identifiers::InstrumentId;
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize};

use crate::tbank::Quotation;

/// Current broker specifications. These are not dated execution terms.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all(deserialize = "camelCase"))]
pub struct CatalogSpecification {
    pub name: Option<String>,
    pub instrument_kind: Option<String>,
    pub position_uid: Option<String>,
    pub isin: Option<String>,
    pub currency: Option<String>,
    pub nominal: Option<CatalogMoney>,
    pub maturity_date: Option<String>,
    pub coupon_quantity_per_year: Option<i32>,
    pub basic_asset: Option<String>,
    pub basic_asset_position_uid: Option<String>,
    #[serde(default, deserialize_with = "optional_quotation")]
    pub basic_asset_size: Option<Decimal>,
    pub expiration_date: Option<String>,
    pub direction: Option<String>,
    pub style: Option<String>,
    pub payment_type: Option<String>,
    pub settlement_type: Option<String>,
    pub strike_price: Option<CatalogMoney>,
    pub buy_available_flag: Option<bool>,
    pub sell_available_flag: Option<bool>,
    #[serde(default)]
    pub index_composition: Vec<IndexMember>,
}

/// Amount and denomination as published in the reference catalog.
#[derive(Clone, Debug, Serialize)]
pub struct CatalogMoney {
    pub currency: String,
    pub amount: Decimal,
}

impl<'de> Deserialize<'de> for CatalogMoney {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Money {
            currency: String,
            #[serde(flatten)]
            value: Quotation,
        }
        let money = Money::deserialize(deserializer)?;
        Ok(Self {
            currency: money.currency,
            amount: money.value.decimal().map_err(serde::de::Error::custom)?,
        })
    }
}

/// One constituent with the exact broker weight, without renormalization.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all(deserialize = "camelCase"))]
pub struct IndexMember {
    pub uid: String,
    pub ticker: String,
    pub class_code: String,
    #[serde(deserialize_with = "quotation")]
    pub weight: Decimal,
}

fn quotation<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Decimal, D::Error> {
    Quotation::deserialize(deserializer)?
        .decimal()
        .map_err(serde::de::Error::custom)
}

fn optional_quotation<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Decimal>, D::Error> {
    Option::<Quotation>::deserialize(deserializer)?
        .map(|value| value.decimal().map_err(serde::de::Error::custom))
        .transpose()
}

/// Current broker identity. A successful lookup does not grant trading permission.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogIdentity {
    pub uid: String,
    pub figi: Option<String>,
    #[serde(default)]
    pub ticker: String,
    #[serde(default)]
    pub class_code: String,
    pub real_exchange: Option<String>,
    pub exchange: Option<String>,
}

// These aliases have no realExchange field. Only a pinned, board-qualified
// reference identity is eligible for the non-tradable index feed.
const MOEX_INDICES: [(&str, &str, &str); 2] = [
    (
        "IMOEX",
        "imoex_index",
        "4821c9aa-36e8-4743-b37c-861e58581b25",
    ),
    (
        "IMOEX2",
        "imoex_two_index",
        "83ef5122-e41e-4cf4-bbe4-b11a2b3f953e",
    ),
];

pub(crate) fn index_uid(id: InstrumentId) -> anyhow::Result<&'static str> {
    MOEX_INDICES
        .iter()
        .find(|(ticker, _, _)| {
            id.venue.as_str() == "MOEX" && id.symbol.as_str() == format!("{ticker}-TQBR")
        })
        .map(|(_, _, uid)| *uid)
        .context("unverified MOEX index identity")
}

impl CatalogIdentity {
    pub(crate) fn venue(&self) -> &str {
        let venue = self
            .real_exchange
            .as_deref()
            .or(self.exchange.as_deref())
            .unwrap_or_default();
        let venue = venue.strip_prefix("REAL_EXCHANGE_").unwrap_or(venue);
        // Broker feed aliases are scoped to the exact board and reference identity
        if self.real_exchange.is_none()
            && self.class_code == "TQBR"
            && MOEX_INDICES.contains(&(self.ticker.as_str(), venue, self.uid.as_str()))
        {
            "MOEX"
        } else {
            venue
        }
    }

    /// Returns a board-qualified native identifier.
    ///
    /// # Errors
    /// Returns an error if identity fields are missing or malformed.
    pub fn instrument_id(&self) -> anyhow::Result<InstrumentId> {
        let venue = self.venue();
        for field in [self.uid.as_str(), &self.ticker, &self.class_code, venue] {
            anyhow::ensure!(
                !field.is_empty() && field.trim() == field && !field.chars().any(char::is_control),
                "invalid reference identity"
            );
        }
        anyhow::ensure!(
            !venue.contains('.') && venue != "UNSPECIFIED" && !self.class_code.contains('.'),
            "invalid venue or board"
        );
        Ok(format!("{}-{}.{venue}", self.ticker, self.class_code).parse()?)
    }
}

/// A single catalog generation with collision-aware reverse lookups.
#[derive(Debug, Default)]
pub struct InstrumentCatalog {
    rows: BTreeMap<String, CatalogIdentity>,
    native: BTreeMap<InstrumentId, BTreeSet<String>>,
    tickers: BTreeMap<String, BTreeSet<String>>,
    figis: BTreeMap<String, BTreeSet<String>>,
}

impl InstrumentCatalog {
    /// Indexes one complete capture, retaining rows without a native mapping for audit.
    ///
    /// # Errors
    /// Returns an error if broker UIDs repeat or are invalid.
    pub fn new(rows: impl IntoIterator<Item = CatalogIdentity>) -> anyhow::Result<Self> {
        let mut catalog = Self::default();

        for row in rows {
            let uid = &row.uid;
            anyhow::ensure!(
                !uid.is_empty() && !uid.chars().any(|c| c.is_whitespace() || c.is_control()),
                "invalid catalog UID"
            );

            if let Ok(id) = row.instrument_id() {
                catalog.native.entry(id).or_default().insert(uid.clone());
            }

            if !row.ticker.is_empty() {
                catalog
                    .tickers
                    .entry(row.ticker.clone())
                    .or_default()
                    .insert(uid.clone());
            }

            if let Some(figi) = &row.figi
                && !figi.trim().is_empty()
            {
                catalog
                    .figis
                    .entry(figi.clone())
                    .or_default()
                    .insert(uid.clone());
            }
            anyhow::ensure!(
                catalog.rows.insert(uid.clone(), row).is_none(),
                "duplicate catalog UID"
            );
        }
        Ok(catalog)
    }

    /// Resolves a UID and checks that its native mapping is reversible.
    ///
    /// # Errors
    /// Returns an error if the UID lacks a unique native mapping.
    pub fn by_uid(&self, uid: &str) -> anyhow::Result<&CatalogIdentity> {
        let row = self.rows.get(uid).context("unknown broker UID")?;
        self.by_id(row.instrument_id()?)
    }

    /// Resolves a board-qualified identifier.
    ///
    /// # Errors
    /// Returns an error if the mapping is missing or ambiguous.
    pub fn by_id(&self, id: InstrumentId) -> anyhow::Result<&CatalogIdentity> {
        let candidates = self.native.get(&id).context("unknown instrument")?;
        anyhow::ensure!(
            candidates.len() == 1,
            "board-qualified instrument ID collision"
        );
        self.rows
            .get(candidates.first().context("missing UID")?)
            .context("missing catalog row")
    }

    /// Resolves a FIGI with optional broker board disambiguation.
    ///
    /// # Errors
    /// Returns an error if the mapping is missing or ambiguous.
    pub fn by_figi(&self, figi: &str, board: Option<&str>) -> anyhow::Result<&CatalogIdentity> {
        let candidates = self.figis.get(figi).context("unknown FIGI")?;
        self.unique_on_board(candidates, board, "FIGI")
    }

    /// Resolves an exact ticker within the catalog, optionally scoped to a board.
    ///
    /// # Errors
    /// Returns an error if the mapping is missing or ambiguous.
    pub fn by_ticker(&self, ticker: &str, board: Option<&str>) -> anyhow::Result<&CatalogIdentity> {
        let candidates = self.tickers.get(ticker).context("unknown ticker")?;
        self.unique_on_board(candidates, board, "ticker")
    }

    fn unique_on_board(
        &self,
        candidates: &BTreeSet<String>,
        board: Option<&str>,
        kind: &str,
    ) -> anyhow::Result<&CatalogIdentity> {
        let mut matches = candidates
            .iter()
            .filter(|uid| board.is_none_or(|value| self.rows[*uid].class_code == value));
        let uid = matches
            .next()
            .with_context(|| format!("unknown {kind} on board"))?;
        anyhow::ensure!(matches.next().is_none(), "ambiguous {kind}");
        self.by_uid(uid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(uid: &str, board: &str) -> CatalogIdentity {
        CatalogIdentity {
            uid: uid.to_owned(),
            figi: Some("FIGI".into()),
            ticker: "SBER".into(),
            class_code: board.into(),
            real_exchange: Some("REAL_EXCHANGE_MOEX".into()),
            exchange: None,
        }
    }

    #[rstest::rstest]
    fn resolves_only_unique_reversible_identities() {
        let catalog = InstrumentCatalog::new([row("a", "TQBR"), row("b", "TQTF")]).unwrap();
        assert!(catalog.by_figi("FIGI", None).is_err());
        assert_eq!(catalog.by_figi("FIGI", Some("TQBR")).unwrap().uid, "a");
        assert_eq!(
            catalog
                .by_uid("b")
                .unwrap()
                .instrument_id()
                .unwrap()
                .to_string(),
            "SBER-TQTF.MOEX"
        );
        assert!(catalog.by_figi("FIGI", Some("TQCB")).is_err());
        assert!(catalog.by_uid("c").is_err());
    }

    #[rstest::rstest]
    fn rejects_collisions_even_for_uid_lookups() {
        assert!(InstrumentCatalog::new([row("a", "A"), row("a", "B")]).is_err());
        let catalog = InstrumentCatalog::new([row("a", "A"), row("b", "A"), row("c", "")]).unwrap();
        for uid in ["a", "b", "c"] {
            assert!(catalog.by_uid(uid).is_err());
        }
    }

    #[rstest::rstest]
    fn index_subscription_uses_only_exact_catalog_aliases() {
        for (ticker, exchange, uid) in MOEX_INDICES {
            let mut reference = row(uid, "TQBR");
            reference.ticker = ticker.into();
            reference.real_exchange = None;
            reference.exchange = Some(exchange.into());
            assert_eq!(index_uid(reference.instrument_id().unwrap()).unwrap(), uid);
        }

        for id in ["IMOEX-TQBR.XNAS", "IMOEX-TQTF.MOEX", "SBER-TQBR.MOEX"] {
            assert!(index_uid(InstrumentId::from(id)).is_err());
        }
    }

    #[rstest::rstest]
    fn index_alias_requires_exact_reference_identity() {
        let mut index = row("4821c9aa-36e8-4743-b37c-861e58581b25", "TQBR");
        index.ticker = "IMOEX".into();
        index.real_exchange = None;
        index.exchange = Some("imoex_index".into());
        assert_eq!(
            index.instrument_id().unwrap().to_string(),
            "IMOEX-TQBR.MOEX"
        );
        index.uid = "different".into();
        assert_ne!(
            index.instrument_id().unwrap().to_string(),
            "IMOEX-TQBR.MOEX"
        );
    }

    #[rstest::rstest]
    fn preserves_strike_and_rejects_mixed_sign_weights() {
        let mut value = serde_json::json!({
            "strikePrice": {"units":"301","nano":1,"currency":"rub"},
            "basicAssetSize":{"units":"10"},
            "indexComposition":[{"ticker":"ABC","classCode":"TQBR","uid":"uid","weight":{"units":"1","nano":25}}]
        });
        let spec: CatalogSpecification = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(
            spec.strike_price.unwrap().amount,
            Decimal::new(301_000_000_001, 9)
        );
        assert_eq!(spec.basic_asset_size, Some(Decimal::TEN));
        assert_eq!(
            spec.index_composition[0].weight,
            Decimal::new(1_000_000_025, 9)
        );
        value["indexComposition"][0]["weight"]["nano"] = serde_json::json!(-1);
        assert!(serde_json::from_value::<CatalogSpecification>(value).is_err());
    }
}

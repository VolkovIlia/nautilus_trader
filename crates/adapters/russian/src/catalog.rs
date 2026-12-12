//! Board-qualified reference identities for captured T-Bank catalogs.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Context;
use nautilus_model::identifiers::InstrumentId;
use serde::Deserialize;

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

impl CatalogIdentity {
    /// Returns a board-qualified native identifier.
    ///
    /// # Errors
    /// Returns an error if identity fields are missing or malformed.
    pub fn instrument_id(&self) -> anyhow::Result<InstrumentId> {
        let venue = self
            .real_exchange
            .as_deref()
            .or(self.exchange.as_deref())
            .unwrap_or_default();
        let venue = venue.strip_prefix("REAL_EXCHANGE_").unwrap_or(venue);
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
        let mut matches = self
            .figis
            .get(figi)
            .context("unknown FIGI")?
            .iter()
            .filter(|uid| board.is_none_or(|value| self.rows[*uid].class_code == value));
        let uid = matches.next().context("unknown FIGI on board")?;
        anyhow::ensure!(matches.next().is_none(), "ambiguous FIGI");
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
}

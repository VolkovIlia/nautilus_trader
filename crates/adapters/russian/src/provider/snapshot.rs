//! Persist the original selection across restarts without refreshing publication times.

use super::*;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u8,
    entries: Vec<Entry>,
    terms: Vec<DatedTerms>,
    broker_fx_environment: Option<Environment>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    manifest: InstrumentManifest,
    catalog: Option<(UnixNanos, ListingDetails)>,
    live_pin: Option<ListingDetails>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Archive {
    selection: Snapshot,
    sha256: String,
}

impl TBankInstrumentUniverse {
    /// Save a credential-free selection with the original terms and broker identity checks.
    /// Keep this snapshot alongside the matching order journal and native cache.
    ///
    /// # Errors
    /// Returns an error if live references cannot be read or the selection cannot be encoded.
    pub fn snapshot_json(&self) -> anyhow::Result<String> {
        let pins = self
            .live_details
            .lock()
            .map_err(|_| anyhow::anyhow!("T-Bank live reference lock poisoned"))?;
        let entries = self
            .manifests
            .iter()
            .map(|manifest| {
                let id = manifest.mapping.instrument;
                Entry {
                    manifest: manifest.clone(),
                    catalog: self.listing_details.get(&id).cloned(),
                    live_pin: pins.get(&id).cloned(),
                }
            })
            .collect();
        drop(pins);
        let selection = Snapshot {
            version: 1,
            entries,
            terms: self.book.ordered_versions(),
            broker_fx_environment: self.broker_fx_environment,
        };
        let sha256 = evidence_digest(&serde_json::to_vec(&selection)?);
        Ok(serde_json::to_string(&Archive { selection, sha256 })?)
    }

    /// Restore a trusted selection offline. The checksum detects accidental changes.
    /// Live clients still authenticate definitions and enforce term validity on use.
    ///
    /// # Errors
    /// Returns an error if the snapshot version, checksum, identities or publications are invalid.
    pub fn from_snapshot_json(snapshot: &str) -> anyhow::Result<Self> {
        let Archive { selection, sha256 } = serde_json::from_str(snapshot)?;
        anyhow::ensure!(
            selection.version == 1,
            "unsupported provider snapshot version"
        );
        anyhow::ensure!(
            sha256 == evidence_digest(&serde_json::to_vec(&selection)?),
            "provider snapshot checksum mismatch"
        );
        let book = Arc::new(TermsBook::new(selection.terms)?);
        let mut manifests = Vec::with_capacity(selection.entries.len());
        let mut details = HashMap::new();
        let mut pins = HashMap::new();

        for entry in selection.entries {
            let id = entry.manifest.mapping.instrument;
            if let Some((at, listing)) = entry.catalog {
                book.resolve(id, at, at)?;

                if let Some(figi) = &listing.figi {
                    segment(figi)?;
                }
                details.insert(id, (at, listing));
            }

            if let Some(pin) = entry.live_pin {
                pins.insert(id, pin);
            }
            manifests.push(entry.manifest);
        }
        anyhow::ensure!(
            (details.is_empty() && selection.broker_fx_environment.is_none())
                || (details.len() == manifests.len() && pins.is_empty()),
            "inconsistent provider snapshot origin"
        );
        let mut universe = Self::from_selection(manifests, book, details)?;
        universe.live_details = Arc::new(Mutex::new(pins));
        universe.broker_fx_environment = selection.broker_fx_environment;
        Ok(universe)
    }
}

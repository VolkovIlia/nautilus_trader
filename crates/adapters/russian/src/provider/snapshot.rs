//! Persist the original selection across restarts without refreshing publication times.

use super::*;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u8,
    entries: Vec<Entry>,
    terms: Vec<DatedTerms>,
    broker_fx_environment: Option<Environment>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    iss_fx_bonds: Vec<InstrumentId>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    manifest: InstrumentManifest,
    catalog: Option<(UnixNanos, ListingDetails)>,
    live_pin: Option<ListingDetails>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    iss_rub_principal: Option<accrual::RubPrincipal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    derivative_source: Option<Arc<str>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Archive {
    selection: Snapshot,
    sha256: String,
}

impl TBankInstrumentUniverse {
    /// Compose an ordered catalog from independently observed listings.
    /// Each selection retains its original identity, observation time and all
    /// dated publications. Use `None` to include a complete catalog.
    ///
    /// The result inherits any broker FX environment restriction, even when
    /// selecting only part of a catalog. Explicit manifests lack catalog evidence.
    ///
    /// # Errors
    /// Returns an error if selections are empty or overlap, catalog evidence is
    /// missing, FX environments conflict or terms are invalid.
    pub fn from_catalogs(catalogs: &[(&Self, Option<&[InstrumentId]>)]) -> anyhow::Result<Self> {
        let mut manifests = Vec::new();
        let mut details = HashMap::new();
        let mut derivative_sources = HashMap::new();
        let mut terms = Vec::new();
        let mut environment = None;
        let mut iss_fx_bonds = HashSet::new();
        let mut iss_rub_bonds = HashMap::new();

        for &(catalog, ids) in catalogs {
            let selected = catalog.select(ids, None)?;
            let book = catalog.current_book();
            anyhow::ensure!(!selected.is_empty(), "empty catalog selection");

            if let Some(env) = catalog.broker_fx_environment {
                anyhow::ensure!(
                    environment.is_none_or(|previous| previous == env),
                    "conflicting broker FX environments"
                );
                environment = Some(env);
            }

            for manifest in selected {
                let id = manifest.mapping.instrument;
                let listing = catalog
                    .listing_details
                    .get(&id)
                    .context("catalog observation required")?;
                anyhow::ensure!(
                    details.insert(id, listing.clone()).is_none(),
                    "overlapping catalog selections for {id}"
                );

                if let Some(source) = catalog.derivative_sources.get(&id) {
                    derivative_sources.insert(id, Arc::clone(source));
                }

                if catalog.iss_fx_bonds.contains(&id) {
                    iss_fx_bonds.insert(id);
                }

                if let Some(principal) = catalog.iss_rub_bonds.get(&id) {
                    iss_rub_bonds.insert(id, principal.clone());
                }
                terms.extend(book.publications(id).cloned());
                manifests.push(manifest.clone());
            }
        }

        let book = Arc::new(TermsBook::new(terms)?);
        let mut universe = Self::from_selection(manifests, book, details)?;
        universe.broker_fx_environment = environment;
        universe.iss_fx_bonds = iss_fx_bonds;
        universe.iss_rub_bonds = iss_rub_bonds;
        universe.derivative_sources = derivative_sources;
        Ok(universe)
    }

    /// Save a credential-free selection with the original terms and broker identity checks.
    /// Keep this snapshot alongside the matching order journal and native cache.
    ///
    /// # Errors
    /// Returns an error if live references cannot be read or the selection cannot be encoded.
    pub fn snapshot_json(&self) -> anyhow::Result<String> {
        let pins = self.live_details.lock()?;
        let entries = self
            .manifests
            .iter()
            .map(|manifest| {
                let id = manifest.mapping.instrument;
                Entry {
                    manifest: manifest.clone(),
                    catalog: self.listing_details.get(&id).cloned(),
                    live_pin: self.live_details.get(self.positions[&id]).cloned(),
                    iss_rub_principal: self.iss_rub_bonds.get(&id).cloned(),
                    derivative_source: self.derivative_sources.get(&id).cloned(),
                }
            })
            .collect();
        drop(pins);
        let selection = Snapshot {
            version: if !self.derivative_sources.is_empty() {
                4
            } else if !self.iss_rub_bonds.is_empty() {
                3
            } else if !self.iss_fx_bonds.is_empty() {
                2
            } else {
                1
            },
            iss_fx_bonds: self
                .manifests
                .iter()
                .map(|m| m.mapping.instrument)
                .filter(|id| self.iss_fx_bonds.contains(id))
                .collect(),
            entries,
            terms: self.current_book().ordered_versions(),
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
            matches!(
                (
                    selection.version,
                    selection
                        .entries
                        .iter()
                        .any(|entry| entry.derivative_source.is_some()),
                    selection.iss_fx_bonds.is_empty(),
                    selection
                        .entries
                        .iter()
                        .any(|entry| entry.iss_rub_principal.is_some())
                ),
                (1, false, true, false)
                    | (2, false, false, false)
                    | (3, false, _, true)
                    | (4, true, _, _)
            ),
            "unsupported provider snapshot version"
        );
        anyhow::ensure!(
            sha256 == evidence_digest(&serde_json::to_vec(&selection)?),
            "provider snapshot checksum mismatch"
        );
        let book = Arc::new(TermsBook::new(selection.terms)?);
        let mut manifests = Vec::with_capacity(selection.entries.len());
        let mut details = HashMap::new();
        let mut derivative_sources = HashMap::new();
        let mut pins = HashMap::new();
        let mut iss_rub_bonds = HashMap::new();

        for entry in selection.entries {
            let id = entry.manifest.mapping.instrument;
            for details in entry
                .catalog
                .as_ref()
                .map(|(_, details)| details)
                .into_iter()
                .chain(entry.live_pin.as_ref())
            {
                let family = entry.manifest.family;
                anyhow::ensure!(
                    (details.futures_type.is_none() || family == InstrumentFamily::Future)
                        && (matches!(family, InstrumentFamily::Future | InstrumentFamily::Option)
                            || (details.last_trade.is_none()
                                && details.underlying_position.is_none())),
                    "derivative evidence conflicts with snapshot family"
                );

                for identity in [&details.futures_type, &details.underlying_position]
                    .into_iter()
                    .flatten()
                {
                    validate_identity(identity)?;
                }

                if let Some(last) = details.last_trade {
                    DerivativeTradingWindow::new(
                        entry
                            .manifest
                            .expected_activation
                            .context("missing derivative activation")?,
                        last,
                        entry
                            .manifest
                            .expected_expiry
                            .context("missing derivative expiry")?,
                    )?;
                }
            }

            if let Some(principal) = entry.iss_rub_principal {
                let (at, _) = entry
                    .catalog
                    .as_ref()
                    .context("missing ISS RUB bond catalog")?;
                let money = book.resolve(id, *at, *at)?.money;

                if let accrual::RubPrincipal::Amortization { payments_sha256 }
                | accrual::RubPrincipal::IndexedSchedule { payments_sha256 } = &principal
                {
                    anyhow::ensure!(
                        payments_sha256.len() == 64
                            && payments_sha256.bytes().all(|b| b.is_ascii_hexdigit()),
                        "invalid ISS repayment digest"
                    );
                }
                anyhow::ensure!(
                    entry.manifest.family == InstrumentFamily::Bond
                        && money.currency == Currency::RUB()
                        && matches!(money.quotation, QuoteConvention::CleanPercent { nominal_currency, nominal_fx: None, .. } if nominal_currency == money.currency),
                    "invalid ISS RUB bond selection"
                );
                iss_rub_bonds.insert(id, principal);
            }

            if let Some(source) = entry.derivative_source {
                let (at, details) = entry
                    .catalog
                    .as_ref()
                    .context("missing derivative catalog")?;
                let term = book.resolve(id, *at, *at)?;
                anyhow::ensure!(
                    matches!(
                        entry.manifest.family,
                        InstrumentFamily::Future | InstrumentFamily::Option
                    ) && term.source_sha256 == evidence_digest(source.as_bytes()),
                    "derivative catalog source mismatch"
                );
                let row: Value = serde_json::from_str(&source)?;
                anyhow::ensure!(
                    serde_json::to_string(&row)? == source.as_ref()
                        && listing_details(entry.manifest.family, &row)? == *details,
                    "inconsistent derivative catalog source"
                );
                entry
                    .manifest
                    .verify_reference(json!({"instrument":row}), &book, *at)?;
                derivative_sources.insert(id, source);
            }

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
        for id in selection.iss_fx_bonds {
            let manifest = universe.manifest(&id)?;
            let (at, _) = universe
                .listing_details
                .get(&id)
                .context("missing ISS FX bond catalog")?;
            let money = universe.book.resolve(id, *at, *at)?.money;
            anyhow::ensure!(
                manifest.family == InstrumentFamily::Bond
                    && money.currency == Currency::RUB()
                    && matches!(money.quotation, QuoteConvention::CleanPercent { nominal_currency, nominal_fx: Some(_), .. } if nominal_currency != money.currency)
                    && universe.iss_fx_bonds.insert(id),
                "invalid ISS FX bond selection"
            );
        }
        universe.iss_rub_bonds = iss_rub_bonds;
        universe.derivative_sources = derivative_sources;
        if !pins.is_empty() {
            universe.commit_live_details(pins.into_iter().collect(), || Ok(()))?;
        }
        universe.broker_fx_environment = selection.broker_fx_environment;
        Ok(universe)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::provider::tests::listing;

    #[rstest::rstest]
    fn derivative_source_survives_selection_and_rejects_replaced_publications() {
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["classCode"] = json!("SPBFUT");
        row["futuresType"] = json!("DELIVERY_TYPE_PHYSICAL_DELIVERY");
        row["minPriceIncrementAmount"] = json!({"units":"1"});
        row["basicAssetSize"] = json!({"units":"100"});
        row["basicAsset"] = json!("SBER");
        row["assetType"] = json!("TYPE_SECURITY");
        row["expirationDate"] = json!("1970-01-01T00:00:00.000000020Z");
        row["firstTradeDate"] = json!("1970-01-01T00:00:00.000000001Z");
        row["lastTradeDate"] = json!("1970-01-01T00:00:00.000000015Z");
        let catalog = TBankInstrumentUniverse::from_listings(
            &[(InstrumentFamily::Future, row.clone())],
            5.into(),
        )
        .unwrap();
        let id = catalog.manifests[0].mapping.instrument;
        let selected = TBankInstrumentUniverse::from_catalogs(&[(&catalog, Some(&[id]))]).unwrap();
        let saved = selected.snapshot_json().unwrap();
        let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        assert_eq!(restored.snapshot_json().unwrap(), saved);
        let source = restored.derivative_source(id).unwrap().unwrap();
        assert_eq!(source, serde_json::to_vec(&row).unwrap());
        let (item, _) = restored.archived_contract(source).unwrap();
        assert_eq!(item.observed_at, UnixNanos::from(5));
        assert!(!item.api_trade_available);
        let encode = |selection: Snapshot| {
            let sha256 = evidence_digest(&serde_json::to_vec(&selection).unwrap());
            serde_json::to_string(&Archive { selection, sha256 }).unwrap()
        };
        let original = || serde_json::from_str::<Archive>(&saved).unwrap().selection;
        let mut legacy = original();
        assert_eq!(legacy.version, 4);
        legacy.version = 1;
        legacy.entries[0].derivative_source = None;
        let old = encode(legacy);
        let restored = TBankInstrumentUniverse::from_snapshot_json(&old).unwrap();
        assert!(restored.derivative_source(id).unwrap().is_none());
        assert_eq!(restored.snapshot_json().unwrap(), old);
        restored.archived_contract(source).unwrap();

        let mut wrong = original();
        wrong.version = 1;
        assert!(TBankInstrumentUniverse::from_snapshot_json(&encode(wrong)).is_err());

        for replace_digest in [false, true] {
            let mut wrong = original();
            row["uid"] = json!("changed");
            let changed = serde_json::to_string(&row).unwrap();
            if replace_digest {
                wrong.terms[0].source_sha256 = evidence_digest(changed.as_bytes());
            }
            wrong.entries[0].derivative_source = Some(changed.into());
            assert!(TBankInstrumentUniverse::from_snapshot_json(&encode(wrong)).is_err());
        }
    }

    #[rstest::rstest]
    fn catalog_selection_preserves_revisions_and_restricts_fx_origin() {
        let (mut original, _) =
            TBankInstrumentUniverse::from_shares(vec![listing()], 10.into()).unwrap();
        let mut versions = original.book.ordered_versions();
        let mut update = versions[0].clone();
        let id = update.instrument;
        update.supersedes = Some(update.id.clone());
        update.id = "corrected".into();
        update.available_at = 15.into();
        update.source_sha256 = "b".repeat(64);
        versions.push(update);
        original.book = Arc::new(TermsBook::new(versions).unwrap());
        original.broker_fx_environment = Some(Environment::Sandbox);
        let mut other = listing();
        other["ticker"] = json!("OTHER");
        other["uid"] = json!("second");
        other["positionUid"] = json!("position-two");
        let (mut later, _) = TBankInstrumentUniverse::from_shares(vec![other], 20.into()).unwrap();
        let second = later.manifests[0].mapping.instrument;
        let combined =
            TBankInstrumentUniverse::from_catalogs(&[(&later, None), (&original, Some(&[id]))])
                .unwrap();
        let saved = combined.snapshot_json().unwrap();
        let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        assert_eq!(restored.snapshot_json().unwrap(), saved);
        assert_eq!(restored.broker_fx_environment, Some(Environment::Sandbox));
        assert_eq!(restored.book.publications(id).count(), 2);
        assert_ne!(
            restored.book.resolve(id, 12.into(), 12.into()).unwrap().id,
            "corrected"
        );
        assert_eq!(
            restored.book.resolve(id, 15.into(), 15.into()).unwrap().id,
            "corrected"
        );
        assert!(restored.book.resolve(second, 19.into(), 19.into()).is_err());
        let subset =
            TBankInstrumentUniverse::from_catalogs(&[(&restored, Some(&[second]))]).unwrap();
        assert_eq!(subset.broker_fx_environment, Some(Environment::Sandbox));
        assert_eq!(subset.book.publications(id).count(), 0);
        later.broker_fx_environment = Some(Environment::Production);
        let error = TBankInstrumentUniverse::from_catalogs(&[(&original, None), (&later, None)])
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("conflicting broker FX environments")
        );
    }
}

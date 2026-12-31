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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    retired_derivatives: Vec<(InstrumentId, String)>,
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

impl TBankClient {
    /// Refresh the active MOEX families represented in a derivative catalog.
    /// For a selected option chain, reverify the underlying listing and restrict
    /// new strikes to the expiries represented in the prior selection.
    /// Keep surviving contracts in their original order with their dated terms.
    /// Retain the previous snapshot separately for journal recovery.
    ///
    /// # Errors
    /// Returns an error if active contracts disappear, terms or identities change,
    /// the catalog lacks derivative lifetimes or a broker request fails.
    pub async fn refresh_active_derivatives(
        &self,
        previous: &TBankInstrumentUniverse,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        previous.check_fx_environment(self)?;
        if let [asset, _, ..] = previous.manifests.as_slice()
            && matches!(
                asset.family,
                InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Currency
            )
        {
            let legs = previous.saved_option_legs(asset)?;
            let current = self
                .moex_active_derivatives(InstrumentKind::Options)
                .await?;
            let reference = self
                .verify_instrument(asset, &previous.current_book())
                .await?;
            previous.check_listing(&reference)?;
            return legs.reconcile_option_chain(previous, asset, &current, reference.observed_at);
        }
        let mut families = Vec::new();

        for manifest in &previous.manifests {
            anyhow::ensure!(
                matches!(
                    manifest.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                ),
                "expected a derivative catalog"
            );
            previous.active_window(manifest.mapping.instrument)?;
            if !families.contains(&manifest.family) {
                families.push(manifest.family);
            }
        }

        let mut families = families.into_iter();
        let first = families.next().context("empty derivative catalog")?;
        let current = self.moex_active_derivatives(first.catalog()).await?;
        let current = if let Some(second) = families.next() {
            let other = self.moex_active_derivatives(second.catalog()).await?;
            TBankInstrumentUniverse::from_catalogs(&[(&current, None), (&other, None)])?
        } else {
            current
        };
        previous.reconcile_derivatives(&current, get_atomic_clock_realtime().get_time_ns())
    }
}

impl TBankInstrumentUniverse {
    fn saved_option_legs(&self, asset: &InstrumentManifest) -> anyhow::Result<Self> {
        let ids = self.option_chain_legs(asset, |_| true)?;
        anyhow::ensure!(
            ids.len() + 1 == self.manifests.len()
                && self.listing_details.contains_key(&asset.mapping.instrument),
            "invalid option chain selection"
        );
        Self::from_catalogs(&[(self, Some(&ids))])
    }

    fn reconcile_option_chain(
        &self,
        previous: &Self,
        asset: &InstrumentManifest,
        current: &Self,
        at: UnixNanos,
    ) -> anyhow::Result<Self> {
        let expiries = self
            .manifests
            .iter()
            .filter_map(|leg| leg.expected_expiry)
            .collect::<HashSet<_>>();
        let ids = current.option_chain_legs(asset, |expiry| expiries.contains(&expiry))?;

        // A reassignment outside the selected expiries must not escape detection.
        for (id, uid) in &self.retired_derivatives {
            anyhow::ensure!(
                !current.positions.contains_key(id) && !current.ids.contains_key(uid),
                "conflicting retired derivative identity for {id}"
            );
        }

        for leg in &self.manifests {
            let id = leg.mapping.instrument;
            if !self.active_window(id)?.contains(at) {
                anyhow::ensure!(
                    !current.positions.contains_key(&id)
                        && !current.ids.contains_key(&leg.mapping.uid),
                    "reused expired derivative identity for {id}"
                );
            }
        }
        let selected = Self::from_catalogs(&[(current, Some(&ids))])?;
        let refreshed = self.reconcile_derivatives(&selected, at)?;
        Self::from_catalogs(&[
            (previous, Some(&[asset.mapping.instrument])),
            (&refreshed, None),
        ])
    }

    fn active_window(&self, id: InstrumentId) -> anyhow::Result<DerivativeTradingWindow> {
        anyhow::ensure!(
            self.listing_details.contains_key(&id),
            "catalog observation required for {id}"
        );
        self.derivative_trading_window(id)?
            .with_context(|| format!("missing trading window for {id}"))
    }

    // Removed contracts no longer have a manifest in the active selection.
    // Keep only their identities so a later catalog cannot silently reuse one.
    fn set_retired_derivatives(
        &mut self,
        mut retired: Vec<(InstrumentId, String)>,
    ) -> anyhow::Result<()> {
        retired.sort_unstable();
        retired.dedup();
        let mut uids = HashSet::new();
        let mut prior = None;

        for (id, uid) in &retired {
            segment(uid)?;
            anyhow::ensure!(
                id.venue.as_str() == "MOEX"
                    && prior != Some(*id)
                    && uids.insert(uid)
                    && !self.positions.contains_key(id)
                    && !self.ids.contains_key(uid),
                "conflicting retired derivative identity for {id}"
            );
            prior = Some(*id);
        }
        self.retired_derivatives = retired;
        Ok(())
    }

    fn reconcile_derivatives(&self, current: &Self, at: UnixNanos) -> anyhow::Result<Self> {
        let mut retired = Vec::new();
        let mut retained = Vec::new();
        let mut added = Vec::new();
        let prior_book = self.current_book();
        let fresh_book = current.current_book();

        for prior in &self.manifests {
            let id = prior.mapping.instrument;
            let window = self.active_window(id)?;
            let (observed, details) = &self.listing_details[&id];
            anyhow::ensure!(
                *observed <= at && window.first_trade <= at,
                "premature derivative observation for {id}"
            );

            if !window.contains(at) {
                anyhow::ensure!(
                    !current.positions.contains_key(&id),
                    "reused expired derivative identity for {id}"
                );
                retired.push((id, prior.mapping.uid.clone()));
                continue;
            }

            let (latest, listing) = current
                .listing_details
                .get(&id)
                .with_context(|| format!("missing active contract {id}"))?;
            anyhow::ensure!(
                latest >= observed
                    && current.manifest(&id)? == prior
                    && listing == details
                    && prior_book.resolve(id, at, at)?.money
                        == fresh_book.resolve(id, at, at)?.money,
                "changed derivative catalog for {id}"
            );
            retained.push(id);
        }

        for manifest in &current.manifests {
            let id = manifest.mapping.instrument;
            let window = current.active_window(id)?;
            anyhow::ensure!(
                current.listing_details[&id].0 <= at && window.contains(at),
                "invalid active derivative observation for {id}"
            );

            if !self.positions.contains_key(&id) {
                anyhow::ensure!(
                    !self.ids.contains_key(&manifest.mapping.uid),
                    "reassigned derivative UID for {id}"
                );
                added.push(id);
            }
        }

        let mut selections = Vec::new();
        if !retained.is_empty() {
            selections.push((self, Some(retained.as_slice())));
        }

        if !added.is_empty() {
            selections.push((current, Some(added.as_slice())));
        }
        let mut result = Self::from_catalogs(&selections)?;
        // With a complete roll no prior selection participated in from_catalogs.
        if retained.is_empty() {
            retired.extend_from_slice(&self.retired_derivatives);
        }

        if !retired.is_empty() {
            retired.append(&mut result.retired_derivatives);
            result.set_retired_derivatives(retired)?;
        }
        result.broker_fx_environment = self.broker_fx_environment;
        Ok(result)
    }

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
        let mut retired = Vec::new();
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

            retired.extend_from_slice(&catalog.retired_derivatives);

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
        universe.set_retired_derivatives(retired)?;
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
            retired_derivatives: self.retired_derivatives.clone(),
            version: if !self.retired_derivatives.is_empty() {
                5
            } else if !self.derivative_sources.is_empty() {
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
                    selection.retired_derivatives.is_empty(),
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
                (1, true, false, true, false)
                    | (2, true, false, false, false)
                    | (3, true, false, _, true)
                    | (4, true, true, _, _)
                    | (5, false, _, _, _)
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
        anyhow::ensure!(
            selection.retired_derivatives.is_empty()
                || (!universe.listing_details.is_empty()
                    && selection
                        .retired_derivatives
                        .windows(2)
                        .all(|pair| pair[0].0 < pair[1].0)),
            "invalid retired derivative catalog"
        );
        universe.set_retired_derivatives(selection.retired_derivatives)?;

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

    fn future_listing() -> Value {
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
        row
    }

    fn option(ticker: &str, expiry: u64) -> Value {
        let mut row = future_listing();
        let fields = row.as_object_mut().unwrap();
        fields.remove("futuresType");
        fields.remove("minPriceIncrementAmount");
        row["uid"] = json!(ticker);
        row["ticker"] = json!(ticker);
        row["lot"] = json!(1);
        row["positionUid"] = json!(format!("{ticker}-position"));
        row["basicAssetPositionUid"] = json!("position");
        row["classCode"] = json!("SPBOPT");
        row["direction"] = json!("OPTION_DIRECTION_CALL");
        row["style"] = json!("OPTION_STYLE_EUROPEAN");
        row["strikePrice"] = json!({"units":"270","currency":"rub"});
        row["paymentType"] = json!("OPTION_PAYMENT_TYPE_PREMIUM");
        row["settlementType"] = json!("OPTION_EXECUTION_TYPE_CASH_SETTLEMENT");
        row["settlementCurrency"] = json!("rub");
        row["expirationDate"] = json!(format!("1970-01-01T00:00:00.{expiry:09}Z"));
        row
    }

    #[rstest::rstest]
    fn retrospective_option_marks_require_a_linked_european_share_contract() {
        let mut leg = option("CALL", 20);
        leg["expirationDate"] = json!("1971-01-01T00:00:00Z");
        leg["lastTradeDate"] = json!("1970-12-31T16:00:00Z");
        let catalog = |row| {
            TBankInstrumentUniverse::from_listings(
                &[
                    (InstrumentFamily::Share, listing()),
                    (InstrumentFamily::Option, row),
                ],
                5.into(),
            )
            .unwrap()
        };
        let provider = catalog(leg.clone());
        let id = provider.id_by_uid("CALL").unwrap();
        let price = |provider: &TBankInstrumentUniverse, at: u64, premium: u64| {
            provider.equity_option_mark_greeks(
                id,
                at.into(),
                270.into(),
                premium.into(),
                0.05,
                0.05,
            )
        };
        let (contract, result) = price(&provider, 2, 20).unwrap();
        assert_eq!(
            contract.underlying_instrument_id,
            Some(provider.id_by_uid("uid").unwrap())
        );
        assert!((result.price - 20.0).abs() < 0.002);
        assert!(result.delta > 0.0 && result.vol > 0.0 && result.rho > 0.0);
        assert!(price(&provider, 0, 20).is_err());
        assert!(price(&provider, 31_536_000_000_000_000, 20).is_err());
        assert!(price(&provider, 2, 0).is_err());
        assert!(price(&provider, 2, 300).is_err());
        leg["style"] = json!("OPTION_STYLE_AMERICAN");
        assert!(price(&catalog(leg.clone()), 2, 20).is_err());
        leg["style"] = json!("OPTION_STYLE_EUROPEAN");
        leg["basicAssetPositionUid"] = json!("other-position");
        assert!(price(&catalog(leg), 2, 20).is_err());
    }

    #[rstest::rstest]
    fn option_chain_from_separate_catalogs_preserves_scope_and_publications() {
        let asset = TBankInstrumentUniverse::from_listings(
            &[(InstrumentFamily::Share, listing())],
            5.into(),
        )
        .unwrap();
        let underlying = asset.manifests[0].mapping.instrument;
        let mut other = option("OTHER", 30);
        other["basicAssetPositionUid"] = json!("other-position");
        other["basicAsset"] = json!("OTHER");
        let options = TBankInstrumentUniverse::from_listings(
            &[
                (InstrumentFamily::Option, option("FIRST", 20)),
                (InstrumentFamily::Option, other),
                (InstrumentFamily::Option, option("NEXT", 30)),
            ],
            7.into(),
        )
        .unwrap();
        let all = asset
            .chain_from_options(underlying, &options, None)
            .unwrap();
        let ids: Vec<_> = all.mappings().map(|m| m.instrument).collect();
        assert_eq!(
            ids,
            [
                underlying,
                options.id_by_uid("FIRST").unwrap(),
                options.id_by_uid("NEXT").unwrap()
            ]
        );
        let selected = asset
            .chain_from_options(underlying, &options, Some(30.into()))
            .unwrap();
        let expected = all
            .select_option_chain(underlying, Some(30.into()))
            .unwrap();
        assert_eq!(
            selected.snapshot_json().unwrap(),
            expected.snapshot_json().unwrap()
        );
        assert_eq!(selected.listing_details[&underlying].0, UnixNanos::from(5));
        assert_eq!(selected.listing_details[&ids[2]].0, UnixNanos::from(7));
        assert!(
            asset
                .chain_from_options(underlying, &options, Some(21.into()))
                .is_err()
        );
    }

    #[rstest::rstest]
    fn option_chain_refresh_retains_publications_and_scopes_new_strikes() {
        let prior = TBankInstrumentUniverse::from_listings(
            &[
                (InstrumentFamily::Share, listing()),
                (InstrumentFamily::Option, option("OLD", 20)),
                (InstrumentFamily::Option, option("KEEP", 30)),
            ],
            5.into(),
        )
        .unwrap();
        let saved = prior.snapshot_json().unwrap();
        let prior = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        let asset = &prior.manifests[0];
        let legs = prior.saved_option_legs(asset).unwrap();
        let mut new = option("NEW", 30);
        new["strikePrice"]["units"] = json!("280");
        let mut other = option("OTHER", 30);
        other["basicAssetPositionUid"] = json!("other-position");
        other["basicAsset"] = json!("OTHER");
        let mut rows = vec![
            (InstrumentFamily::Option, new),
            (InstrumentFamily::Option, other),
            (InstrumentFamily::Option, option("LATER", 40)),
            (InstrumentFamily::Option, option("KEEP", 30)),
            (InstrumentFamily::Option, option("OLD", 20)),
        ];
        let fresh = TBankInstrumentUniverse::from_listings(&rows, 7.into()).unwrap();
        let refreshed = legs
            .reconcile_option_chain(&prior, asset, &fresh, 8.into())
            .unwrap();
        let ids = refreshed
            .mappings()
            .map(|m| m.instrument)
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 4);
        assert_eq!(ids[3], fresh.id_by_uid("NEW").unwrap());
        let original =
            TBankInstrumentUniverse::from_catalogs(&[(&refreshed, Some(&ids[..3]))]).unwrap();
        assert_eq!(original.snapshot_json().unwrap(), saved);
        rows.pop();
        let missing = TBankInstrumentUniverse::from_listings(&rows, 9.into()).unwrap();
        assert!(
            legs.reconcile_option_chain(&prior, asset, &missing, 10.into())
                .is_err()
        );
    }

    #[rstest::rstest]
    fn option_chain_refresh_rejects_reuse_outside_the_selected_expiry() {
        let prior = TBankInstrumentUniverse::from_listings(
            &[
                (InstrumentFamily::Share, listing()),
                (InstrumentFamily::Option, option("OLD", 20)),
            ],
            5.into(),
        )
        .unwrap();
        let asset = &prior.manifests[0];
        let legs = prior.saved_option_legs(asset).unwrap();
        let mut next = option("NEW", 20);
        next["lastTradeDate"] = json!("1970-01-01T00:00:00.000000019Z");
        let mut rows = vec![(InstrumentFamily::Option, next)];
        let fresh = TBankInstrumentUniverse::from_listings(&rows, 16.into()).unwrap();
        let rolled = legs
            .reconcile_option_chain(&prior, asset, &fresh, 16.into())
            .unwrap();
        assert_eq!(rolled.retired_derivatives.len(), 1);
        let mut reused = option("OTHER", 40);
        reused["uid"] = json!("OLD");
        reused["lastTradeDate"] = json!("1970-01-01T00:00:00.000000035Z");
        rows.push((InstrumentFamily::Option, reused));
        let current = TBankInstrumentUniverse::from_listings(&rows, 17.into()).unwrap();
        assert!(
            legs.reconcile_option_chain(&prior, asset, &current, 17.into())
                .is_err()
        );
        let remaining = rolled.saved_option_legs(asset).unwrap();
        assert!(
            remaining
                .reconcile_option_chain(&rolled, asset, &current, 17.into())
                .is_err()
        );
    }

    fn futures(rows: &[Value], at: u64) -> TBankInstrumentUniverse {
        let listings = rows
            .iter()
            .cloned()
            .map(|row| (InstrumentFamily::Future, row))
            .collect::<Vec<_>>();
        TBankInstrumentUniverse::from_listings(&listings, at.into()).unwrap()
    }

    #[rstest::rstest]
    fn refresh_retains_active_publications_and_retires_only_at_cutoff() {
        let old = future_listing();
        let mut new = old.clone();
        new["ticker"] = json!("SRH7");
        new["uid"] = json!("next");
        new["positionUid"] = json!("next-position");
        new["lastTradeDate"] = json!("1970-01-01T00:00:00.000000019Z");
        let previous = futures(std::slice::from_ref(&old), 5);
        let saved = previous.snapshot_json().unwrap();
        let mut updated = old;
        updated["tradingStatus"] = json!("SECURITY_TRADING_STATUS_NORMAL_TRADING");
        let fresh = futures(&[new.clone(), updated], 7);
        let result = previous.reconcile_derivatives(&fresh, 8.into()).unwrap();
        assert_eq!(
            result.manifests,
            [previous.manifests[0].clone(), fresh.manifests[0].clone()]
        );
        let id = previous.manifests[0].mapping.instrument;
        let retained = TBankInstrumentUniverse::from_catalogs(&[(&result, Some(&[id]))]).unwrap();
        assert_eq!(retained.snapshot_json().unwrap(), saved);

        let next = futures(&[new], 10);
        assert!(result.reconcile_derivatives(&next, 14.into()).is_err());
        let retired = result.reconcile_derivatives(&next, 15.into()).unwrap();
        assert_eq!(retired.manifests, next.manifests);
        assert_eq!(previous.snapshot_json().unwrap(), saved);
    }

    #[rstest::rstest]
    #[case("minPriceIncrementAmount",json!({"units":"2"}))]
    #[case("uid",json!("replaced"))]
    #[case("ticker",json!("SRH7"))]
    #[case("positionUid",json!("other"))]
    #[case("lastTradeDate",json!("1970-01-01T00:00:00.000000016Z"))]
    fn refresh_rejects_changed_derivative_catalog(#[case] field: &str, #[case] change: Value) {
        let mut row = future_listing();
        let previous = futures(std::slice::from_ref(&row), 5);
        row[field] = change;
        let fresh = futures(&[row], 7);
        assert!(previous.reconcile_derivatives(&fresh, 8.into()).is_err());
    }

    #[rstest::rstest]
    #[case("ticker", "SRH7")]
    #[case("uid", "replacement")]
    fn refresh_rejects_expired_identity_reuse(#[case] field: &str, #[case] change: &str) {
        let mut row = future_listing();
        let previous = futures(std::slice::from_ref(&row), 5);
        row[field] = json!(change);
        row["lastTradeDate"] = json!("1970-01-01T00:00:00.000000019Z");
        let fresh = futures(&[row], 16);
        assert!(previous.reconcile_derivatives(&fresh, 16.into()).is_err());
    }

    #[rstest::rstest]
    #[case("ticker", "SRM7")]
    #[case("uid", "replacement")]
    fn refresh_rejects_reuse_after_an_intervening_catalog(
        #[case] field: &str,
        #[case] change: &str,
        #[values(false, true)] keep_survivor: bool,
    ) {
        let old = future_listing();
        let mut next = old.clone();
        next["ticker"] = json!("SRH7");
        next["uid"] = json!("next");
        next["positionUid"] = json!("next-position");
        next["lastTradeDate"] = json!("1970-01-01T00:00:00.000000019Z");
        let previous = if keep_survivor {
            futures(&[old.clone(), next.clone()], 5)
        } else {
            futures(std::slice::from_ref(&old), 5)
        };
        let current = futures(std::slice::from_ref(&next), 16);
        let rolled = previous.reconcile_derivatives(&current, 16.into()).unwrap();
        assert_eq!(rolled.manifests, current.manifests);
        let saved = rolled.snapshot_json().unwrap();
        let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        assert_eq!(restored.snapshot_json().unwrap(), saved);
        let selected = TBankInstrumentUniverse::from_catalogs(&[(&restored, None)]).unwrap();
        let mut reused = old;
        reused[field] = json!(change);
        reused["lastTradeDate"] = next["lastTradeDate"].clone();
        let fresh = futures(&[next, reused], 17);
        assert!(selected.reconcile_derivatives(&fresh, 17.into()).is_err());
        assert_eq!(selected.snapshot_json().unwrap(), saved);
    }

    #[rstest::rstest]
    fn refresh_tracks_multiple_rolls_and_checks_retired_snapshot_entries() {
        let first = future_listing();
        let mut second = first.clone();
        second["ticker"] = json!("SRH7");
        second["uid"] = json!("second");
        second["positionUid"] = json!("second-position");
        second["lastTradeDate"] = json!("1970-01-01T00:00:00.000000017Z");
        let mut third = second.clone();
        third["ticker"] = json!("SRM7");
        third["uid"] = json!("third");
        third["positionUid"] = json!("third-position");
        third["lastTradeDate"] = json!("1970-01-01T00:00:00.000000019Z");
        let initial = futures(&[first], 5);
        let middle = initial
            .reconcile_derivatives(&futures(&[second], 16), 16.into())
            .unwrap();
        let current = middle
            .reconcile_derivatives(&futures(&[third], 18), 18.into())
            .unwrap();
        assert_eq!(current.retired_derivatives.len(), 2);
        assert!(
            TBankInstrumentUniverse::from_catalogs(&[(&initial, None), (&current, None)]).is_err()
        );
        let saved = current.snapshot_json().unwrap();
        let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        assert_eq!(restored.snapshot_json().unwrap(), saved);
        let original = || serde_json::from_str::<Archive>(&saved).unwrap().selection;
        let reject = |selection: Snapshot| {
            let sha256 = evidence_digest(&serde_json::to_vec(&selection).unwrap());
            let encoded = serde_json::to_string(&Archive { selection, sha256 }).unwrap();
            assert!(TBankInstrumentUniverse::from_snapshot_json(&encoded).is_err());
        };
        let mut wrong = original();
        assert_eq!(wrong.version, 5);
        wrong.version = 4;
        reject(wrong);
        let mut wrong = original();
        wrong.retired_derivatives.clear();
        reject(wrong);
        let mut wrong = original();
        wrong.retired_derivatives.reverse();
        reject(wrong);
        let mut wrong = original();
        wrong.retired_derivatives[0].1 = "third".into();
        reject(wrong);
        let mut wrong = original();
        wrong.retired_derivatives[0].1 = wrong.retired_derivatives[1].1.clone();
        reject(wrong);
    }

    #[rstest::rstest]
    fn refresh_rejects_stale_derivative_observations() {
        let row = future_listing();
        let previous = futures(std::slice::from_ref(&row), 5);
        let fresh = futures(&[row], 7);
        assert!(previous.reconcile_derivatives(&fresh, 6.into()).is_err());
        assert!(fresh.reconcile_derivatives(&previous, 8.into()).is_err());
    }

    #[rstest::rstest]
    fn derivative_source_survives_selection_and_rejects_replaced_publications() {
        let mut row = future_listing();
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

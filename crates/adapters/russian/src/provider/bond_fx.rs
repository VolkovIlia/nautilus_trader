//! Read-only bond conversion observations from the broker's limit price estimator.

use std::sync::Arc;

use anyhow::Context;
use nautilus_core::{
    DurationNanos, UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime,
};
use nautilus_model::{
    financial::{DatedTerms, MarginRates, MoneyTerms, QuoteConvention, TermsBook},
    identifiers::InstrumentId,
    types::Currency,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use super::{
    InstrumentFamily, InstrumentManifest, TBankInstrumentUniverse, WireInstrument,
    accrual::BoardAssessment,
};
use crate::{
    common::segment,
    live_instruments,
    moex::IssBondBoard,
    tbank::{Environment, Quotation, TBankClient, evidence_digest, integer},
};

impl TBankClient {
    /// Discover a mixed data selection using per-instrument broker FX observations.
    /// The caller sets the maximum age of the entire read, up to 120 seconds.
    /// No order is submitted. The estimate does not establish a future settlement rate.
    ///
    /// # Errors
    /// Returns an error if the selection, account, freshness or preview evidence is invalid.
    pub async fn moex_instruments_with_broker_fx(
        &self,
        selections: &[(InstrumentFamily, InstrumentId)],
        account: &str,
        max_age_ns: u64,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        let (universe, _) = self
            .bounded_bond_fx(selections, account, max_age_ns, None)
            .await?;
        Ok(universe)
    }

    pub(super) async fn bounded_bond_fx(
        &self,
        selections: &[(InstrumentFamily, InstrumentId)],
        account: &str,
        max_age_ns: u64,
        board: Option<IssBondBoard>,
    ) -> anyhow::Result<(TBankInstrumentUniverse, Option<BoardAssessment>)> {
        segment(account)?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid bond FX age budget"
        );
        tokio::time::timeout(
            std::time::Duration::from_nanos(max_age_ns),
            self.discover_bond_fx(selections, account, max_age_ns, board),
        )
        .await
        .context("bond FX selection expired")?
    }

    async fn discover_bond_fx(
        &self,
        selections: &[(InstrumentFamily, InstrumentId)],
        account: &str,
        max_age_ns: u64,
        board: Option<IssBondBoard>,
    ) -> anyhow::Result<(TBankInstrumentUniverse, Option<BoardAssessment>)> {
        let clock = get_atomic_clock_realtime();
        let start = clock.get_time_ns();
        let end = start
            .checked_add(DurationNanos::new(max_age_ns))
            .context("bond FX clock overflow")?;
        let rows = self.moex_listings(selections, true).await?;
        let environment = self.environment();
        let (service, method) = match environment {
            Environment::Sandbox => ("SandboxService", "GetSandboxOrderPrice"),
            Environment::Production => ("OrdersService", "GetOrderPrice"),
        };
        let mut terms = Vec::new();

        for ((family, id), (_, row)) in selections.iter().zip(&rows) {
            if *family != InstrumentFamily::Bond {
                continue;
            }
            let reference: WireInstrument = serde_json::from_value(row.clone())?;
            let nominal = reference.nominal.as_ref().context("missing bond nominal")?;

            if nominal.currency.eq_ignore_ascii_case(&reference.currency) {
                continue;
            }
            anyhow::ensure!(
                reference.currency.eq_ignore_ascii_case("rub") && reference.lot > 0,
                "broker FX requires RUB bond settlement"
            );
            segment(&reference.uid)?;
            anyhow::ensure!(clock.get_time_ns() < end, "bond FX selection expired");
            // A fixed cash price requests one lot's conversion metadata. Neither
            // this price nor the estimate's accrued amount is a market quote.
            let preview = self
                .post(
                    service,
                    method,
                    json!({
                        "accountId": account, "instrumentId": reference.uid,
                        "quantity": "1", "direction": "ORDER_DIRECTION_BUY",
                        "price": {"units":"100","nano":0}
                    }),
                )
                .await?;
            let observed = clock.get_time_ns();
            anyhow::ensure!(
                start <= observed && observed < end,
                "stale bond FX observation"
            );
            terms.push(observation(
                *id,
                row,
                &reference,
                &preview,
                environment,
                observed,
                end,
            )?);
        }
        let now = clock.get_time_ns();
        anyhow::ensure!(start <= now && now < end, "bond FX selection expired");
        let has_fx = !terms.is_empty();
        let mut universe =
            TBankInstrumentUniverse::from_listings_with_bond_terms(&rows, now, terms)?;
        universe.broker_fx_environment = has_fx.then_some(environment);
        let verified_board = if let Some(board) = board {
            let checked = self
                .check_board_rows(&universe, board, selections, &rows, start)
                .await?;
            anyhow::ensure!(clock.get_time_ns() < end, "bond FX selection expired");
            Some(checked)
        } else {
            None
        };
        Ok((universe, verified_board))
    }
}

// Production snaps the 100 RUB probe up to a clean percentage tick.
// Principal is the rounded dirty value less separately rounded accrued
// interest. Keep both in fractional kopecks until the final rounding.
fn rounded_principal(
    row: &Value,
    reference: &WireInstrument,
    preview: &Value,
    rate: Decimal,
) -> anyhow::Result<Decimal> {
    let nominal = reference.nominal.as_ref().context("missing bond nominal")?;
    // Only the principal estimate uses this zero. The RUB preview must
    // independently report zero below. Valuation still requires ISS and calendar evidence.
    let accrued = if super::accrual::blank_zero(&row["aciValue"]) {
        let estimate = &preview["extraBond"]["aciValue"];
        anyhow::ensure!(
            estimate["units"] == "0" && estimate["nano"] == 0,
            "missing explicit zero in production bond FX estimate"
        );
        Decimal::ZERO
    } else {
        live_instruments::money(
            &row["aciValue"],
            nominal.currency.to_ascii_uppercase().parse()?,
        )?
        .normalize()
    };
    let face = nominal.value.decimal()?.normalize();
    let tick = reference.min_price_increment.decimal()?.normalize();
    let rate = rate.normalize();
    anyhow::ensure!(
        reference.lot > 0
            && face > Decimal::ZERO
            && tick > Decimal::ZERO
            && rate > Decimal::ZERO
            && accrued >= Decimal::ZERO,
        "invalid production bond FX grid"
    );

    // One percent of a ruble is one kopeck.
    let tick_scale = face.scale() + tick.scale();
    let scale = tick_scale.max(accrued.scale());
    let unit = 10_i128.pow(scale + rate.scale());
    let step = face
        .mantissa()
        .checked_mul(tick.mantissa())
        .and_then(|v| v.checked_mul(rate.mantissa()))
        .and_then(|v| v.checked_mul(10_i128.pow(scale - tick_scale)))
        .context("bond FX tick overflow")?;
    let lot = i128::from(reference.lot);
    let interest = accrued
        .mantissa()
        .checked_mul(rate.mantissa())
        .and_then(|v| v.checked_mul(10_i128.pow(2 + scale - accrued.scale())))
        .and_then(|v| v.checked_mul(lot))
        .context("bond FX interest overflow")?;
    let target = 10_000 * unit;
    let ticks = target / step + i128::from(target % step != 0);
    let dirty = ticks
        .checked_mul(step)
        .and_then(|v| v.checked_mul(lot))
        .and_then(|v| v.checked_add(interest))
        .context("bond FX dirty value overflow")?;
    let round = |value: i128| value / unit + i128::from(2 * (value % unit) >= unit);
    let rounded_interest = round(interest);
    anyhow::ensure!(
        live_instruments::money(&preview["extraBond"]["aciValue"], Currency::RUB())?
            == Decimal::try_from_i128_with_scale(rounded_interest, 2)?,
        "inconsistent broker bond FX accrued interest"
    );
    Ok(Decimal::try_from_i128_with_scale(
        round(dirty) - rounded_interest,
        2,
    )?)
}

fn observation(
    instrument: InstrumentId,
    row: &Value,
    reference: &WireInstrument,
    preview: &Value,
    environment: Environment,
    observed: UnixNanos,
    end: UnixNanos,
) -> anyhow::Result<DatedTerms> {
    let currency = Currency::RUB();
    let lot_size = Decimal::from(reference.lot);
    let nominal = reference.nominal.as_ref().context("missing bond nominal")?;
    let conversion: Quotation =
        serde_json::from_value(preview["extraBond"]["nominalConversionRate"].clone())?;
    let rate = conversion.decimal()?;
    anyhow::ensure!(
        integer(&preview["lotsRequested"])? == 1 && rate > Decimal::ZERO,
        "invalid broker bond FX preview"
    );
    let principal = live_instruments::money(&preview["initialOrderAmount"], currency)?;
    let expected = if environment == Environment::Production && row.get("aciValue").is_some() {
        rounded_principal(row, reference, preview, rate)?
    } else {
        Decimal::from(100) * lot_size
    };
    anyhow::ensure!(principal == expected, "invalid broker bond FX preview");
    let digest = evidence_digest(&serde_json::to_vec(&(environment, row, preview))?);
    Ok(DatedTerms {
        id: format!("bond-fx-{observed}-{digest}"),
        instrument,
        effective_from: observed,
        effective_to: Some(end),
        available_at: observed,
        source_sha256: digest,
        supersedes: None,
        money: MoneyTerms {
            currency,
            lot_size,
            quantity_increment: Decimal::ONE,
            price_increment: reference.min_price_increment.decimal()?.normalize(),
            margin: MarginRates::default(),
            quotation: QuoteConvention::CleanPercent {
                nominal: nominal.value.decimal()?,
                nominal_currency: nominal.currency.to_ascii_uppercase().parse()?,
                nominal_fx: Some(rate),
            },
        },
    })
}

#[derive(Debug)]
pub(super) struct BondFxRefresh {
    account: SecretString,
    max_age_ns: u64,
    book: tokio::sync::watch::Sender<Arc<TermsBook>>,
}

fn latest_fx(book: &TermsBook, id: InstrumentId) -> Option<&DatedTerms> {
    book.publications(id)
        .max_by_key(|terms| terms.available_at)
        .filter(|terms| {
            terms.id.starts_with("bond-fx-")
                && terms.effective_to.is_some()
                && matches!(
                    terms.money.quotation,
                    QuoteConvention::CleanPercent {
                        nominal_fx: Some(_),
                        ..
                    }
                )
        })
}

impl TBankInstrumentUniverse {
    /// Enable read-only FX estimates during native instrument loads and subscriptions.
    /// Clones share successful publications. Snapshots omit the account and refresh policy.
    ///
    /// # Errors
    /// Returns an error if no broker FX bonds are configured, or the account or age is invalid.
    pub fn with_bond_fx_refresh(mut self, account: &str, max_age_ns: u64) -> anyhow::Result<Self> {
        segment(account)?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid bond FX age budget"
        );
        let book = self.current_book();
        anyhow::ensure!(
            self.broker_fx_environment.is_some()
                && self
                    .manifests
                    .iter()
                    .any(|m| m.family == InstrumentFamily::Bond
                        && latest_fx(&book, m.mapping.instrument).is_some()),
            "broker FX bond catalog required"
        );
        // A newly configured account must never share live valuations with
        // another refresh policy. Only clones of this policy share publications.
        self.bond_publications = Arc::default();
        self.fx_refresh = Some(Arc::new(BondFxRefresh {
            account: account.into(),
            max_age_ns,
            book: tokio::sync::watch::Sender::new(book),
        }));
        Ok(self)
    }

    pub(super) fn current_book(&self) -> Arc<TermsBook> {
        self.fx_refresh.as_ref().map_or_else(
            || Arc::clone(&self.book),
            |policy| Arc::clone(&policy.book.borrow()),
        )
    }

    pub(super) async fn refresh_bond_fx(
        &self,
        client: &TBankClient,
        manifests: &[&InstrumentManifest],
        previous: &Arc<TermsBook>,
    ) -> anyhow::Result<Arc<TermsBook>> {
        let Some(policy) = &self.fx_refresh else {
            return Ok(Arc::clone(previous));
        };
        let selection = manifests
            .iter()
            .filter(|m| {
                m.family == InstrumentFamily::Bond
                    && latest_fx(previous, m.mapping.instrument).is_some()
            })
            .map(|m| (m.family, m.mapping.instrument))
            .collect::<Vec<_>>();

        if selection.is_empty() {
            return Ok(Arc::clone(previous));
        }
        let fresh = client
            .moex_instruments_with_broker_fx(
                &selection,
                policy.account.expose_secret(),
                policy.max_age_ns,
            )
            .await?;
        self.revised_book(previous, &fresh)
    }

    fn revised_book(&self, previous: &TermsBook, fresh: &Self) -> anyhow::Result<Arc<TermsBook>> {
        anyhow::ensure!(
            self.broker_fx_environment.is_some()
                && self.broker_fx_environment == fresh.broker_fx_environment,
            "broker FX environment mismatch"
        );
        let mut versions = previous.ordered_versions();

        for manifest in &fresh.manifests {
            let id = manifest.mapping.instrument;
            let (at, details) = self
                .listing_details
                .get(&id)
                .context("missing original bond listing")?;
            let (observed, updated) = fresh
                .listing_details
                .get(&id)
                .context("missing refreshed bond listing")?;
            anyhow::ensure!(
                manifest.family == InstrumentFamily::Bond
                    && self.manifest(&id)? == manifest
                    && details == updated
                    && observed > at,
                "bond listing changed during FX refresh"
            );
            let prior =
                latest_fx(previous, id).context("missing previous broker FX observation")?;
            let mut next = latest_fx(&fresh.book, id)
                .context("missing new broker FX observation")?
                .clone();
            let mut comparable = next.money;
            let QuoteConvention::CleanPercent {
                nominal_fx: old_rate,
                ..
            } = prior.money.quotation
            else {
                anyhow::bail!("missing original bond quotation");
            };

            if let QuoteConvention::CleanPercent { nominal_fx, .. } = &mut comparable.quotation {
                *nominal_fx = old_rate;
            }
            anyhow::ensure!(
                comparable == prior.money
                    && next.available_at > prior.available_at
                    && next.effective_from == next.available_at
                    && next.effective_to >= prior.effective_to,
                "bond terms changed or FX window regressed"
            );

            if prior
                .effective_to
                .is_some_and(|end| next.effective_from < end)
            {
                next.supersedes = Some(prior.id.clone());
            }
            versions.push(next);
        }
        Ok(Arc::new(TermsBook::new(versions)?))
    }

    // Publish only after every requested definition has passed validation.
    // Concurrent loads must never overwrite a newer set of observations.
    pub(super) fn publish_bond_fx(
        &self,
        previous: &Arc<TermsBook>,
        next: Arc<TermsBook>,
    ) -> anyhow::Result<()> {
        if let Some(policy) = &self.fx_refresh
            && !Arc::ptr_eq(previous, &next)
        {
            let committed = policy.book.send_if_modified(|current| {
                if !Arc::ptr_eq(previous, current) {
                    return false;
                }
                *current = next;
                true
            });
            anyhow::ensure!(committed, "concurrent bond FX refresh");
        }
        Ok(())
    }
}

impl TBankInstrumentUniverse {
    /// Returns the selected bond publications in deterministic archive order.
    #[must_use]
    pub fn bond_terms(&self) -> Vec<DatedTerms> {
        self.current_book()
            .ordered_versions()
            .into_iter()
            .filter(|terms| {
                self.positions
                    .get(&terms.instrument)
                    .is_some_and(|&index| self.manifests[index].family == InstrumentFamily::Bond)
            })
            .collect()
    }

    pub(super) fn check_fx_environment(&self, client: &TBankClient) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.broker_fx_environment
                .is_none_or(|env| env == client.environment()),
            "broker FX environment mismatch"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::financial::QuantityUnit;

    use super::*;
    use crate::provider::{
        BondAccrualSnapshot, TBankInstrumentProvider, tests::listing, ticker_and_board,
    };

    fn bond() -> Value {
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["bondType"] = json!("BOND_TYPE_UNSPECIFIED");
        row["nominal"] = json!({"currency":"usd","units":"100"});
        row["lot"] = json!(100);
        row["placementDate"] = json!("1970-01-01T00:00:00.000000001Z");
        row["maturityDate"] = json!("1971-01-01T00:00:00Z");
        row
    }

    fn preview() -> Value {
        json!({
            "lotsRequested":"1",
            "initialOrderAmount":{"currency":"rub","units":"10000"},
            "extraBond":{
                "aciValue":{"currency":"rub","units":"251"},
                "nominalConversionRate":{"units":"82","nano":793_700_000}
            }
        })
    }

    fn decode(row: &Value, response: &Value, env: Environment) -> anyhow::Result<DatedTerms> {
        observation(
            InstrumentId::from("SBER-TQBR.MOEX"),
            row,
            &serde_json::from_value(row.clone())?,
            response,
            env,
            10_u64.into(),
            20_u64.into(),
        )
    }

    fn fx_catalog(row: Value, at: u64, end: u64) -> TBankInstrumentUniverse {
        let mut response = preview();
        response["extraBond"]["nominalConversionRate"]["units"] = json!(at.to_string());
        let terms = observation(
            InstrumentId::from("SBER-TQBR.MOEX"),
            &row,
            &serde_json::from_value(row.clone()).unwrap(),
            &response,
            Environment::Sandbox,
            at.into(),
            end.into(),
        )
        .unwrap();
        let mut catalog = TBankInstrumentUniverse::from_listings_with_bond_terms(
            &[(InstrumentFamily::Bond, row)],
            (at + 1).into(),
            vec![terms],
        )
        .unwrap();
        catalog.broker_fx_environment = Some(Environment::Sandbox);
        catalog
    }

    #[rstest::rstest]
    fn fx_refresh_retains_original_publications_and_preserves_gaps() {
        let original = fx_catalog(bond(), 10, 20);
        let id = original.manifests[0].mapping.instrument;
        let live = original
            .clone()
            .with_bond_fx_refresh("private-account", 100)
            .unwrap();
        let reader = live.clone();
        let separate = live
            .clone()
            .with_bond_fx_refresh("other-account", 100)
            .unwrap();
        assert!(Arc::ptr_eq(
            &live.bond_publications,
            &reader.bond_publications
        ));
        assert!(!Arc::ptr_eq(
            &live.bond_publications,
            &separate.bond_publications
        ));
        let base = live.current_book();
        let update = live
            .revised_book(&base, &fx_catalog(bond(), 15, 25))
            .unwrap();
        let competing = live
            .revised_book(&base, &fx_catalog(bond(), 16, 26))
            .unwrap();
        assert_eq!(reader.bond_terms().len(), 1);
        live.publish_bond_fx(&base, update).unwrap();
        assert!(live.publish_bond_fx(&base, competing).is_err());
        assert_eq!(original.bond_terms().len(), 1);
        assert_eq!(reader.bond_terms().len(), 2);
        let current = reader.current_book();
        let later = live
            .revised_book(&current, &fx_catalog(bond(), 30, 40))
            .unwrap();
        live.publish_bond_fx(&current, later).unwrap();
        let saved = reader.snapshot_json().unwrap();
        assert!(!saved.contains("private-account"));
        assert!(!format!("{reader:?}").contains("private-account"));
        let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        assert!(restored.fx_refresh.is_none());
        assert_eq!(restored.bond_terms().len(), 3);
        let first = restored.book.resolve(id, 14.into(), 35.into()).unwrap();
        let second = restored.book.resolve(id, 16.into(), 16.into()).unwrap();
        assert_eq!(second.supersedes.as_ref(), Some(&first.id));
        assert_eq!(
            restored.book.resolve(id, 16.into(), 14.into()).unwrap(),
            first
        );
        assert!(restored.book.resolve(id, 25.into(), 35.into()).is_err());
        assert!(restored.book.resolve(id, 30.into(), 30.into()).is_ok());
        assert!(restored.book.resolve(id, 40.into(), 40.into()).is_err());
    }

    #[rstest::rstest]
    fn conflicting_fx_commit_preserves_the_winning_publication() {
        use crate::provider::PendingReferences;

        let live = fx_catalog(bond(), 10, 20)
            .with_bond_fx_refresh("account", 100)
            .unwrap();
        let base = live.current_book();
        let update = live
            .revised_book(&base, &fx_catalog(bond(), 15, 25))
            .unwrap();
        let competing = live
            .revised_book(&base, &fx_catalog(bond(), 16, 26))
            .unwrap();
        let reference = live.manifests[0]
            .verify_reference(json!({"instrument": bond()}), &competing, 17.into())
            .unwrap();
        let pending = PendingReferences {
            previous: Arc::clone(&base),
            book: competing,
            references: vec![reference],
            publications: Vec::new(),
        };
        let reader = live.clone();
        let before = reader.snapshot_json().unwrap();
        live.publish_bond_fx(&base, Arc::clone(&update)).unwrap();
        let winning = reader.snapshot_json().unwrap();
        assert_ne!(before, winning);
        let error = pending.commit(&live).unwrap_err();
        assert!(error.to_string().contains("concurrent bond FX refresh"));
        assert_eq!(reader.snapshot_json().unwrap(), winning);
        assert!(Arc::ptr_eq(&reader.current_book(), &update));
    }

    #[rstest::rstest]
    fn inventory_rechecks_current_bond_fx_after_refresh_and_expiry() {
        let live = fx_catalog(bond(), 10, 20)
            .with_bond_fx_refresh("private-account", 100)
            .unwrap();
        let reader = live.clone();
        let manifest = &reader.manifests[0];
        let base = live.current_book();
        let old = manifest
            .verify_reference(json!({"instrument": bond()}), &base, 12.into())
            .unwrap();
        let before = [old];
        reader.check_inventory_terms(&before, 14.into()).unwrap();
        let next = live
            .revised_book(&base, &fx_catalog(bond(), 15, 25))
            .unwrap();
        live.publish_bond_fx(&base, next).unwrap();
        // The original observation has not expired, but was superseded.
        assert!(reader.check_inventory_terms(&before, 16.into()).is_err());
        let latest = manifest
            .verify_reference(
                json!({"instrument": bond()}),
                &reader.current_book(),
                21.into(),
            )
            .unwrap();
        let after = [latest];
        assert!(reader.check_inventory_terms(&after, 20.into()).is_err());
        reader.check_inventory_terms(&after, 24.into()).unwrap();
        assert_eq!(reader.delivery_instruments(&after).unwrap().len(), 1);
        assert!(reader.check_inventory_terms(&after, 25.into()).is_err());
    }

    #[rstest::rstest]
    fn fx_refresh_rejects_replaced_listings_and_regressing_windows() {
        let original = fx_catalog(bond(), 10, 20);
        let live = original
            .clone()
            .with_bond_fx_refresh("account", 100)
            .unwrap();
        let book = live.current_book();

        for (field, value) in [
            ("uid", json!("changed")),
            ("figi", json!("changed")),
            ("nominal", json!({"currency":"usd","units":"90"})),
        ] {
            let mut row = bond();
            row[field] = value;
            assert!(live.revised_book(&book, &fx_catalog(row, 15, 25)).is_err());
        }
        let mut wrong = fx_catalog(bond(), 15, 25);
        wrong.broker_fx_environment = Some(Environment::Production);
        assert!(live.revised_book(&book, &wrong).is_err());
        assert!(
            live.revised_book(&book, &fx_catalog(bond(), 15, 19))
                .is_err()
        );
        assert!(live.revised_book(&book, &original).is_err());
        assert_eq!(
            live.snapshot_json().unwrap(),
            original.snapshot_json().unwrap()
        );
        assert!(original.clone().with_bond_fx_refresh("account", 0).is_err());
        assert!(original.with_bond_fx_refresh("", 100).is_err());
    }

    #[rstest::rstest]
    fn calendar_requires_exact_per_security_accrual_in_settlement_currency() {
        let mut row = bond();
        row["aciValue"] = json!({"currency":"usd","units":"2","nano":510_000_000});
        let fx = decode(&row, &preview(), Environment::Sandbox).unwrap();
        let id = fx.instrument;
        let mut universe = TBankInstrumentUniverse::from_listings_with_bond_terms(
            &[(InstrumentFamily::Bond, row.clone())],
            11_u64.into(),
            vec![fx],
        )
        .unwrap();
        universe.broker_fx_environment = Some(Environment::Sandbox);
        let saved = universe.snapshot_json().unwrap();
        let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        assert_eq!(restored.broker_fx_environment, Some(Environment::Sandbox));
        assert_eq!(restored.snapshot_json().unwrap(), saved);
        assert!(restored.book.resolve(id, 20.into(), 20.into()).is_err());
        let source = json!({
            "environment":"Sandbox", "uid":row["uid"],
            "started_at":11,"reference_at":12,"available_at":13,
            "reference":{"instrument":row},
            "calendar":{"accruedInterests":[{
                "date":"1970-01-01T00:00:00Z",
                "nominal":{"units":"100"},
                "value":{"units":"207","nano":812_187_000}
            }]}
        });
        let mark = |data: Value| {
            let snapshot: BondAccrualSnapshot = serde_json::from_value(data).unwrap();
            universe.bond_mark(id, &snapshot, Decimal::from(100))
        };
        let (bond, quote) = mark(source.clone()).unwrap();
        let result = bond
            .consideration(&universe.book, &quote, Decimal::ONE, QuantityUnit::Lots)
            .unwrap();
        assert_eq!(result.dirty().unwrap().amount_nanos, 848_718_218_700_000);

        for (path, replacement) in [
            ("/environment", json!("Production")),
            ("/reference/instrument/aciValue/currency", json!("rub")),
            ("/calendar/accruedInterests/0/nominal/units", json!("1000")),
            (
                "/calendar/accruedInterests/0/value/nano",
                json!(810_000_000),
            ),
            (
                "/calendar/accruedInterests/0/date",
                json!("1970-01-02T00:00:00Z"),
            ),
            ("/calendar/accruedInterests", json!([{}, {}])),
        ] {
            let mut changed = source.clone();
            *changed.pointer_mut(path).unwrap() = replacement;
            assert!(mark(changed).is_err(), "{path}");
        }
    }

    #[rstest::rstest]
    fn direct_lookup_binds_ticker_board_and_exchange() {
        let mut row = bond();
        row["ticker"] = json!("TEST-1");
        let id = InstrumentId::from("TEST-1-TQBR.MOEX");
        assert_eq!(ticker_and_board(&id).unwrap(), ("TEST-1", "TQBR"));
        assert_eq!(
            InstrumentFamily::Bond
                .checked_listing(&id, json!({"instrument":row}))
                .unwrap(),
            row
        );
        assert!(ticker_and_board(&InstrumentId::from("TEST.MOEX")).is_err());
        assert!(
            InstrumentFamily::Bond
                .checked_listing(&id, json!({}))
                .is_err()
        );

        for field in ["ticker", "classCode", "realExchange"] {
            let mut changed = row.clone();
            changed[field] = json!("OTHER");
            assert!(
                InstrumentFamily::Bond
                    .checked_listing(&id, json!({"instrument":changed}))
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn preview_binds_the_rate_to_the_listing_clock_and_environment() {
        let row = bond();
        let data = preview();
        let fx = decode(&row, &data, Environment::Sandbox).unwrap();
        assert_ne!(
            fx.source_sha256,
            decode(&row, &data, Environment::Production)
                .unwrap()
                .source_sha256
        );
        assert_eq!(fx.available_at, UnixNanos::from(10_u64));
        let clean = fx
            .money
            .consideration(Decimal::from(100), Decimal::ONE, QuantityUnit::Lots)
            .unwrap();
        assert_eq!(clean.amount_nanos, 827_937_000_000_000);
        let id = fx.instrument;
        let mut universe = TBankInstrumentUniverse::from_listings_with_bond_terms(
            &[(InstrumentFamily::Bond, row.clone())],
            11_u64.into(),
            vec![fx.clone()],
        )
        .unwrap();
        universe.broker_fx_environment = Some(Environment::Sandbox);
        assert!(universe.historical_terms().is_none());
        assert_eq!(universe.bond_terms(), vec![fx]);
        let source = json!({"instrument":row});
        universe
            .load_reference(id, source.clone(), 19_u64.into())
            .unwrap();
        assert!(universe.load_reference(id, source, 20_u64.into()).is_err());
        let client =
            TBankClient::new(Environment::Production, "test-token".to_owned().into(), 1).unwrap();
        assert!(
            universe
                .verify_all(&client)
                .await
                .unwrap_err()
                .to_string()
                .contains("environment mismatch")
        );
        let provider = TBankInstrumentProvider::new(client, universe);
        assert!(
            provider
                .stage_refresh(None, None)
                .await
                .unwrap_err()
                .to_string()
                .contains("environment mismatch")
        );
    }

    #[rstest::rstest]
    fn blank_zero_principal_preview_requires_explicit_rub_zero() {
        let mut row = bond();
        row["aciValue"] = json!({"currency":"","units":"0","nano":0});
        let mut response = preview();
        response["extraBond"]["nominalConversionRate"] = json!({"units":"100"});
        response["extraBond"]["aciValue"] = json!({"currency":"rub","units":"0","nano":0});
        decode(&row, &response, Environment::Production).unwrap();
        for invalid in [
            json!({"currency":"usd","units":"0","nano":0}),
            json!({"currency":"rub","units":"0","nano":1}),
            json!({"currency":"rub","units":"0"}),
        ] {
            response["extraBond"]["aciValue"] = invalid;
            assert!(decode(&row, &response, Environment::Production).is_err());
        }
    }

    #[rstest::rstest]
    #[case(16_726, 1_489_776, 10_689)]
    #[case(10_171, 905_926, 10_688)]
    fn production_bond_fx_rounds_dirty_and_accrued_separately(
        #[case] foreign_accrued: i64,
        #[case] rub_accrued: i64,
        #[case] principal: i64,
    ) {
        let money = |currency: &str, cents: i64| {
            json!({
                "currency": currency, "units":(cents / 100).to_string(),
                "nano":(cents % 100) * 10_000_000
            })
        };
        let mut row = bond();
        row["lot"] = json!(1);
        row["minPriceIncrement"] = json!({"units":"0","nano":100_000});
        row["nominal"] = money("eur", 10_000_000);
        row["aciValue"] = money("eur", foreign_accrued);
        let mut response = preview();
        response["extraBond"]["nominalConversionRate"] = json!({"units":"89","nano":69_500_000});
        response["extraBond"]["aciValue"] = money("rub", rub_accrued);
        response["initialOrderAmount"] = money("rub", principal);
        let terms = decode(&row, &response, Environment::Production).unwrap();
        assert_eq!(terms.money.price_increment, Decimal::new(1, 4));
        assert!(decode(&row, &response, Environment::Sandbox).is_err());
        for amount in [principal - 1, principal + 1, 10_000] {
            response["initialOrderAmount"] = money("rub", amount);
            assert!(decode(&row, &response, Environment::Production).is_err());
        }
        response["initialOrderAmount"] = money("rub", principal);
        response["extraBond"]["aciValue"] = money("rub", rub_accrued + 1);
        assert!(decode(&row, &response, Environment::Production).is_err());
        response["extraBond"]["aciValue"] = money("rub", rub_accrued);
        row["aciValue"] = money("usd", foreign_accrued);
        assert!(decode(&row, &response, Environment::Production).is_err());
        row["aciValue"] = money("eur", foreign_accrued);
        row["minPriceIncrement"] = json!({"units":"0","nano":0});
        assert!(decode(&row, &response, Environment::Production).is_err());
    }

    #[rstest::rstest]
    #[case(100, 100, 0, 2_690_000_000, 2_238_387, 1_000_034)]
    #[case(1_000, 0, 35_000_000, 605_200, 5_036, 10_000_000)]
    fn production_bond_fx_applies_lot_before_rounding(
        #[case] lot: i64,
        #[case] face: i64,
        #[case] nano: i64,
        #[case] accrued: i64,
        #[case] rub_accrued: i64,
        #[case] principal: i64,
    ) {
        let rub = |cents: i64| {
            json!({
                "currency":"rub","units":(cents / 100).to_string(),"nano":(cents % 100) * 10_000_000
            })
        };
        let mut row = bond();
        row["lot"] = json!(lot);
        row["minPriceIncrement"] = json!({"units":"0","nano":100_000});
        row["nominal"] = json!({"currency":"usd","units":face.to_string(),"nano":nano});
        row["aciValue"] = json!({
            "currency":"usd","units":(accrued / 1_000_000_000).to_string(),
            "nano":accrued % 1_000_000_000
        });
        let mut response = preview();
        response["extraBond"]["nominalConversionRate"] = json!({"units":"83","nano":211_400_000});
        response["extraBond"]["aciValue"] = rub(rub_accrued);
        response["initialOrderAmount"] = rub(principal);
        let terms = decode(&row, &response, Environment::Production).unwrap();
        assert_eq!(terms.money.lot_size, Decimal::from(lot));
        response["initialOrderAmount"] = rub(principal + 1);
        assert!(decode(&row, &response, Environment::Production).is_err());
    }

    #[rstest::rstest]
    fn rejects_missing_or_inconsistent_price_estimates() {
        let row = bond();

        for rate in [
            Value::Null,
            json!({}),
            json!({"units":"-1"}),
            json!({"units":"1","nano":-5}),
            json!({"nano":1_000_000_000}),
        ] {
            let mut response = preview();
            response["extraBond"]["nominalConversionRate"] = rate;
            assert!(decode(&row, &response, Environment::Sandbox).is_err());
        }

        for (field, invalid) in [
            ("lotsRequested", json!("2")),
            (
                "initialOrderAmount",
                json!({"currency":"usd","units":"10000"}),
            ),
            (
                "initialOrderAmount",
                json!({"currency":"rub","units":"100"}),
            ),
        ] {
            let mut response = preview();
            response[field] = invalid;
            assert!(decode(&row, &response, Environment::Sandbox).is_err());
        }
    }

    #[tokio::test]
    async fn rejects_invalid_observation_requests_before_catalog_access() {
        let client =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();
        let selection = [(InstrumentFamily::Bond, InstrumentId::from("TEST-TQCB.MOEX"))];

        for (account, age) in [("", 1), ("account", 0), ("account", 120_000_000_001)] {
            let err = client
                .moex_instruments_with_broker_fx(&selection, account, age)
                .await
                .unwrap_err();
            assert!(err.to_string().starts_with("invalid "));
        }
    }
}

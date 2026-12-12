//! Explicit UID and sourced dated instrument identity validation for T-Bank.
//!
//! Current broker metadata is evidence of current terms, not historical terms.
//! The caller supplies independently retained and authenticated publications.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use anyhow::Context;
use async_trait::async_trait;
use jiff::Timestamp;
use nautilus_common::providers::{InstrumentProvider, InstrumentStore};
use nautilus_core::{
    UnixNanos, datetime::try_datetime_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_model::{
    financial::{DatedTerms, MarginRates, MoneyTerms, QuoteConvention, TermsBook},
    identifiers::{InstrumentId, Symbol},
    instruments::{Bond, Equity, InstrumentAny},
    types::{Currency, Price},
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    catalog::{CatalogIdentity, InstrumentCatalog},
    common::segment,
    live_instruments,
    market::MarketMapping,
    tbank::{InstrumentKind, Quotation, TBankClient, evidence_digest},
};

/// Endpoint family is explicit rather than guessed from ticker or FIGI.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstrumentFamily {
    Share,
    Fund,
    Currency,
    Bond,
    Future,
    Option,
}

impl InstrumentFamily {
    const fn method(self) -> &'static str {
        match self {
            Self::Share => "ShareBy",
            Self::Fund => "EtfBy",
            Self::Currency => "CurrencyBy",
            Self::Bond => "BondBy",
            Self::Future => "FutureBy",
            Self::Option => "OptionBy",
        }
    }
}

/// Manifest binding from an external, sourced native instrument definition.
/// Identity, board, lot size and economics must agree with the broker response.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstrumentManifest {
    pub mapping: MarketMapping,
    pub family: InstrumentFamily,
    pub position_uid: String,
    pub ticker: String,
    pub class_code: String,
    pub exchange: String,
    pub isin: Option<String>,
    pub expected_expiry: Option<UnixNanos>,
    pub expected_activation: Option<UnixNanos>,
    pub expected_underlying_units: Option<Decimal>,
}

/// Validated observation. It does not grant execution authorization or establish
/// historical terms, and is not a replacement for an `InstrumentAny` definition.
#[derive(Clone, Debug)]
pub struct VerifiedInstrument {
    pub manifest: InstrumentManifest,
    pub terms_id: String,
    pub min_price_increment: Decimal,
    pub observed_at: UnixNanos,
    pub api_trade_available: bool,
    pub buy_available: bool,
    pub sell_available: bool,
    pub source: Value,
}

#[derive(Deserialize)]
struct WireMoney {
    currency: String,
    #[serde(flatten)]
    value: Quotation,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireInstrument {
    uid: String,
    position_uid: String,
    ticker: String,
    class_code: String,
    exchange: String,
    currency: String,
    lot: u32,
    isin: Option<String>,
    min_price_increment: Quotation,
    nominal: Option<WireMoney>,
    min_price_increment_amount: Option<Quotation>,
    basic_asset_size: Option<Quotation>,
    expiration_date: Option<Timestamp>,
    first_trade_date: Option<Timestamp>,
    payment_type: Option<String>,
    settlement_type: Option<String>,
    settlement_currency: Option<String>,
    #[serde(default)]
    api_trade_available_flag: bool,
    #[serde(default)]
    buy_available_flag: bool,
    #[serde(default)]
    sell_available_flag: bool,
}

#[derive(Deserialize)]
struct WireResponse {
    instrument: WireInstrument,
}

impl InstrumentManifest {
    fn validate(&self) -> anyhow::Result<()> {
        self.mapping.validate()?;

        for field in [
            &self.position_uid,
            &self.ticker,
            &self.class_code,
            &self.exchange,
        ] {
            anyhow::ensure!(
                !field.is_empty()
                    && field.len() <= 128
                    && field.trim() == field
                    && !field.chars().any(char::is_control),
                "invalid manifest identity"
            );
        }

        if let Some(isin) = &self.isin {
            segment(isin)?;
        }

        if matches!(
            self.family,
            InstrumentFamily::Future | InstrumentFamily::Option
        ) {
            let expiry = self.expected_expiry.context("missing derivative expiry")?;
            let activation = self
                .expected_activation
                .context("missing derivative activation")?;
            anyhow::ensure!(
                activation < expiry
                    && self
                        .expected_underlying_units
                        .is_some_and(|units| units > Decimal::ZERO),
                "invalid derivative manifest economics"
            );
        } else {
            anyhow::ensure!(
                self.expected_expiry.is_none()
                    && self.expected_activation.is_none()
                    && self.expected_underlying_units.is_none(),
                "unexpected derivative fields"
            );
        }
        Ok(())
    }

    /// Validate retained broker reference data against the published terms at
    /// the specified observation time, using the same checks as a fresh query.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent manifest mappings, instrument economics and
    /// stale terms.
    pub fn verify_reference(
        &self,
        source: Value,
        book: &TermsBook,
        observed: UnixNanos,
    ) -> anyhow::Result<VerifiedInstrument> {
        let terms = book.resolve(self.mapping.instrument, observed, observed)?;
        verify(source, self, terms, observed)
    }
}

fn check_derivative(row: &WireInstrument, manifest: &InstrumentManifest) -> anyhow::Result<()> {
    anyhow::ensure!(
        row.basic_asset_size
            .as_ref()
            .context("missing derivative underlying size")?
            .decimal()?
            == manifest
                .expected_underlying_units
                .context("missing expected underlying size")?,
        "derivative underlying size mismatch",
    );
    anyhow::ensure!(
        try_datetime_to_unix_nanos(row.expiration_date.context("missing derivative expiry")?)?
            == manifest
                .expected_expiry
                .context("missing expected expiry")?
            && try_datetime_to_unix_nanos(
                row.first_trade_date
                    .context("missing derivative activation")?
            )? == manifest
                .expected_activation
                .context("missing expected activation")?,
        "derivative lifecycle dates mismatch",
    );
    Ok(())
}

fn check_money(
    value: Option<&WireMoney>,
    expected: Decimal,
    currency: Currency,
) -> anyhow::Result<()> {
    let row = value.context("missing broker nominal")?;
    anyhow::ensure!(
        row.currency.to_ascii_uppercase() == currency.code.as_str()
            && row.value.decimal()? == expected,
        "broker nominal or currency conflicts with terms"
    );
    Ok(())
}

fn verify(
    value: Value,
    manifest: &InstrumentManifest,
    terms: &DatedTerms,
    observed: UnixNanos,
) -> anyhow::Result<VerifiedInstrument> {
    manifest.validate()?;
    anyhow::ensure!(
        terms.instrument == manifest.mapping.instrument
            && terms.available_at <= observed
            && terms.effective_from <= observed
            && terms.effective_to.is_none_or(|end| observed < end),
        "broker observation requires current published terms"
    );
    terms.money.validate()?;
    let wire: WireResponse = serde_json::from_value(value.clone())?;
    let row = wire.instrument;
    anyhow::ensure!(
        row.uid == manifest.mapping.uid
            && row.position_uid == manifest.position_uid
            && row.ticker == manifest.ticker
            && row.class_code == manifest.class_code
            && row.exchange == manifest.exchange,
        "broker identity conflicts with explicit manifest"
    );
    anyhow::ensure!(
        row.currency.to_ascii_uppercase() == terms.money.currency.code.as_str(),
        "broker settlement currency conflicts with terms"
    );
    anyhow::ensure!(
        row.lot == manifest.mapping.lot_size && Decimal::from(row.lot) == terms.money.lot_size,
        "broker lot size conflicts with terms"
    );

    if let Some(expected) = &manifest.isin {
        anyhow::ensure!(
            row.isin.as_ref() == Some(expected),
            "broker ISIN conflicts with manifest"
        );
    }
    let increment = row.min_price_increment.decimal()?;
    anyhow::ensure!(
        increment == terms.money.price_increment
            && Price::from_decimal_dp(increment, manifest.mapping.price_precision)?.as_decimal()
                == increment,
        "broker price increment conflicts with terms or native precision"
    );

    match (manifest.family, terms.money.quotation) {
        (InstrumentFamily::Share | InstrumentFamily::Fund, QuoteConvention::CurrencyPerUnit) => {}
        (
            InstrumentFamily::Currency,
            QuoteConvention::CurrencyPerQuoteNominal { quote_nominal },
        ) => {
            // The base currency itself is explicit in the broker nominal; the caller must
            // additionally bind it through the native FX definition before live admission.
            let nominal = row.nominal.as_ref().context("missing FX nominal")?;
            let _: Currency = nominal.currency.to_ascii_uppercase().parse()?;
            anyhow::ensure!(
                nominal.value.decimal()? == quote_nominal,
                "FX quote nominal mismatch"
            );
        }
        (
            InstrumentFamily::Bond,
            QuoteConvention::CleanPercent {
                nominal,
                nominal_currency,
                ..
            },
        ) => {
            check_money(row.nominal.as_ref(), nominal, nominal_currency)?;
        }
        (InstrumentFamily::Future, QuoteConvention::Points { tick_value }) => {
            anyhow::ensure!(
                row.min_price_increment_amount
                    .as_ref()
                    .context("missing futures monetary tick")?
                    .decimal()?
                    == tick_value,
                "futures monetary tick mismatch"
            );
            check_derivative(&row, manifest)?;
        }
        (InstrumentFamily::Option, QuoteConvention::CurrencyPerUnit) => {
            anyhow::ensure!(
                row.payment_type.as_deref() == Some("OPTION_PAYMENT_TYPE_PREMIUM")
                    && row.settlement_type.as_deref()
                        == Some("OPTION_EXECUTION_TYPE_CASH_SETTLEMENT")
                    && row
                        .settlement_currency
                        .as_deref()
                        .is_some_and(|currency| currency
                            .eq_ignore_ascii_case(terms.money.currency.code.as_str())),
                "unsupported option premium or settlement terms",
            );
            check_derivative(&row, manifest)?;
        }
        _ => anyhow::bail!("instrument family and quote convention mismatch"),
    }
    Ok(VerifiedInstrument {
        manifest: manifest.clone(),
        terms_id: terms.id.clone(),
        min_price_increment: increment,
        observed_at: observed,
        api_trade_available: row.api_trade_available_flag,
        buy_available: row.buy_available_flag,
        sell_available: row.sell_available_flag,
        source: value,
    })
}

impl VerifiedInstrument {
    pub(crate) fn production_bond_nominal(&self) -> anyhow::Result<Decimal> {
        anyhow::ensure!(
            self.manifest.family == InstrumentFamily::Bond,
            "bond reference required"
        );
        let row = &self.source["instrument"];
        for field in ["floatingCouponFlag", "perpetualFlag", "amortizationFlag"] {
            anyhow::ensure!(row[field] == false, "production bond requires fixed terms");
        }
        let currency = Currency::RUB();
        let nominal = crate::live_instruments::money(&row["nominal"], currency)?;
        let initial = crate::live_instruments::money(&row["initialNominal"], currency)?;
        anyhow::ensure!(
            nominal > Decimal::ZERO && nominal == initial,
            "production bond requires unchanged RUB nominal"
        );
        anyhow::ensure!(
            self.manifest.mapping.lot_size == 1,
            "production bonds require one security per lot"
        );
        Ok(nominal)
    }

    pub(crate) fn bond_accrued(&self) -> anyhow::Result<Decimal> {
        crate::live_instruments::money(&self.source["instrument"]["aciValue"], Currency::RUB())
    }

    /// Constructs a checked bond definition from retained broker metadata and
    /// independently sourced activation and maturity dates. This does not admit
    /// orders or register an `InstrumentAny` in the engine.
    ///
    /// # Errors
    /// Returns an error if it encounters non-bonds, changed retained evidence, unsupported bond
    /// economics and lifecycle dates inconsistent with the observation timestamp.
    pub fn bond_definition(
        &self,
        book: &TermsBook,
        activation_at: UnixNanos,
        maturity_at: UnixNanos,
    ) -> anyhow::Result<Bond> {
        anyhow::ensure!(
            self.manifest.family == InstrumentFamily::Bond,
            "not a verified bond"
        );
        let terms = book.resolve(
            self.manifest.mapping.instrument,
            self.observed_at,
            self.observed_at,
        )?;
        anyhow::ensure!(
            terms.id == self.terms_id,
            "bond observation terms identity changed"
        );
        let retained = verify(self.source.clone(), &self.manifest, terms, self.observed_at)?;
        anyhow::ensure!(
            retained.min_price_increment == self.min_price_increment,
            "bond observation tick changed"
        );
        Bond::new(
            self.manifest.mapping.instrument,
            Symbol::from(self.manifest.ticker.as_str()),
            activation_at,
            maturity_at,
            self.observed_at,
            self.observed_at,
            self.manifest.mapping.price_precision,
            book,
        )
    }
}

impl TBankClient {
    /// Resolve board-qualified MOEX shares from one complete Shares response.
    /// The resulting universe can be reused by the native data client.
    ///
    /// # Errors
    /// Returns an error if a requested identity is absent, ambiguous or inexact.
    pub async fn moex_shares(
        &self,
        ids: &[InstrumentId],
    ) -> anyhow::Result<(TBankInstrumentUniverse, Vec<Equity>)> {
        anyhow::ensure!(!ids.is_empty(), "expected at least one share");
        let catalog = self.instrument_catalog(InstrumentKind::Shares).await?;
        let observed_at = get_atomic_clock_realtime().get_time_ns();
        let rows = catalog["instruments"]
            .as_array()
            .context("missing Shares rows")?;
        let selections = select_shares(rows, ids)?;
        TBankInstrumentUniverse::from_shares(selections, observed_at)
    }

    /// Verifies one explicitly selected current instrument using the relevant
    /// typed broker endpoint and published native terms.
    ///
    /// # Errors
    /// Returns an error if it encounters identity drift, unpublished or out-of-date terms,
    /// missing monetary tick size, invalid lifecycle dates, or a conflicting response.
    pub async fn verify_instrument(
        &self,
        manifest: &InstrumentManifest,
        book: &TermsBook,
    ) -> anyhow::Result<VerifiedInstrument> {
        manifest.validate()?;
        let source = self
            .post(
                "InstrumentsService",
                manifest.family.method(),
                json!({"idType":"INSTRUMENT_ID_TYPE_UID", "id":manifest.mapping.uid}),
            )
            .await?;
        manifest.verify_reference(source, book, get_atomic_clock_realtime().get_time_ns())
    }
}

fn select_shares(rows: &[Value], ids: &[InstrumentId]) -> anyhow::Result<Vec<Value>> {
    let identities = rows
        .iter()
        .map(|row| serde_json::from_value::<CatalogIdentity>(row.clone()))
        .collect::<Result<Vec<_>, _>>()?;
    let catalog = InstrumentCatalog::new(identities)?;
    let records = rows
        .iter()
        .filter_map(|row| row["uid"].as_str().map(|uid| (uid, row)))
        .collect::<HashMap<_, _>>();
    ids.iter()
        .map(|id| {
            let listing = catalog.by_id(*id)?;
            records
                .get(listing.uid.as_str())
                .copied()
                .cloned()
                .context("missing share listing")
        })
        .collect()
}

/// Ordered, explicit T-Bank instrument selection and independent dated terms.
///
/// This configuration contains no credentials. Each data client uses its own
/// environment and credentials to authenticate the selected definitions.
#[derive(Clone, Debug)]
pub struct TBankInstrumentUniverse {
    manifests: Vec<InstrumentManifest>,
    book: Arc<TermsBook>,
    dated_history: bool,
}

impl TBankInstrumentUniverse {
    /// Validates identities before making any broker calls.
    ///
    /// # Errors
    /// Returns an error if it encounters empty selections, repeated IDs or UIDs, or mismatched symbols.
    pub fn new(manifests: Vec<InstrumentManifest>, book: Arc<TermsBook>) -> anyhow::Result<Self> {
        anyhow::ensure!(!manifests.is_empty(), "empty T-Bank instrument selection");
        let mut ids = HashSet::new();
        let mut uids = HashSet::new();

        for manifest in &manifests {
            manifest.validate()?;
            let mapping = &manifest.mapping;
            let id = mapping.instrument;
            let symbol = id.symbol.as_str();
            anyhow::ensure!(
                ids.insert(id) && uids.insert(&mapping.uid),
                "duplicate T-Bank instrument identity"
            );
            anyhow::ensure!(
                id.venue.as_str() == "MOEX"
                    && (symbol == manifest.ticker
                        || symbol == format!("{}-{}", manifest.ticker, manifest.class_code)),
                "manifest ticker or board conflicts with MOEX identity"
            );
            anyhow::ensure!(
                mapping.size_precision == 0,
                "expected integral native units"
            );
        }
        Ok(Self {
            manifests,
            book,
            dated_history: true,
        })
    }

    /// Builds a data-only selection and its native equities from MOEX Shares rows.
    /// The observed grid applies to current data. It grants no trading authority.
    ///
    /// # Errors
    /// Returns an error if any listing is ambiguous, unsupported, or inexact.
    pub fn from_shares(
        rows: Vec<Value>,
        observed_at: UnixNanos,
    ) -> anyhow::Result<(Self, Vec<Equity>)> {
        let mut selections = Vec::with_capacity(rows.len());
        let mut publications = Vec::with_capacity(rows.len());

        for row in &rows {
            let identity: CatalogIdentity = serde_json::from_value(row.clone())?;
            let instrument = identity.instrument_id()?;
            anyhow::ensure!(
                instrument.venue.as_str() == "MOEX"
                    && row["shareType"]
                        .as_str()
                        .is_some_and(|kind| kind.starts_with("SHARE_TYPE_")),
                "expected a MOEX share listing"
            );
            let reference: WireInstrument = serde_json::from_value(row.clone())?;
            let tick = reference.min_price_increment.decimal()?.normalize();
            let price_precision = u8::try_from(tick.scale())?;
            let price = Price::from_decimal_dp(tick, price_precision)?;
            anyhow::ensure!(
                tick > Decimal::ZERO && price.as_decimal() == tick,
                "invalid share tick"
            );
            let mapping = MarketMapping {
                instrument,
                uid: reference.uid.clone(),
                price_precision,
                size_precision: 0,
                lot_size: reference.lot,
            };
            publications.push(DatedTerms {
                id: reference.uid,
                instrument,
                effective_from: observed_at,
                effective_to: None,
                available_at: observed_at,
                source_sha256: evidence_digest(&serde_json::to_vec(row)?),
                supersedes: None,
                money: MoneyTerms {
                    currency: reference.currency.to_ascii_uppercase().parse()?,
                    lot_size: Decimal::from(reference.lot),
                    quantity_increment: Decimal::ONE,
                    price_increment: tick,
                    quotation: QuoteConvention::CurrencyPerUnit,
                    margin: MarginRates::default(),
                },
            });
            selections.push(InstrumentManifest {
                mapping,
                family: InstrumentFamily::Share,
                position_uid: reference.position_uid,
                ticker: reference.ticker,
                class_code: reference.class_code,
                exchange: reference.exchange,
                isin: reference.isin,
                expected_expiry: None,
                expected_activation: None,
                expected_underlying_units: None,
            });
        }
        let mut universe = Self::new(selections, Arc::new(TermsBook::new(publications)?))?;
        universe.dated_history = false;
        let mut equities = Vec::with_capacity(rows.len());

        for (manifest, row) in universe.manifests.iter().zip(rows) {
            let verified = manifest.verify_reference(
                json!({"instrument":row}),
                &universe.book,
                observed_at,
            )?;
            let InstrumentAny::Equity(equity) =
                live_instruments::definition(&verified, &universe.book, None)?.instrument
            else {
                anyhow::bail!("expected a native share");
            };
            equities.push(equity);
        }
        Ok((universe, equities))
    }

    /// Reconstructs one instrument from a retained broker response at its observation time.
    /// No current broker information is introduced into historical replay.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent identities or economics, missing publications,
    /// or futures requiring a current margin observation.
    pub fn load_reference(
        &self,
        id: InstrumentId,
        source: Value,
        observed_at: UnixNanos,
    ) -> anyhow::Result<InstrumentAny> {
        let manifest = self
            .manifests
            .iter()
            .find(|m| m.mapping.instrument == id)
            .context("unconfigured T-Bank instrument")?;
        let verified = manifest.verify_reference(source, &self.book, observed_at)?;
        Ok(live_instruments::definition(&verified, &self.book, None)?.instrument)
    }

    /// Reverify every configured manifest against the selected broker environment.
    ///
    /// # Errors
    /// Returns an error if any instrument fails the identity or economic checks.
    pub async fn verify_all(
        &self,
        client: &TBankClient,
    ) -> anyhow::Result<Vec<VerifiedInstrument>> {
        let mut verified = Vec::with_capacity(self.manifests.len());

        for manifest in &self.manifests {
            verified.push(client.verify_instrument(manifest, &self.book).await?);
        }
        Ok(verified)
    }

    pub(crate) fn mappings(&self) -> impl Iterator<Item = &MarketMapping> {
        self.manifests.iter().map(|m| &m.mapping)
    }

    pub(crate) fn historical_terms(&self) -> Option<Arc<TermsBook>> {
        self.dated_history.then(|| Arc::clone(&self.book))
    }

    fn select(&self, ids: &[InstrumentId]) -> anyhow::Result<Vec<&InstrumentManifest>> {
        let mut seen = HashSet::new();

        ids.iter()
            .map(|id| {
                anyhow::ensure!(seen.insert(id), "duplicate requested instrument {id}");
                self.manifests
                    .iter()
                    .find(|item| item.mapping.instrument == *id)
                    .with_context(|| format!("unconfigured T-Bank instrument {id}"))
            })
            .collect()
    }
}

/// Native instrument provider for an explicitly selected T-Bank universe.
#[derive(Debug)]
pub struct TBankInstrumentProvider {
    client: TBankClient,
    universe: TBankInstrumentUniverse,
    store: InstrumentStore,
}

impl TBankInstrumentProvider {
    /// Creates an empty provider without performing network I/O.
    #[must_use]
    pub fn new(client: TBankClient, universe: TBankInstrumentUniverse) -> Self {
        Self {
            client,
            universe,
            store: InstrumentStore::new(),
        }
    }

    // Stage the whole selection before replacing any cached definition.
    pub(crate) async fn refresh(&mut self, ids: Option<&[InstrumentId]>) -> anyhow::Result<()> {
        let manifests = match ids {
            Some(ids) => self.universe.select(ids)?,
            None => self.universe.manifests.iter().collect(),
        };
        let mut staged = Vec::with_capacity(manifests.len());

        for manifest in manifests {
            let verified = self
                .client
                .verify_instrument(manifest, &self.universe.book)
                .await?;
            let definition =
                live_instruments::current_definition(&self.client, &verified, &self.universe.book)
                    .await?;
            staged.push((verified, definition.instrument));
        }
        let now = get_atomic_clock_realtime().get_time_ns();

        for (verified, _) in &staged {
            let current =
                self.universe
                    .book
                    .resolve(verified.manifest.mapping.instrument, now, now)?;
            anyhow::ensure!(
                current.id == verified.terms_id,
                "terms changed while loading instruments"
            );
        }

        if ids.is_none() {
            self.store.clear();
            self.store.set_initialized();
        }
        self.store
            .add_bulk(staged.into_iter().map(|(_, item)| item).collect());
        Ok(())
    }

    pub(crate) fn universe(&self) -> &TBankInstrumentUniverse {
        &self.universe
    }

    fn check_filters(filters: Option<&HashMap<String, String>>) -> anyhow::Result<()> {
        anyhow::ensure!(
            filters.is_none_or(HashMap::is_empty),
            "unsupported T-Bank instrument filters"
        );
        Ok(())
    }
}

#[async_trait(?Send)]
impl InstrumentProvider for TBankInstrumentProvider {
    fn store(&self) -> &InstrumentStore {
        &self.store
    }

    fn store_mut(&mut self) -> &mut InstrumentStore {
        &mut self.store
    }

    async fn load_all(&mut self, filters: Option<&HashMap<String, String>>) -> anyhow::Result<()> {
        Self::check_filters(filters)?;
        self.refresh(None).await
    }

    async fn load_ids(
        &mut self,
        ids: &[InstrumentId],
        filters: Option<&HashMap<String, String>>,
    ) -> anyhow::Result<()> {
        Self::check_filters(filters)?;
        self.refresh(Some(ids)).await
    }

    async fn load(
        &mut self,
        id: &InstrumentId,
        filters: Option<&HashMap<String, String>>,
    ) -> anyhow::Result<()> {
        self.load_ids(&[*id], filters).await
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::tbank::Environment;

    pub(crate) fn manifest() -> InstrumentManifest {
        InstrumentManifest {
            mapping: MarketMapping {
                instrument: "SBER.MOEX".parse().unwrap(),
                uid: "uid".into(),
                price_precision: 2,
                size_precision: 0,
                lot_size: 10,
            },
            family: InstrumentFamily::Share,
            position_uid: "position".into(),
            ticker: "SBER".into(),
            class_code: "TQBR".into(),
            exchange: "MOEX".into(),
            isin: Some("RU0009029540".into()),
            expected_expiry: None,
            expected_activation: None,
            expected_underlying_units: None,
        }
    }
    fn terms() -> DatedTerms {
        DatedTerms {
            id: "terms".into(),
            instrument: manifest().mapping.instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 2_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: "RUB".parse().unwrap(),
                lot_size: Decimal::from(10),
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        }
    }
    fn share() -> Value {
        json!({"instrument":{"uid":"uid","positionUid":"position","ticker":"SBER","classCode":"TQBR",
            "exchange":"MOEX","currency":"rub","lot":10,"isin":"RU0009029540",
            "minPriceIncrement":{"nano":10_000_000},"apiTradeAvailableFlag":true}})
    }

    pub(crate) fn listing() -> Value {
        let mut row = share()["instrument"].clone();
        row["shareType"] = json!("SHARE_TYPE_COMMON");
        row["realExchange"] = json!("REAL_EXCHANGE_MOEX");
        row
    }

    #[rstest::rstest]
    fn share_snapshot_uses_the_same_native_definition_as_archived_references() {
        let at = UnixNanos::from(20_u64);
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let (universe, equities) =
            TBankInstrumentUniverse::from_shares(vec![listing()], at).unwrap();
        let equity = &equities[0];
        assert_eq!(equity.id, id);
        assert_eq!(equity.price_increment.as_decimal(), Decimal::new(1, 2));
        assert_eq!(equity.lot_size.unwrap().as_decimal(), Decimal::TEN);
        assert_eq!(equity.isin.unwrap().as_str(), "RU0009029540");
        assert_eq!(equity.ts_init, at);
        assert!(universe.historical_terms().is_none());
        let InstrumentAny::Equity(replayed) = universe.load_reference(id, share(), at).unwrap()
        else {
            panic!("expected an equity");
        };
        assert_eq!(replayed.price_increment, equity.price_increment);
        assert_eq!(replayed.lot_size, equity.lot_size);
        assert!(universe.load_reference(id, share(), 19_u64.into()).is_err());
        let mut changed = share();
        changed["instrument"]["lot"] = json!(1);
        assert!(universe.load_reference(id, changed, at).is_err());
    }

    #[rstest::rstest]
    fn share_selection_is_ordered_and_rejects_ambiguous_listings() {
        let first = InstrumentId::from("SBER-TQBR.MOEX");
        let second = InstrumentId::from("SBER-TQTF.MOEX");
        let mut other = listing();
        other["classCode"] = json!("TQTF");
        other["uid"] = json!("another");
        let selected = select_shares(&[listing(), other.clone()], &[second, first]).unwrap();
        assert_eq!(selected[0]["uid"], "another");
        assert_eq!(selected[1]["uid"], "uid");
        other["classCode"] = json!("TQBR");
        assert!(select_shares(&[listing(), other.clone()], &[first]).is_err());
        assert!(select_shares(&[listing()], &[second]).is_err());
        assert!(
            TBankInstrumentUniverse::from_shares(vec![listing(), other], 20_u64.into()).is_err()
        );
        let mut foreign = listing();
        foreign["realExchange"] = json!("REAL_EXCHANGE_RTS");
        assert!(TBankInstrumentUniverse::from_shares(vec![foreign], 20_u64.into()).is_err());
    }

    #[tokio::test]
    async fn provider_rejects_invalid_selections_before_fetching_a_prefix() {
        let (universe, mut equities) =
            TBankInstrumentUniverse::from_shares(vec![listing()], 20_u64.into()).unwrap();
        let client =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();
        let mut provider = TBankInstrumentProvider::new(client, universe);
        let id = equities[0].id;
        provider
            .store_mut()
            .add(InstrumentAny::Equity(equities.remove(0)));
        let unknown = InstrumentId::from("OTHER-TQBR.MOEX");
        let error = provider.load_ids(&[id, unknown], None).await.unwrap_err();
        assert!(error.to_string().contains("unconfigured T-Bank instrument"));
        assert!(provider.load_ids(&[id, id], None).await.is_err());
        assert!(provider.load(&unknown, None).await.is_err());
        let filters = HashMap::from([("unsupported".to_string(), String::new())]);
        assert!(provider.load_all(Some(&filters)).await.is_err());
        assert_eq!(provider.store().count(), 1);
        assert!(provider.store().contains(&id));
        assert!(!provider.store().is_initialized());
    }

    #[rstest::rstest]
    fn verified_bond_builds_native_definition_without_equity_surrogate() {
        let mut manifest = manifest();
        manifest.family = InstrumentFamily::Bond;
        let mut terms = terms();
        terms.money.quotation = QuoteConvention::CleanPercent {
            nominal: Decimal::from(1000),
            nominal_currency: terms.money.currency,
            nominal_fx: None,
        };
        let mut source = share();
        source["instrument"]["nominal"] = json!({"currency":"rub","units":"1000","nano":0});
        let observed = 10_u64.into();
        let verified = verify(source, &manifest, &terms, observed).unwrap();
        let book = TermsBook::new(vec![terms]).unwrap();
        let bond = verified
            .bond_definition(&book, 1_u64.into(), 20_u64.into())
            .unwrap();
        assert_eq!(bond.id(), manifest.mapping.instrument);
        assert_eq!(bond.lot_size(), Decimal::from(10));
        assert!(
            verified
                .bond_definition(&book, 1_u64.into(), 10_u64.into())
                .is_err()
        );
        let mut changed = verified;
        changed.source["instrument"]["nominal"]["units"] = json!("800");
        assert!(
            changed
                .bond_definition(&book, 1_u64.into(), 20_u64.into())
                .is_err()
        );
    }

    #[rstest::rstest]
    fn explicit_manifest_rejects_identity_lot_and_unpublished_terms() {
        let observed = 10_u64.into();
        let v = verify(share(), &manifest(), &terms(), observed).unwrap();
        assert_eq!(v.terms_id, "terms");
        assert!(v.api_trade_available);
        assert!(!v.buy_available);
        let mut wrong = share();
        wrong["instrument"]["lot"] = json!(1);
        assert!(verify(wrong, &manifest(), &terms(), observed).is_err());
        let mut wrong = share();
        wrong["instrument"]["classCode"] = json!("OTHER");
        assert!(verify(wrong, &manifest(), &terms(), observed).is_err());
        assert!(verify(share(), &manifest(), &terms(), 1_u64.into()).is_err());
    }

    #[rstest::rstest]
    fn futures_tick_is_not_underlying_contract_size() {
        let mut entry = manifest();
        entry.family = InstrumentFamily::Future;
        entry.expected_expiry = Some(20_u64.into());
        entry.expected_activation = Some(1_u64.into());
        entry.expected_underlying_units = Some(Decimal::from(1000));
        let mut terms = terms();
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::ONE,
        };
        let mut source = share();
        source["instrument"]["minPriceIncrementAmount"] = json!({"units":"1"});
        source["instrument"]["basicAssetSize"] = json!({"units":"1000"});
        source["instrument"]["expirationDate"] = json!("1970-01-01T00:00:00.000000020Z");
        source["instrument"]["firstTradeDate"] = json!("1970-01-01T00:00:00.000000001Z");
        assert!(verify(source.clone(), &entry, &terms, 10_u64.into()).is_ok());
        source["instrument"]["minPriceIncrementAmount"] = json!({"units":"1000"});
        assert!(verify(source, &entry, &terms, 10_u64.into()).is_err());
    }
}

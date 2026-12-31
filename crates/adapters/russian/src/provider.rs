//! Explicit UID and sourced dated instrument identity validation for T-Bank.
//!
//! Current broker metadata is evidence of current terms, not historical terms.
//! The caller supplies independently retained and authenticated publications.

mod accrual;
mod active_orders;
mod bond_fx;
mod capabilities;
mod cash_price;
mod cash_rollover;
mod derivative_preview;
mod derivative_price;
mod execution;
mod futures;
mod options;
mod sandbox;
mod snapshot;
mod uid;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard, OnceLock},
};

pub use accrual::{BondAccrualComparison, BondAccrualSnapshot, BondBoardScreen, BondLimitPreview};
pub(crate) use active_orders::ReconciledDays;
use anyhow::Context;
use async_trait::async_trait;
pub use capabilities::{
    InstrumentCapabilities, OrderCapability, OrderConstraint, ReadVerification,
};
pub use cash_rollover::{CashLotLimits, CashRolloverPlan};
pub(crate) use derivative_preview::DerivativeBatch;
pub use derivative_preview::DerivativeOrderPreview;
pub use futures::FuturesOrderMargin;
use jiff::Timestamp;
use nautilus_common::providers::{InstrumentProvider, InstrumentStore};
use nautilus_core::{
    UnixNanos, datetime::try_datetime_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_model::{
    data::{BarType, QuoteTick},
    financial::{DatedTerms, MarginRates, MoneyTerms, QuoteConvention, TermsBook},
    identifiers::{InstrumentId, Symbol},
    instruments::{Bond, BondMaturity, Equity, Instrument, InstrumentAny},
    types::{Currency, Price},
};
pub use options::OptionOrderPremium;
pub(crate) use options::premium_terms;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
pub(crate) use uid::UidListing;

pub use crate::risk::LotLimits;
use crate::{
    BarMapping,
    broker_report::{BrokerReportCoverage, BrokerReportTask},
    catalog::{CatalogIdentity, InstrumentCatalog},
    common::segment,
    live_instruments,
    market::MarketMapping,
    production_cash::ProductionCashHistoryAudit,
    tbank::{Environment, InstrumentKind, Quotation, TBankClient, evidence_digest},
};

/// Endpoint family is explicit rather than guessed from ticker or FIGI.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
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
    const fn catalog(self) -> InstrumentKind {
        match self {
            Self::Share => InstrumentKind::Shares,
            Self::Fund => InstrumentKind::Etfs,
            Self::Currency => InstrumentKind::Currencies,
            Self::Bond => InstrumentKind::Bonds,
            Self::Future => InstrumentKind::Futures,
            Self::Option => InstrumentKind::Options,
        }
    }

    fn validate_listing(self, row: &Value) -> anyhow::Result<()> {
        let markers = [
            (Self::Share, "shareType"),
            (Self::Fund, "focusType"),
            (Self::Currency, "isoCurrencyName"),
            (Self::Bond, "bondType"),
            (Self::Future, "futuresType"),
            (Self::Option, "direction"),
        ];
        anyhow::ensure!(
            markers.iter().all(|(family, key)| if *family == self {
                row[*key].is_string()
            } else {
                row.get(*key).is_none()
            }),
            "missing or conflicting listing family"
        );

        if self == Self::Share {
            anyhow::ensure!(
                row["shareType"]
                    .as_str()
                    .is_some_and(|kind| kind.starts_with("SHARE_TYPE_")),
                "expected a MOEX share listing"
            );
        }
        Ok(())
    }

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
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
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

/// Independent failures of the RFUD futures confirmation policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FuturesTermsConflict {
    PriceIncrement,
    TickValue,
    InitialMargin,
    StaleBrokerReference,
    StaleExchangeReference,
    StaleMargin,
}

/// Read-only comparison before requesting a quote. All money amounts are RUB per contract.
/// A matching comparison grants no trading authority.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct FuturesTermsComparison {
    pub instrument_id: InstrumentId,
    pub as_of_ns: u64,
    pub broker_received_ns: u64,
    pub exchange_received_ns: u64,
    pub margin_published_ns: u64,
    pub deadline_ns: u64,
    pub max_reference_age_ns: u64,
    pub max_margin_age_ns: u64,
    pub broker_source_sha256: String,
    pub exchange_source_sha256: String,
    pub last_trade_date: String,
    pub exchange_last_delivery_date: String,
    pub broker_expiry_ns: u64,
    pub broker_price_increment: Decimal,
    pub exchange_price_increment: Decimal,
    pub broker_tick_rub: Decimal,
    pub exchange_tick_rub: Decimal,
    pub broker_buy_margin_rub: Decimal,
    pub broker_sell_margin_rub: Decimal,
    pub exchange_initial_margin_rub: Option<Decimal>,
    pub conflicts: Vec<FuturesTermsConflict>,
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

fn validate_identity(field: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !field.is_empty()
            && field.len() <= 128
            && field.trim() == field
            && !field.chars().any(char::is_control),
        "invalid manifest identity"
    );
    Ok(())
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
            validate_identity(field)?;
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

    pub(crate) fn retained_derivative(
        &self,
        terms: &[DatedTerms],
        source: &[u8],
    ) -> anyhow::Result<VerifiedInstrument> {
        anyhow::ensure!(
            matches!(
                self.family,
                InstrumentFamily::Option | InstrumentFamily::Future
            ),
            "derivative reference digest or family mismatch"
        );
        self.retained_settlement_reference(terms, source)
    }

    pub(crate) fn retained_settlement_reference(
        &self,
        terms: &[DatedTerms],
        source: &[u8],
    ) -> anyhow::Result<VerifiedInstrument> {
        let [term] = terms else {
            anyhow::bail!("one original settlement terms publication required");
        };
        anyhow::ensure!(
            matches!(
                self.family,
                InstrumentFamily::Bond
                    | InstrumentFamily::Currency
                    | InstrumentFamily::Option
                    | InstrumentFamily::Future
            ) && term.source_sha256 == evidence_digest(source),
            "settlement reference digest or family mismatch"
        );
        let at = term.available_at.max(term.effective_from);
        anyhow::ensure!(
            at <= get_atomic_clock_realtime().get_time_ns(),
            "settlement publication is in the future"
        );
        let book = TermsBook::new(terms.to_vec())?;
        let row: Value = serde_json::from_slice(source)?;
        let mut verified = self.verify_reference(json!({"instrument": row}), &book, at)?;

        if matches!(
            self.family,
            InstrumentFamily::Option | InstrumentFamily::Future
        ) {
            let last =
                crate::lifecycle::timestamp(&verified.source["instrument"]["lastTradeDate"])?;
            anyhow::ensure!(
                self.expected_activation.is_some_and(|start| start <= last) && at <= last,
                "invalid retained derivative trading window"
            );
        }

        if self.family == InstrumentFamily::Option {
            live_instruments::definition(&verified, &book, None)?;
        }
        verified.api_trade_available = false;
        verified.buy_available = false;
        verified.sell_available = false;
        Ok(verified)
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
            let nominal = row.nominal.as_ref().context("missing FX nominal")?;

            if let Some(code) = value["instrument"].get("isoCurrencyName") {
                anyhow::ensure!(
                    code.as_str()
                        .is_some_and(|code| code.eq_ignore_ascii_case(&nominal.currency)),
                    "delivery currency conflicts with catalog identity"
                );
            }
            let asset = nominal.currency.to_ascii_uppercase().parse()?;
            live_instruments::delivery_multiplier(asset, terms.money.currency, quote_nominal)?;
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
    // A cash quote or order must remain inside the dated issue's life.
    // Recovery and cancellation can outlive this interval.
    pub(crate) fn require_bond_window(
        &self,
        start: UnixNanos,
        end: UnixNanos,
    ) -> anyhow::Result<()> {
        let row = &self.source["instrument"];
        anyhow::ensure!(
            self.manifest.family == InstrumentFamily::Bond
                && row["perpetualFlag"] == false
                && crate::lifecycle::timestamp(&row["placementDate"])? <= start
                && start <= end
                && end < crate::lifecycle::timestamp(&row["maturityDate"])?,
            "outside dated bond lifetime"
        );
        Ok(())
    }

    pub(crate) fn short_enabled(&self) -> Option<bool> {
        self.source["instrument"]["shortEnabledFlag"].as_bool()
    }

    pub(crate) fn require_derivative_window(&self, at: UnixNanos) -> anyhow::Result<()> {
        if matches!(
            self.manifest.family,
            InstrumentFamily::Future | InstrumentFamily::Option
        ) {
            anyhow::ensure!(
                in_derivative_window(&self.source["instrument"], at)?,
                "outside derivative trading lifetime"
            );
        }
        Ok(())
    }

    // Reverify the typed broker identity and terms, retaining the original
    // deliverable and contract details for the lifetime of an execution scope.
    pub(crate) async fn refreshed(
        &self,
        client: &TBankClient,
        book: &TermsBook,
    ) -> anyhow::Result<Self> {
        let current = client.verify_instrument(&self.manifest, book).await?;
        self.check_execution_refresh(&current)?;
        Ok(current)
    }

    // Both observations come from the same typed endpoint. Unlike an archived
    // listing, a live refresh cannot drop a previously supplied contract field.
    pub(crate) fn check_execution_refresh(&self, current: &Self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.manifest == current.manifest,
            "execution refresh changed the verified instrument mapping"
        );
        let family = self.manifest.family;
        let original = &self.source["instrument"];
        let row = &current.source["instrument"];
        anyhow::ensure!(
            current.observed_at >= self.observed_at,
            "execution reference predates original verification"
        );
        anyhow::ensure!(
            listing_details(family, original)? == listing_details(family, row)?,
            "broker definition conflicts with verified execution reference"
        );
        Ok(())
    }

    fn check_details(&self, expected: &ListingDetails) -> anyhow::Result<()> {
        let row = &self.source["instrument"];
        let current = listing_details(self.manifest.family, row)?;
        // Compact legacy references lack all three share-specific fields.
        let legacy_share = self.manifest.family == InstrumentFamily::Share
            && current.asset_uid.is_none()
            && current.nominal.is_none()
            && row.get("shareType").is_none();
        anyhow::ensure!(
            current.figi == expected.figi
                && current.asset_uid == expected.asset_uid
                && current.nominal == expected.nominal
                && (expected.last_trade.is_none() || current.last_trade == expected.last_trade)
                && (expected.futures_type.is_none()
                    || current.futures_type == expected.futures_type)
                && (expected.underlying_position.is_none()
                    || current.underlying_position == expected.underlying_position)
                && (legacy_share || current.contract == expected.contract),
            "broker definition conflicts with catalog listing"
        );
        Ok(())
    }

    // A current nominal equal to the original amount does not rule out
    // indexation. Require explicit evidence for new exposure and repricing,
    // without blocking reconciliation of older orders.
    pub(crate) fn production_bond_order_nominal(&self) -> anyhow::Result<Decimal> {
        anyhow::ensure!(
            self.source["instrument"]["indexedNominalFlag"] == false,
            "production bond order requires an explicitly non-indexed nominal"
        );
        self.production_bond_nominal()
    }

    pub(crate) fn production_bond_nominal(&self) -> anyhow::Result<Decimal> {
        let nominal = self.production_bond_history_nominal()?;
        let row = &self.source["instrument"];

        // Undated floating issues can still be reconciled from historical
        // cash flows. A trading route needs a verifiable accrual window.
        if row["floatingCouponFlag"] == true {
            anyhow::ensure!(
                crate::lifecycle::timestamp(&row["placementDate"])?
                    < crate::lifecycle::timestamp(&row["maturityDate"])?,
                "invalid floating bond lifetime"
            );
        }
        Ok(nominal)
    }

    // Pin the same contract fields as a live refresh, excluding mutable ACI.
    // The broker UID and terms ID alone do not identify a coupon revision.
    pub(crate) fn floating_bond_contract(&self) -> anyhow::Result<Option<Box<str>>> {
        if self.manifest.family != InstrumentFamily::Bond
            || self.source["instrument"]["floatingCouponFlag"] != true
        {
            return Ok(None);
        }
        let details = listing_details(InstrumentFamily::Bond, &self.source["instrument"])?;
        Ok(Some(
            evidence_digest(&serde_json::to_vec(&details)?).into_boxed_str(),
        ))
    }

    pub(crate) fn requires_reported_bond_quote(&self) -> bool {
        let row = &self.source["instrument"];
        self.manifest.family == InstrumentFamily::Bond
            && (row["indexedNominalFlag"] == true || row["amortizationFlag"] == true)
    }

    // Historical accrual and coupon credits come from executed operations.
    // Floating coupons need explicit evidence that principal is not indexed.
    pub(crate) fn production_bond_history_nominal(&self) -> anyhow::Result<Decimal> {
        anyhow::ensure!(
            self.manifest.family == InstrumentFamily::Bond,
            "bond reference required"
        );
        let row = &self.source["instrument"];
        // Legacy fixed-coupon references may omit the flag. Even if the
        // face has returned to par, today's indexed face cannot price a fill.
        let fixed_principal = row["indexedNominalFlag"] == false;
        anyhow::ensure!(
            (row["floatingCouponFlag"] == false
                && (row.get("indexedNominalFlag").is_none() || fixed_principal))
                || (row["floatingCouponFlag"] == true && fixed_principal),
            "unsupported production bond coupon or indexation"
        );

        for field in ["perpetualFlag", "amortizationFlag"] {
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

    // Price-independent requirements shared by the account report and the
    // standalone cash limit check. Recovery can still use historical terms.
    pub(crate) fn cash_bond_order_nominal(
        &self,
        terms: &DatedTerms,
        environment: Environment,
    ) -> anyhow::Result<Decimal> {
        let rub = Currency::RUB();
        let nominal = match environment {
            Environment::Production => self.production_bond_order_nominal()?,
            Environment::Sandbox => {
                live_instruments::money(&self.source["instrument"]["nominal"], rub)?
            }
        };
        anyhow::ensure!(
            terms.money.currency == rub
                && terms.money.quotation
                    == (QuoteConvention::CleanPercent {
                        nominal,
                        nominal_currency: rub,
                        nominal_fx: None,
                    })
                && self.bond_accrued()? >= Decimal::ZERO,
            "inconsistent cash bond terms"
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
        self.bond_with_maturity(book, activation_at, BondMaturity::Dated(maturity_at))
    }

    pub(crate) fn bond_with_maturity(
        &self,
        book: &TermsBook,
        activation_at: UnixNanos,
        maturity_at: BondMaturity,
    ) -> anyhow::Result<Bond> {
        self.bond_available_at(book, activation_at, maturity_at, self.observed_at)
    }

    fn bond_available_at(
        &self,
        book: &TermsBook,
        activation_at: UnixNanos,
        maturity_at: BondMaturity,
        available_at: UnixNanos,
    ) -> anyhow::Result<Bond> {
        let perpetual = self.source["instrument"]["perpetualFlag"]
            .as_bool()
            .unwrap_or(false);
        anyhow::ensure!(
            perpetual == (maturity_at == BondMaturity::Perpetual),
            "bond maturity disagrees with perpetual flag"
        );
        anyhow::ensure!(
            self.manifest.family == InstrumentFamily::Bond,
            "not a verified bond"
        );
        let terms = book.resolve(
            self.manifest.mapping.instrument,
            self.observed_at,
            available_at,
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
        let bond = Bond::new_with_maturity(
            self.manifest.mapping.instrument,
            Symbol::from(self.manifest.ticker.as_str()),
            activation_at,
            maturity_at,
            self.observed_at,
            available_at,
            self.manifest.mapping.price_precision,
            book,
        )?;

        match &self.manifest.isin {
            Some(isin) => bond.with_isin(isin),
            None => Ok(bond),
        }
    }
}

pub(crate) fn ticker_and_board(id: &InstrumentId) -> anyhow::Result<(&str, &str)> {
    let (ticker, board) = id
        .symbol
        .as_str()
        .rsplit_once('-')
        .context("board-qualified instrument required")?;
    segment(ticker)?;
    segment(board)?;
    Ok((ticker, board))
}

impl InstrumentFamily {
    fn direct_lookup(self, ids: &[InstrumentId]) -> bool {
        // A single ticker can have distinct UIDs and permissions across boards.
        // Resolve small groups directly, without mixing catalog and direct rows.
        let limit = if self == Self::Share { 16 } else { 8 };
        if ids.is_empty() || ids.len() > limit {
            return false;
        }
        let one_ticker = !matches!(self, Self::Share | Self::Bond | Self::Option);
        let mut ticker = None;

        for id in ids {
            let Ok((symbol, _)) = ticker_and_board(id) else {
                return false;
            };

            if one_ticker && *ticker.get_or_insert(symbol) != symbol {
                return false;
            }
        }
        true
    }

    fn checked_listing(self, id: &InstrumentId, mut source: Value) -> anyhow::Result<Value> {
        let (ticker, board) = ticker_and_board(id)?;
        let row = source
            .get_mut("instrument")
            .context("missing broker listing")?
            .take();
        let identity: CatalogIdentity = serde_json::from_value(row.clone())?;
        anyhow::ensure!(
            identity.ticker == ticker
                && identity.class_code == board
                && identity.instrument_id()? == *id,
            "broker lookup identity mismatch"
        );
        self.validate_listing(&row)?;
        Ok(row)
    }
}

impl TBankClient {
    async fn direct_listing(
        &self,
        family: InstrumentFamily,
        id: &InstrumentId,
    ) -> anyhow::Result<Value> {
        let (ticker, board) = ticker_and_board(id)?;
        let source = self
            .post(
                "InstrumentsService",
                family.method(),
                json!({"idType":"INSTRUMENT_ID_TYPE_TICKER", "id":ticker, "classCode":board}),
            )
            .await?;
        family.checked_listing(id, source)
    }

    /// Lists MOEX identities in broker order, including inactive listings.
    /// Indicatives without a board retain their UID and have no native ID.
    /// This does not verify economics or establish permission to trade.
    ///
    /// # Errors
    /// Returns an error if the response is incomplete or a MOEX identity is ambiguous.
    pub async fn moex_catalog(
        &self,
        kind: InstrumentKind,
    ) -> anyhow::Result<Vec<(Option<InstrumentId>, CatalogIdentity)>> {
        let response = self.instrument_catalog(kind).await?;
        let rows = response["instruments"]
            .as_array()
            .context("missing instrument rows")?;
        moex_identities(kind, rows)
    }

    /// Discover MOEX identities in broker order and require every supplied
    /// identity from a prior full catalog to remain present and unchanged.
    /// Include inactive listings. Review delistings before replacing the baseline.
    ///
    /// # Errors
    /// Returns an error if the baseline is inconsistent, discovery fails or
    /// a prior identity disappears or changes.
    pub async fn refresh_moex_catalog(
        &self,
        kind: InstrumentKind,
        previous: &[(Option<InstrumentId>, CatalogIdentity)],
    ) -> anyhow::Result<Vec<(Option<InstrumentId>, CatalogIdentity)>> {
        let baseline = catalog_baseline(kind, previous)?;
        let current = self.moex_catalog(kind).await?;
        check_catalog_coverage(baseline, &current)?;
        Ok(current)
    }

    /// Build a provider of API-enabled MOEX futures or options within their
    /// trading lifetime. This does not establish session or account permissions.
    ///
    /// # Errors
    /// Returns an error if the catalog is unrelated, empty or has incomplete active contracts.
    pub async fn moex_active_derivatives(
        &self,
        kind: InstrumentKind,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        let family = match kind {
            InstrumentKind::Futures => InstrumentFamily::Future,
            InstrumentKind::Options => InstrumentFamily::Option,
            _ => anyhow::bail!("expected Futures or Options catalog"),
        };
        let response = self.instrument_catalog(kind).await?;
        let rows = response["instruments"]
            .as_array()
            .context("missing instrument rows")?;
        let observed = get_atomic_clock_realtime().get_time_ns();
        let listings = active_derivatives(family, rows, observed)?;
        TBankInstrumentUniverse::from_listings(&listings, observed)
    }

    /// Discover active MOEX options on one board-qualified share, fund or currency.
    ///
    /// The underlying comes first, followed by matching contracts in catalog order.
    /// The optional expiry is an exact UTC timestamp. Session and account permissions
    /// must be checked separately.
    ///
    /// # Errors
    ///
    /// Returns an error if the listing is invalid, the underlying identity is inconsistent,
    /// the catalog is unavailable or the selection is empty.
    pub async fn moex_option_chain(
        &self,
        family: InstrumentFamily,
        underlying: InstrumentId,
        expiry: Option<UnixNanos>,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        anyhow::ensure!(
            matches!(
                family,
                InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Currency
            ),
            "unsupported option underlying {underlying}"
        );
        ticker_and_board(&underlying)?;
        let asset = self.moex_instruments(&[(family, underlying)]).await?;
        let options = self
            .moex_active_derivatives(InstrumentKind::Options)
            .await?;
        asset.chain_from_options(underlying, &options, expiry)
    }

    /// Discover a mixed data universe in caller order using the configured lookup policy.
    ///
    /// # Errors
    /// Returns an error if a listing is duplicated, ambiguous, unsupported or inexact.
    pub async fn moex_instruments(
        &self,
        selections: &[(InstrumentFamily, InstrumentId)],
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        self.moex_instruments_with_bond_terms(selections, Vec::new())
            .await
    }

    /// Discover a mixed selection with bounded publications for foreign bond principal.
    ///
    /// # Errors
    /// Returns an error if listings are ambiguous or terms are missing, stale or mismatched.
    pub async fn moex_instruments_with_bond_terms(
        &self,
        selections: &[(InstrumentFamily, InstrumentId)],
        bond_terms: Vec<DatedTerms>,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        let ordered = self.moex_listings(selections, false).await?;
        TBankInstrumentUniverse::from_listings_with_bond_terms(
            &ordered,
            get_atomic_clock_realtime().get_time_ns(),
            bond_terms,
        )
    }

    async fn moex_listings(
        &self,
        selections: &[(InstrumentFamily, InstrumentId)],
        direct_bonds: bool,
    ) -> anyhow::Result<Vec<(InstrumentFamily, Value)>> {
        let require_direct =
            |family| self.direct_lookups || (direct_bonds && family == InstrumentFamily::Bond);
        let mut ids = HashSet::new();
        anyhow::ensure!(!selections.is_empty(), "empty instrument selection");
        for (family, id) in selections {
            anyhow::ensure!(
                id.venue.as_str() == "MOEX" && ids.insert(*id),
                "invalid or duplicate MOEX instrument"
            );

            if require_direct(*family) {
                ticker_and_board(id)?;
            }
        }
        let mut rows = HashMap::new();

        for (family, id) in selections {
            if rows.contains_key(id) {
                continue;
            }

            let requested = selections
                .iter()
                .filter_map(|(kind, id)| (kind == family).then_some(*id))
                .collect::<Vec<_>>();

            let direct = require_direct(*family) || family.direct_lookup(&requested);
            if !direct {
                let catalog = if can_recover_directly(&requested, selections.len()) {
                    self.fetch_catalog(family.catalog()).await
                } else {
                    self.instrument_catalog(family.catalog()).await
                };

                if let Some(selected) = catalog_selection(catalog, &requested, selections.len())? {
                    rows.extend(requested.into_iter().zip(selected));
                    continue;
                }
            }

            for instrument in requested {
                let result = self.direct_listing(*family, &instrument).await;
                let listing = if direct {
                    result?
                } else {
                    result.context("direct lookup failed during T-Bank catalog recovery")?
                };
                rows.insert(instrument, listing);
            }
        }
        selections
            .iter()
            .map(|(family, id)| {
                Ok((
                    *family,
                    rows.remove(id).context("missing selected listing")?,
                ))
            })
            .collect()
    }

    /// Resolve board-qualified MOEX shares using the mixed provider lookup policy.
    /// The resulting universe can be reused by the native data client.
    ///
    /// # Errors
    /// Returns an error if a requested identity is absent, ambiguous or inexact.
    pub async fn moex_shares(
        &self,
        ids: &[InstrumentId],
    ) -> anyhow::Result<(TBankInstrumentUniverse, Vec<Equity>)> {
        anyhow::ensure!(!ids.is_empty(), "expected at least one share");
        let requested = ids
            .iter()
            .map(|&id| (InstrumentFamily::Share, id))
            .collect::<Vec<_>>();
        let rows = self.moex_listings(&requested, false).await?;
        TBankInstrumentUniverse::from_share_listings(
            rows,
            get_atomic_clock_realtime().get_time_ns(),
        )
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

/// Broker-published lifetime boundaries, independent of session status and permissions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DerivativeTradingWindow {
    pub first_trade: UnixNanos,
    pub last_trade: UnixNanos,
    pub expiry: UnixNanos,
}

impl DerivativeTradingWindow {
    fn new(
        first_trade: UnixNanos,
        last_trade: UnixNanos,
        expiry: UnixNanos,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            first_trade < last_trade && first_trade < expiry,
            "invalid derivative trading lifetime"
        );
        Ok(Self {
            first_trade,
            last_trade,
            expiry,
        })
    }

    pub(crate) fn from_listing(row: &Value) -> anyhow::Result<Self> {
        Self::new(
            crate::lifecycle::timestamp(&row["firstTradeDate"])?,
            crate::lifecycle::timestamp(&row["lastTradeDate"])?,
            crate::lifecycle::timestamp(&row["expirationDate"])?,
        )
    }

    /// The start is inclusive. Neither the final trading time nor expiry is tradable.
    #[must_use]
    pub fn contains(&self, at: UnixNanos) -> bool {
        self.first_trade <= at && at < self.last_trade && at < self.expiry
    }
}

fn in_derivative_window(row: &Value, at: UnixNanos) -> anyhow::Result<bool> {
    Ok(DerivativeTradingWindow::from_listing(row)?.contains(at))
}

fn active_derivatives(
    family: InstrumentFamily,
    rows: &[Value],
    observed: UnixNanos,
) -> anyhow::Result<Vec<(InstrumentFamily, Value)>> {
    let mut listings = Vec::new();

    visit_moex_identities(family.catalog(), rows, |row, _, _| {
        let enabled = match row.get("apiTradeAvailableFlag") {
            None => false,
            Some(flag) => flag
                .as_bool()
                .context("invalid derivative API availability")?,
        };

        if enabled && in_derivative_window(row, observed)? {
            listings.push((family, row.clone()));
        }
        Ok(())
    })?;
    anyhow::ensure!(!listings.is_empty(), "no active MOEX derivatives");
    Ok(listings)
}

fn catalog_native_id(
    kind: InstrumentKind,
    identity: &CatalogIdentity,
) -> anyhow::Result<Option<InstrumentId>> {
    segment(&identity.uid)?;
    let id = if matches!(kind, InstrumentKind::Indicatives) && identity.class_code.is_empty() {
        anyhow::ensure!(
            !identity.ticker.trim().is_empty(),
            "missing indicative ticker"
        );
        None
    } else {
        Some(identity.instrument_id()?)
    };

    if let Some(figi) = &identity.figi {
        segment(figi)?;
    }
    Ok(id)
}

fn catalog_baseline(
    kind: InstrumentKind,
    previous: &[(Option<InstrumentId>, CatalogIdentity)],
) -> anyhow::Result<HashMap<&str, &CatalogIdentity>> {
    let mut baseline = HashMap::new();
    let mut native = HashSet::new();

    for (id, identity) in previous {
        anyhow::ensure!(
            identity.venue() == "MOEX" && catalog_native_id(kind, identity)? == *id,
            "inconsistent prior MOEX identity"
        );
        anyhow::ensure!(
            id.is_none_or(|id| native.insert(id))
                && baseline.insert(identity.uid.as_str(), identity).is_none(),
            "duplicate prior MOEX identity"
        );
    }
    Ok(baseline)
}

fn check_catalog_coverage(
    mut baseline: HashMap<&str, &CatalogIdentity>,
    current: &[(Option<InstrumentId>, CatalogIdentity)],
) -> anyhow::Result<()> {
    for (_, identity) in current {
        if let Some(prior) = baseline.remove(identity.uid.as_str()) {
            anyhow::ensure!(
                prior.ticker == identity.ticker
                    && prior.class_code == identity.class_code
                    && prior.figi == identity.figi,
                "changed MOEX identity for UID {}",
                identity.uid
            );
        }
    }
    anyhow::ensure!(
        baseline.is_empty(),
        "missing {} prior MOEX identities",
        baseline.len()
    );
    Ok(())
}

// Check the full identity namespace even when the caller only needs active contracts.
fn visit_moex_identities(
    kind: InstrumentKind,
    rows: &[Value],
    mut visit: impl FnMut(&Value, Option<InstrumentId>, CatalogIdentity) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let mut ids = HashSet::new();
    let mut uids = HashSet::new();

    for row in rows {
        let mut identity = CatalogIdentity::deserialize(row)?;
        anyhow::ensure!(uids.insert(identity.uid.clone()), "duplicate catalog UID");

        if identity.venue() != "MOEX" {
            continue;
        }
        identity.figi = identity.figi.filter(|s| !s.is_empty());
        let id = catalog_native_id(kind, &identity)?;
        anyhow::ensure!(
            id.is_none_or(|id| ids.insert(id)),
            "board-qualified instrument ID collision"
        );
        visit(row, id, identity)?;
    }
    Ok(())
}

fn moex_identities(
    kind: InstrumentKind,
    rows: &[Value],
) -> anyhow::Result<Vec<(Option<InstrumentId>, CatalogIdentity)>> {
    let mut identities = Vec::new();
    visit_moex_identities(kind, rows, |_, id, identity| {
        identities.push((id, identity));
        Ok(())
    })?;
    // HTTP 200 can contain no listings during a broker reference refresh.
    anyhow::ensure!(
        !identities.is_empty()
            || matches!(
                kind,
                InstrumentKind::StructuredNotes
                    | InstrumentKind::Dfas
                    | InstrumentKind::Indicatives
            ),
        "empty T-Bank {} catalog",
        kind.method()
    );
    Ok(identities)
}

// Bound automatic recovery to one minute of reference pacing (500 ms per read).
// Larger portfolios can explicitly opt into direct lookups before discovery.
fn can_recover_directly(requested: &[InstrumentId], total: usize) -> bool {
    total <= 120 && requested.iter().all(|id| ticker_and_board(id).is_ok())
}

fn catalog_selection(
    catalog: anyhow::Result<Value>,
    requested: &[InstrumentId],
    total: usize,
) -> anyhow::Result<Option<Vec<Value>>> {
    let catalog = match catalog {
        Err(e)
            if e.is::<crate::tbank::CatalogTransportInterrupted>()
                && can_recover_directly(requested, total) =>
        {
            log::warn!(
                "T-Bank catalog interrupted, resolving {} listings by ticker and board",
                requested.len()
            );
            return Ok(None);
        }
        other => other?,
    };
    let listings = catalog["instruments"]
        .as_array()
        .context("missing instrument rows")?;
    select_listings(listings, requested).map(Some)
}

fn select_listings(rows: &[Value], ids: &[InstrumentId]) -> anyhow::Result<Vec<Value>> {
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
                .context("missing instrument listing")
        })
        .collect()
}

// These fields affect the native definition but are absent from MoneyTerms.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ListingDetails {
    isin: Option<String>,
    figi: Option<String>,
    asset_uid: Option<String>,
    contract: Value,
    nominal: Option<(String, Decimal)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_trade: Option<UnixNanos>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    futures_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    underlying_position: Option<String>,
}

fn listing_details(family: InstrumentFamily, row: &Value) -> anyhow::Result<ListingDetails> {
    let money = match family {
        InstrumentFamily::Share => row.get("nominal"),
        InstrumentFamily::Bond => row.get("initialNominal"),
        _ => None,
    };
    let nominal = match money {
        None | Some(Value::Null) => None,
        Some(value) => {
            let money: WireMoney = serde_json::from_value(value.clone())?;
            Some((money.currency.to_ascii_uppercase(), money.value.decimal()?))
        }
    };
    let details = match family {
        InstrumentFamily::Currency => json!([
            row["nominal"]["currency"]
                .as_str()
                .map(str::to_ascii_uppercase),
            row["isoCurrencyName"].as_str().map(str::to_ascii_uppercase),
        ]),
        InstrumentFamily::Bond => {
            let call: Option<Timestamp> = serde_json::from_value(row["callDate"].clone())?;
            let spread: Option<Quotation> = serde_json::from_value(row["rateSpreadPct"].clone())?;
            let spread = spread.as_ref().map(Quotation::decimal).transpose()?;
            json!([
                row["placementDate"],
                row["maturityDate"],
                row["perpetualFlag"],
                row["amortizationFlag"],
                row["floatingCouponFlag"],
                row["couponQuantityPerYear"],
                row["bondType"],
                row["issueKind"],
                row["indexedNominalFlag"],
                row["subordinatedFlag"],
                row["baseTypeName"],
                call,
                spread.map(|value| value.normalize().to_string())
            ])
        }
        InstrumentFamily::Future => json!([row["basicAsset"], row["assetType"]]),
        InstrumentFamily::Option => json!([
            row["basicAsset"],
            row["assetType"],
            row["direction"],
            row["style"],
            row["strikePrice"]
        ]),
        InstrumentFamily::Share => row["shareType"].clone(),
        InstrumentFamily::Fund => row["focusType"].clone(),
    };
    let derivative = matches!(family, InstrumentFamily::Future | InstrumentFamily::Option);
    let last_trade = if derivative && row.get("lastTradeDate").is_some() {
        Some(DerivativeTradingWindow::from_listing(row)?.last_trade)
    } else {
        None
    };
    let identity = |field: &str| -> anyhow::Result<Option<String>> {
        let Some(value) = row.get(field) else {
            return Ok(None);
        };
        let text = value
            .as_str()
            .context("invalid derivative identity field")?;

        if text.is_empty() {
            return Ok(None);
        }
        validate_identity(text)?;
        Ok(Some(text.to_owned()))
    };
    Ok(ListingDetails {
        last_trade,
        futures_type: if family == InstrumentFamily::Future {
            identity("futuresType")?
        } else {
            None
        },
        underlying_position: if derivative {
            identity("basicAssetPositionUid")?
        } else {
            None
        },
        isin: row["isin"].as_str().map(str::to_owned),
        figi: row["figi"]
            .as_str()
            .filter(|v| !v.is_empty())
            .map(str::to_owned),
        asset_uid: row["assetUid"]
            .as_str()
            .filter(|v| !v.is_empty())
            .map(str::to_owned),
        contract: details,
        nominal,
    })
}

// A security or broker position can span several listings, even on one board.
// Store offsets into the immutable selection and never choose by insertion order.
#[derive(Clone, Debug, Default)]
struct SecurityIndex {
    isins: HashMap<String, Vec<usize>>,
    position_uids: HashMap<String, Vec<usize>>,
}

// A live definition is immutable once published. The gate makes a group of
// publications visible together, while the cells let callers borrow strings
// for the lifetime of the selection without holding the gate.
#[derive(Debug, Default)]
struct LiveListings {
    gate: Mutex<()>,
    slots: Vec<OnceLock<Box<ListingDetails>>>,
}

impl LiveListings {
    fn lock(&self) -> anyhow::Result<MutexGuard<'_, ()>> {
        self.gate
            .lock()
            .map_err(|_| anyhow::anyhow!("T-Bank live reference lock poisoned"))
    }

    fn get(&self, index: usize) -> Option<&ListingDetails> {
        self.slots.get(index)?.get().map(Box::as_ref)
    }
}

/// Ordered, explicit T-Bank instrument selection and independent dated terms.
///
/// This configuration contains no credentials. Each data client uses its own
/// environment and credentials to authenticate the selected definitions.
#[derive(Clone, Debug)]
pub struct TBankInstrumentUniverse {
    manifests: Vec<InstrumentManifest>,
    book: Arc<TermsBook>,
    positions: HashMap<InstrumentId, usize>,
    ids: HashMap<String, InstrumentId>,
    catalog: Arc<InstrumentCatalog>,
    securities: Arc<SecurityIndex>,
    listing_details: HashMap<InstrumentId, (UnixNanos, ListingDetails)>,
    derivative_sources: HashMap<InstrumentId, Arc<str>>,
    retired_derivatives: Vec<(InstrumentId, String)>,
    live_details: Arc<LiveListings>,
    bond_publications: Arc<Mutex<HashMap<InstrumentId, accrual::BondPublication>>>,
    broker_fx_environment: Option<Environment>,
    iss_fx_bonds: HashSet<InstrumentId>,
    iss_rub_bonds: HashMap<InstrumentId, accrual::RubPrincipal>,
    fx_refresh: Option<Arc<bond_fx::BondFxRefresh>>,
}

impl TBankInstrumentUniverse {
    /// Validates identities before making any broker calls.
    ///
    /// # Errors
    /// Returns an error if it encounters empty selections, repeated IDs or UIDs, or mismatched symbols.
    pub fn new(manifests: Vec<InstrumentManifest>, book: Arc<TermsBook>) -> anyhow::Result<Self> {
        Self::from_selection(manifests, book, HashMap::new())
    }

    fn from_selection(
        manifests: Vec<InstrumentManifest>,
        book: Arc<TermsBook>,
        details: HashMap<InstrumentId, (UnixNanos, ListingDetails)>,
    ) -> anyhow::Result<Self> {
        let identities = manifests
            .iter()
            .map(|manifest| CatalogIdentity {
                uid: manifest.mapping.uid.clone(),
                figi: details
                    .get(&manifest.mapping.instrument)
                    .and_then(|(_, item)| item.figi.clone()),
                ticker: manifest.ticker.clone(),
                class_code: manifest.class_code.clone(),
                real_exchange: Some("MOEX".to_string()),
                exchange: Some(manifest.exchange.clone()),
            })
            .collect();
        let mut universe = Self::with_identities(manifests, book, identities)?;
        if details.is_empty() {
            universe.live_details = Arc::new(LiveListings {
                slots: (0..universe.manifests.len())
                    .map(|_| OnceLock::new())
                    .collect(),
                ..LiveListings::default()
            });
        }
        universe.listing_details = details;
        Ok(universe)
    }

    fn with_identities(
        manifests: Vec<InstrumentManifest>,
        book: Arc<TermsBook>,
        identities: Vec<CatalogIdentity>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(!manifests.is_empty(), "empty T-Bank instrument selection");
        let mut positions = HashMap::new();
        let mut ids = HashMap::new();
        let mut securities = SecurityIndex::default();

        for (index, manifest) in manifests.iter().enumerate() {
            manifest.validate()?;
            if let Some(isin) = &manifest.isin {
                securities
                    .isins
                    .entry(isin.clone())
                    .or_default()
                    .push(index);
            }
            securities
                .position_uids
                .entry(manifest.position_uid.clone())
                .or_default()
                .push(index);
            let mapping = &manifest.mapping;
            let id = mapping.instrument;
            let symbol = id.symbol.as_str();
            anyhow::ensure!(
                positions.insert(id, index).is_none()
                    && ids.insert(mapping.uid.clone(), id).is_none(),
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
        let catalog = InstrumentCatalog::new(identities)?;

        // Legacy manifests can use an unqualified symbol. Validate that the
        // broker identity is reversible before returning its configured ID.
        for manifest in &manifests {
            let row = catalog.by_uid(&manifest.mapping.uid)?;
            anyhow::ensure!(
                row.ticker == manifest.ticker && row.class_code == manifest.class_code,
                "catalog identity mismatch"
            );
        }
        Ok(Self {
            ids,
            catalog: Arc::new(catalog),
            securities: Arc::new(securities),
            manifests,
            book,
            positions,
            listing_details: HashMap::new(),
            derivative_sources: HashMap::new(),
            retired_derivatives: Vec::new(),
            live_details: Arc::default(),
            bond_publications: Arc::default(),
            broker_fx_environment: None,
            iss_fx_bonds: HashSet::new(),
            iss_rub_bonds: HashMap::new(),
            fx_refresh: None,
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
        let rows = rows
            .into_iter()
            .map(|row| (InstrumentFamily::Share, row))
            .collect::<Vec<_>>();
        Self::from_share_listings(rows, observed_at)
    }

    fn from_share_listings(
        rows: Vec<(InstrumentFamily, Value)>,
        observed_at: UnixNanos,
    ) -> anyhow::Result<(Self, Vec<Equity>)> {
        let universe = Self::from_listings(&rows, observed_at)?;
        let mut equities = Vec::with_capacity(rows.len());

        for (manifest, (_, row)) in universe.manifests.iter().zip(rows) {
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

    /// Build a current data selection from retained typed MOEX catalog rows.
    /// No historical grid or trading authority is inferred from this snapshot.
    ///
    /// # Errors
    /// Returns an error if identities are ambiguous or economic terms are unsupported.
    pub fn from_listings(
        rows: &[(InstrumentFamily, Value)],
        observed_at: UnixNanos,
    ) -> anyhow::Result<Self> {
        Self::from_listings_with_bond_terms(rows, observed_at, Vec::new())
    }

    /// Supply one independently sourced publication per foreign-nominal bond.
    /// The catalog establishes identity and the grid, never an FX rate.
    ///
    /// # Errors
    /// Returns an error if listings are invalid or terms are missing, expired, ambiguous or unrelated.
    pub fn from_listings_with_bond_terms(
        rows: &[(InstrumentFamily, Value)],
        observed_at: UnixNanos,
        bond_terms: Vec<DatedTerms>,
    ) -> anyhow::Result<Self> {
        let mut foreign = HashMap::new();

        for terms in bond_terms {
            anyhow::ensure!(
                terms.effective_to.is_some()
                    && terms.money.quantity_increment == Decimal::ONE
                    && foreign.insert(terms.instrument, terms).is_none(),
                "expected one bounded publication per foreign-nominal bond"
            );
        }
        let mut identities = Vec::with_capacity(rows.len());
        let mut selections = Vec::with_capacity(rows.len());
        let mut publications = Vec::with_capacity(rows.len());
        let mut derivative_sources = HashMap::new();

        for (family, row) in rows {
            family.validate_listing(row)?;
            let identity: CatalogIdentity = serde_json::from_value(row.clone())?;
            let instrument = identity.instrument_id()?;

            if let Some(figi) = identity.figi.as_deref().filter(|s| !s.is_empty()) {
                segment(figi)?;
            }
            identities.push(identity);
            anyhow::ensure!(
                instrument.venue.as_str() == "MOEX",
                if *family == InstrumentFamily::Share {
                    "expected a MOEX share listing"
                } else {
                    "expected MOEX listing"
                }
            );
            let reference: WireInstrument = serde_json::from_value(row.clone())?;
            let tick = reference.min_price_increment.decimal()?.normalize();
            let price_precision = u8::try_from(tick.scale())?;
            let price = Price::from_decimal_dp(tick, price_precision)?;
            anyhow::ensure!(
                tick > Decimal::ZERO && price.as_decimal() == tick,
                if *family == InstrumentFamily::Share {
                    "invalid share tick"
                } else {
                    "invalid instrument tick"
                }
            );
            let mapping = MarketMapping {
                instrument,
                uid: reference.uid.clone(),
                price_precision,
                size_precision: 0,
                lot_size: reference.lot,
            };
            let quotation = match family {
                InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Option => {
                    QuoteConvention::CurrencyPerUnit
                }
                InstrumentFamily::Currency => {
                    let nominal = reference
                        .nominal
                        .as_ref()
                        .context("missing currency nominal")?;
                    QuoteConvention::CurrencyPerQuoteNominal {
                        quote_nominal: nominal.value.decimal()?,
                    }
                }
                InstrumentFamily::Bond => {
                    let nominal = reference.nominal.as_ref().context("missing bond nominal")?;
                    QuoteConvention::CleanPercent {
                        nominal: nominal.value.decimal()?,
                        nominal_currency: nominal.currency.to_ascii_uppercase().parse()?,
                        nominal_fx: None,
                    }
                }
                InstrumentFamily::Future => QuoteConvention::Points {
                    tick_value: reference
                        .min_price_increment_amount
                        .as_ref()
                        .context("missing monetary tick")?
                        .decimal()?,
                },
            };
            let currency = reference.currency.to_ascii_uppercase().parse()?;
            let publication = if matches!(quotation, QuoteConvention::CleanPercent { nominal_currency, .. } if nominal_currency != currency)
            {
                foreign
                    .remove(&instrument)
                    .context("missing dated foreign-nominal bond terms")?
            } else {
                let source = serde_json::to_string(row)?;
                let source_sha256 = evidence_digest(source.as_bytes());
                if matches!(family, InstrumentFamily::Future | InstrumentFamily::Option) {
                    derivative_sources.insert(instrument, Arc::from(source));
                }
                DatedTerms {
                    id: reference.uid,
                    instrument,
                    effective_from: observed_at,
                    effective_to: None,
                    available_at: observed_at,
                    source_sha256,
                    supersedes: None,
                    money: MoneyTerms {
                        currency,
                        lot_size: Decimal::from(reference.lot),
                        quantity_increment: Decimal::ONE,
                        price_increment: tick,
                        quotation,
                        margin: MarginRates::default(),
                    },
                }
            };
            publications.push(publication);
            selections.push(InstrumentManifest {
                mapping,
                family: *family,
                position_uid: reference.position_uid,
                ticker: reference.ticker,
                class_code: reference.class_code,
                exchange: reference.exchange,
                isin: reference.isin.filter(|isin| !isin.is_empty()),
                expected_expiry: reference
                    .expiration_date
                    .map(try_datetime_to_unix_nanos)
                    .transpose()?,
                expected_activation: reference
                    .first_trade_date
                    .map(try_datetime_to_unix_nanos)
                    .transpose()?,
                expected_underlying_units: reference
                    .basic_asset_size
                    .as_ref()
                    .map(Quotation::decimal)
                    .transpose()?,
            });
        }
        anyhow::ensure!(foreign.is_empty(), "unused foreign-nominal bond terms");
        let mut universe = Self::with_identities(
            selections,
            Arc::new(TermsBook::new(publications)?),
            identities,
        )?;

        universe.derivative_sources = derivative_sources;
        for (manifest, (_, row)) in universe.manifests.iter().zip(rows) {
            manifest.verify_reference(json!({"instrument":row}), &universe.book, observed_at)?;
            universe.listing_details.insert(
                manifest.mapping.instrument,
                (observed_at, listing_details(manifest.family, row)?),
            );
        }
        Ok(universe)
    }

    fn check_listing(&self, verified: &VerifiedInstrument) -> anyhow::Result<()> {
        let manifest = &verified.manifest;

        if let Some((observed_at, expected)) =
            self.listing_details.get(&manifest.mapping.instrument)
        {
            anyhow::ensure!(
                verified.observed_at >= *observed_at,
                "reference predates catalog observation"
            );
            verified.check_details(expected)?;
        }
        Ok(())
    }

    // Explicit manifests lack the catalog's contract details. Keep the first
    // successful live selection across client clones, never across archives.
    pub(crate) fn retain_live_details<'a>(
        &self,
        items: impl IntoIterator<Item = &'a VerifiedInstrument>,
    ) -> anyhow::Result<()> {
        self.retain_with_commit(items, || Ok(()))
    }

    fn retain_with_commit<'a>(
        &self,
        items: impl IntoIterator<Item = &'a VerifiedInstrument>,
        commit: impl FnOnce() -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let mut staged = Vec::new();

        for item in items {
            let id = item.manifest.mapping.instrument;
            anyhow::ensure!(
                self.manifest(&id)? == &item.manifest,
                "live reference does not match the selected instrument mapping for {id}"
            );

            if self.listing_details.is_empty() {
                let details = listing_details(item.manifest.family, &item.source["instrument"])?;
                staged.push((id, details));
            }
        }

        if staged.is_empty() {
            return commit();
        }
        self.commit_live_details(staged, commit)
    }

    fn commit_live_details(
        &self,
        staged: Vec<(InstrumentId, ListingDetails)>,
        commit: impl FnOnce() -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let _guard = self.live_details.lock()?;
        let mut seen = HashSet::new();
        let mut additions = Vec::new();

        for (id, current) in staged {
            let manifest = self.manifest(&id)?;
            let index = self.positions[&id];
            anyhow::ensure!(seen.insert(index), "duplicate live reference for {id}");

            if let Some(figi) = &current.figi {
                segment(figi)?;
            }

            if let Some(isin) = current.isin.as_deref().filter(|v| !v.is_empty()) {
                segment(isin)?;
            }
            anyhow::ensure!(
                manifest
                    .isin
                    .as_ref()
                    .is_none_or(|v| Some(v) == current.isin.as_ref())
                    && self
                        .live_details
                        .get(index)
                        .is_none_or(|previous| previous == &current),
                "broker definition conflicts with previous live reference for {id}"
            );

            if self.live_details.get(index).is_none() {
                additions.push((index, current));
            }
        }
        commit()?;

        for (index, current) in additions {
            self.live_details.slots[index].get_or_init(|| Box::new(current));
        }
        Ok(())
    }

    pub(crate) fn delivery_instruments(
        &self,
        verified: &[VerifiedInstrument],
    ) -> anyhow::Result<HashMap<InstrumentId, InstrumentAny>> {
        let book = self.current_book();
        verified
            .iter()
            .map(|item| {
                let instrument = live_instruments::definition(item, &book, None)?.instrument;
                Ok((instrument.id(), instrument))
            })
            .collect()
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
        let verified = self.archived_reference(id, source, observed_at)?;
        Ok(live_instruments::definition(&verified, &self.current_book(), None)?.instrument)
    }

    /// Rebuild a future using the retained listing margins and contemporaneous bid.
    ///
    /// # Errors
    /// Returns an error if margins are missing, identities differ or the quote is unavailable.
    pub fn load_futures_reference(
        &self,
        source: Value,
        observed_at: UnixNanos,
        quote: &QuoteTick,
    ) -> anyhow::Result<InstrumentAny> {
        let verified = self.archived_reference(quote.instrument_id, source, observed_at)?;
        live_instruments::archived_future(&verified, &self.book, quote)
    }

    fn archived_reference(
        &self,
        id: InstrumentId,
        source: Value,
        observed_at: UnixNanos,
    ) -> anyhow::Result<VerifiedInstrument> {
        let manifest = self.manifest(&id)?;
        let verified = manifest.verify_reference(source, &self.current_book(), observed_at)?;
        self.check_listing(&verified)?;
        Ok(verified)
    }

    pub(crate) async fn verify_contract(
        &self,
        client: &TBankClient,
        id: InstrumentId,
    ) -> anyhow::Result<VerifiedInstrument> {
        let manifest = self.manifest(&id)?;
        anyhow::ensure!(
            matches!(
                manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            ),
            "expected a future or option"
        );
        self.verify_manifests(client, std::iter::once(manifest))
            .await?
            .pop()
            .context("missing verified contract")
    }

    /// Original instrument object used to publish the catalog terms for a derivative.
    /// Explicit manifests and older snapshots retain no source bytes. A later live
    /// observation never replaces this publication.
    ///
    /// # Errors
    /// Returns an error if the instrument is outside the selection.
    pub fn derivative_source(&self, id: InstrumentId) -> anyhow::Result<Option<&[u8]>> {
        self.manifest(&id)?;
        Ok(self.derivative_sources.get(&id).map(|row| row.as_bytes()))
    }

    pub(crate) fn archived_contract(
        &self,
        source: &[u8],
    ) -> anyhow::Result<(VerifiedInstrument, TermsBook)> {
        let row: Value = serde_json::from_slice(source)?;
        let uid = row["uid"]
            .as_str()
            .context("missing archived contract UID")?;
        let id = self.id_by_uid(uid)?;
        let manifest = self.manifest(&id)?;
        let terms: Vec<_> = self.book.publications(id).cloned().collect();
        // Catalog publications hash the serialized listing, while explicit
        // publications bind the exact instrument object bytes.
        let encoded;
        let bytes = if self.listing_details.contains_key(&id) {
            encoded = serde_json::to_vec(&row)?;
            &encoded[..]
        } else {
            source
        };
        let item = manifest.retained_derivative(&terms, bytes)?;
        self.check_listing(&item)?;
        Ok((item, TermsBook::new(terms)?))
    }

    pub(crate) fn check_spot_inventory(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.manifests.is_empty()
                && self.manifests.iter().all(|m| matches!(
                    m.family,
                    InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
                )),
            "expected shares, funds or bonds for a spot account"
        );
        let at = get_atomic_clock_realtime().get_time_ns();
        let book = self.current_book();

        for manifest in &self.manifests {
            let terms = book.resolve(manifest.mapping.instrument, at, at)?;
            anyhow::ensure!(
                terms.money.currency == Currency::RUB(),
                "spot snapshot requires RUB settlement"
            );
        }
        Ok(())
    }

    pub(crate) fn check_derivative_inventory(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.manifests.iter().any(|m| matches!(
                m.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            )) && self
                .manifests
                .iter()
                .all(|m| m.family != InstrumentFamily::Currency),
            "expected derivatives and a single RUB wallet"
        );
        let at = get_atomic_clock_realtime().get_time_ns();

        let book = self.current_book();

        for manifest in &self.manifests {
            let terms = book.resolve(manifest.mapping.instrument, at, at)?;
            anyhow::ensure!(
                terms.money.currency == Currency::RUB(),
                "derivative snapshot requires RUB settlement"
            );
        }
        Ok(())
    }

    pub(crate) fn check_position_scope(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.securities.position_uids.len() == self.manifests.len(),
            "ambiguous position UID in account inventory, select one listing per broker position"
        );
        Ok(())
    }

    /// Reconcile confirmed production cash flows against two inventory observations.
    /// Requires a quiet account and one verified listing per broker position.
    ///
    /// # Errors
    /// Returns an error if scope, freshness, history or current custody cannot be verified.
    pub async fn audit_production_cash_history(
        &self,
        client: &TBankClient,
        account: &str,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<ProductionCashHistoryAudit> {
        let (audit, _, _) = self
            .checked_cash_history(client, account, max_age_ns, max_pages)
            .await?
            .reconcile()?;
        Ok(audit)
    }

    /// Reconcile the current portfolio and reconstruct cash and units before Moscow midnight.
    /// Both results use the same broker operations and verified listings.
    ///
    /// # Errors
    /// Returns an error if history is incomplete, the account opened today,
    /// observations span midnight or a trade cannot be assigned to a single day.
    pub async fn audit_production_cash_day(
        &self,
        client: &TBankClient,
        account: &str,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<(
        ProductionCashHistoryAudit,
        crate::history_recovery::ProductionCashOpening,
    )> {
        let cut = self
            .checked_cash_history(client, account, max_age_ns, max_pages)
            .await?;
        let opening = cut.opening()?;
        let (audit, _, _) = cut.reconcile()?;
        Ok((audit, opening))
    }

    /// Reconstruct the Moscow opening and current portfolio from a single
    /// set of operations and complete account-bound broker reports.
    ///
    /// # Errors
    /// Returns an error if coverage is incomplete, settlement or custody
    /// conflicts with the reports, or the read crosses Moscow midnight.
    pub async fn audit_production_cash_day_with_reports(
        &self,
        client: &TBankClient,
        account: &str,
        max_age_ns: u64,
        max_pages: usize,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<(
        ProductionCashHistoryAudit,
        crate::history_recovery::ProductionCashOpening,
        BrokerReportCoverage,
    )> {
        crate::broker_report::validate_tasks(client.environment(), account, tasks)?;
        let cut = self
            .checked_cash_history(client, account, max_age_ns, max_pages)
            .await?;
        let (audit, opening, coverage) = client.reconcile_reported_day(tasks, cut).await?;
        let end = get_atomic_clock_realtime().get_time_ns();
        audit.window.validate(end, max_age_ns, max_age_ns)?;
        anyhow::ensure!(
            end.as_u64() / 1_000_000_000 < opening.day_start_secs + 86_400,
            "broker report read crosses Moscow midnight"
        );
        Ok((audit, opening, coverage))
    }

    /// Compare production cash operations with saved report tasks for this inventory.
    /// Indexed RUB bond fills require a matching percentage quote and clean
    /// amount for every trade. The current face only verifies the listing.
    ///
    /// # Errors
    /// Returns an error if task scope, listing identity, holdings or trade evidence conflict.
    pub async fn audit_production_broker_reports(
        &self,
        client: &TBankClient,
        account: &str,
        max_age_ns: u64,
        max_pages: usize,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<(ProductionCashHistoryAudit, BrokerReportCoverage)> {
        crate::broker_report::validate_tasks(client.environment(), account, tasks)?;
        let cut = self
            .checked_cash_history(client, account, max_age_ns, max_pages)
            .await?;
        client.reconcile_reported_cash(tasks, cut).await
    }

    pub(crate) async fn checked_cash_history(
        &self,
        client: &TBankClient,
        account: &str,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<crate::production_cash::CashHistoryCut> {
        anyhow::ensure!(
            client.environment() == Environment::Production,
            "production endpoint required"
        );
        Environment::Production.account_id(account)?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns) && (1..=100).contains(&max_pages),
            "invalid cash audit limits"
        );
        self.check_position_scope()?;
        self.check_fx_environment(client)?;
        let dated = self
            .manifests
            .iter()
            .filter(|m| {
                matches!(
                    self.iss_rub_bonds.get(&m.mapping.instrument),
                    Some(
                        accrual::RubPrincipal::Indexed | accrual::RubPrincipal::Amortization { .. }
                    )
                )
            })
            .collect::<Vec<_>>();
        let boards = self.refresh_boards(client, &dated).await?;
        let book = self.current_book();
        let verified = client
            .verify_history_inventory(&self.manifests, &book)
            .await?;

        for listing in &verified {
            self.check_listing(listing)?;

            if listing.manifest.family == InstrumentFamily::Bond {
                self.check_history_bond(client, &boards, listing, &book)
                    .await?;
            }
        }
        let mut cut = client
            .production_cash_history_cut(account, verified, max_age_ns, max_pages)
            .await?;
        let end = get_atomic_clock_realtime().get_time_ns();
        self.check_inventory_terms(&cut.verified, end)?;

        for board in boards.values() {
            board.check_refresh_time(end)?;
        }
        cut.boards = boards;
        Ok(cut)
    }

    /// Reverify every configured manifest against the selected broker environment.
    ///
    /// # Errors
    /// Returns an error if any instrument fails the identity or economic checks.
    pub async fn verify_all(
        &self,
        client: &TBankClient,
    ) -> anyhow::Result<Vec<VerifiedInstrument>> {
        self.verify_manifests(client, self.manifests.iter()).await
    }

    pub(crate) async fn verify_history_with_boards(
        &self,
        client: &TBankClient,
    ) -> anyhow::Result<(
        Vec<VerifiedInstrument>,
        HashMap<String, crate::moex::IssBondBoard>,
    )> {
        self.verify_with_boards(client, self.manifests.iter()).await
    }

    async fn verify_manifests<'a>(
        &self,
        client: &TBankClient,
        manifests: impl ExactSizeIterator<Item = &'a InstrumentManifest>,
    ) -> anyhow::Result<Vec<VerifiedInstrument>> {
        let (verified, _) = self.verify_with_boards(client, manifests).await?;
        Ok(verified)
    }

    async fn verify_with_boards<'a>(
        &self,
        client: &TBankClient,
        manifests: impl ExactSizeIterator<Item = &'a InstrumentManifest>,
    ) -> anyhow::Result<(
        Vec<VerifiedInstrument>,
        HashMap<String, crate::moex::IssBondBoard>,
    )> {
        self.check_fx_environment(client)?;
        let manifests = manifests.collect::<Vec<_>>();
        let boards = self.refresh_boards(client, &manifests).await?;
        // Pin one published snapshot across broker requests. A concurrent
        // refresh must not mix two revisions in the same inventory.
        let book = self.current_book();
        let mut verified = Vec::with_capacity(manifests.len());

        for manifest in manifests {
            let item = client.verify_instrument(manifest, &book).await?;
            self.check_listing(&item)?;
            self.check_refresh_accrual(client, &boards, &item, &book)
                .await?;
            verified.push(item);
        }
        let now = get_atomic_clock_realtime().get_time_ns();
        for board in boards.values() {
            board.check_refresh_time(now)?;
        }
        self.check_inventory_terms(&verified, now)?;
        self.retain_live_details(&verified)?;
        Ok((verified, boards))
    }

    pub(crate) fn check_inventory_terms(
        &self,
        verified: &[VerifiedInstrument],
        now: UnixNanos,
    ) -> anyhow::Result<()> {
        let book = self.current_book();

        for item in verified {
            let current = book.resolve(item.manifest.mapping.instrument, now, now)?;
            anyhow::ensure!(
                item.observed_at <= now && current.id == item.terms_id,
                "terms changed during inventory verification"
            );
        }
        Ok(())
    }

    /// Returns the configured native ID for an exact broker UID.
    ///
    /// # Errors
    /// Returns an error if the UID is outside the selection.
    pub fn id_by_uid(&self, uid: &str) -> anyhow::Result<InstrumentId> {
        self.ids.get(uid).copied().context("unknown broker UID")
    }

    /// Resolves a ticker within this selection. Supply the board for ambiguous tickers.
    ///
    /// # Errors
    /// Returns an error if the ticker is absent or ambiguous.
    pub fn id_by_ticker(&self, ticker: &str, board: Option<&str>) -> anyhow::Result<InstrumentId> {
        self.id_by_uid(&self.catalog.by_ticker(ticker, board)?.uid)
    }

    /// Resolves a FIGI from discovery or a verified live definition.
    ///
    /// # Errors
    /// Returns an error if the FIGI is absent or ambiguous.
    pub fn id_by_figi(&self, figi: &str, board: Option<&str>) -> anyhow::Result<InstrumentId> {
        if self.listing_details.is_empty() {
            return self.resolve_live_identity("figi", figi, board);
        }
        self.id_by_uid(&self.catalog.by_figi(figi, board)?.uid)
    }

    fn resolve_live_identity(
        &self,
        field: &str,
        value: &str,
        board: Option<&str>,
    ) -> anyhow::Result<InstrumentId> {
        let mut filters = HashMap::from([(field.to_owned(), value.to_owned())]);
        if let Some(code) = board {
            filters.insert("class_code".into(), code.to_owned());
        }
        let matches = self.matching_ids(&filters)?;
        let kind = field.to_ascii_uppercase();

        match matches.as_slice() {
            [id] => Ok(*id),
            [] => anyhow::bail!("unknown {kind}"),
            _ => anyhow::bail!("ambiguous {kind}, use instrument UID"),
        }
    }

    fn resolve_security(
        &self,
        candidates: Option<&Vec<usize>>,
        board: Option<&str>,
        kind: &str,
    ) -> anyhow::Result<InstrumentId> {
        let mut matches = candidates
            .with_context(|| format!("unknown {kind}"))?
            .iter()
            .map(|&index| &self.manifests[index])
            .filter(|m| board.is_none_or(|value| m.class_code == value));
        let manifest = matches
            .next()
            .with_context(|| format!("unknown {kind} on board"))?;
        anyhow::ensure!(
            matches.next().is_none(),
            "ambiguous {kind}, use instrument UID"
        );
        Ok(manifest.mapping.instrument)
    }

    /// Resolves an exact ISIN within the selected listings.
    ///
    /// # Errors
    /// Returns an error if no listing or multiple listings match, even on the same board.
    pub fn id_by_isin(&self, isin: &str, board: Option<&str>) -> anyhow::Result<InstrumentId> {
        if self.listing_details.is_empty() {
            return self.resolve_live_identity("isin", isin, board);
        }
        self.resolve_security(self.securities.isins.get(isin), board, "ISIN")
    }

    /// Resolves a broker position UID within the selected listings.
    ///
    /// # Errors
    /// Returns an error if no listing or multiple listings match, even on the same board.
    pub fn id_by_position_uid(
        &self,
        position_uid: &str,
        board: Option<&str>,
    ) -> anyhow::Result<InstrumentId> {
        self.resolve_security(
            self.securities.position_uids.get(position_uid),
            board,
            "position UID",
        )
    }

    fn listing_isin<'a>(&'a self, manifest: &'a InstrumentManifest) -> Option<&'a str> {
        manifest.isin.as_deref().or_else(|| {
            self.live_details
                .get(self.positions[&manifest.mapping.instrument])?
                .isin
                .as_deref()
                .filter(|s| !s.is_empty())
        })
    }

    fn listing_figi(&self, id: InstrumentId) -> Option<&str> {
        self.listing_details
            .get(&id)
            .map(|(_, details)| details)
            .or_else(|| self.live_details.get(self.positions[&id]))?
            .figi
            .as_deref()
    }

    /// Returns the ISIN from the manifest or its first verified live definition.
    ///
    /// # Errors
    /// Returns an error if the native ID is unconfigured.
    pub fn isin(&self, id: InstrumentId) -> anyhow::Result<Option<&str>> {
        let manifest = self.manifest(&id)?;
        let _guard = self
            .listing_details
            .is_empty()
            .then(|| self.live_details.lock())
            .transpose()?;
        Ok(self.listing_isin(manifest))
    }

    /// Resolves the selected listing identified by a derivative's underlying position UID.
    ///
    /// # Errors
    /// Returns an error if the derivative lacks verified underlying identity or the
    /// position does not identify exactly one other selected listing.
    pub fn derivative_underlying_id(&self, id: InstrumentId) -> anyhow::Result<InstrumentId> {
        let manifest = self.manifest(&id)?;
        anyhow::ensure!(
            matches!(
                manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            ),
            "expected a derivative"
        );
        let _guard = self
            .listing_details
            .is_empty()
            .then(|| self.live_details.lock())
            .transpose()?;
        let uid = self
            .listing_details
            .get(&id)
            .map(|(_, details)| details)
            .or_else(|| self.live_details.get(self.positions[&id]))
            .and_then(|details| details.underlying_position.as_deref())
            .context("missing verified underlying position UID")?;
        anyhow::ensure!(uid != manifest.position_uid, "self-referencing derivative");
        self.id_by_position_uid(uid, None)
    }

    /// Selects one explicit underlying listing followed by its options in catalog order.
    /// Omit expiry to include every observed maturity. This does not filter by session
    /// or establish trading permission.
    ///
    /// # Errors
    /// Returns an error if no legs match, a position link conflicts with the symbol
    /// or asset class, or the selected chain lacks catalog or trading window evidence.
    pub fn select_option_chain(
        &self,
        underlying: InstrumentId,
        expiry: Option<UnixNanos>,
    ) -> anyhow::Result<Self> {
        let asset = self.manifest(&underlying)?;
        let mut ids = self.option_chain_legs(asset, |at| expiry.is_none_or(|value| at == value))?;
        ids.insert(0, underlying);
        Self::from_catalogs(&[(self, Some(&ids))])
    }

    fn chain_from_options(
        &self,
        underlying: InstrumentId,
        options: &Self,
        expiry: Option<UnixNanos>,
    ) -> anyhow::Result<Self> {
        let asset = self.manifest(&underlying)?;
        let ids = options.option_chain_legs(asset, |at| expiry.is_none_or(|value| at == value))?;
        Self::from_catalogs(&[(self, Some(&[underlying])), (options, Some(&ids))])
    }

    fn option_chain_legs(
        &self,
        asset: &InstrumentManifest,
        include: impl Fn(UnixNanos) -> bool,
    ) -> anyhow::Result<Vec<InstrumentId>> {
        let underlying = asset.mapping.instrument;
        let asset_type = match asset.family {
            InstrumentFamily::Share | InstrumentFamily::Fund => "TYPE_SECURITY",
            InstrumentFamily::Currency => "TYPE_CURRENCY",
            _ => anyhow::bail!("unsupported option underlying {underlying}"),
        };
        let mut ids = Vec::new();

        for leg in &self.manifests {
            if leg.family != InstrumentFamily::Option
                || !include(leg.expected_expiry.context("missing option expiry")?)
            {
                continue;
            }
            let id = leg.mapping.instrument;
            let (_, details) = self
                .listing_details
                .get(&id)
                .context("catalog observation required")?;
            let linked =
                details.underlying_position.as_deref() == Some(asset.position_uid.as_str());
            let named = details.contract[0].as_str() == Some(asset.ticker.as_str());

            if !linked && !named {
                continue;
            }
            anyhow::ensure!(
                linked
                    && named
                    && details.contract[1].as_str() == Some(asset_type)
                    && leg.position_uid != asset.position_uid,
                "inconsistent option underlying for {id}"
            );
            self.derivative_trading_window(id)?
                .with_context(|| format!("missing option trading window for {id}"))?;
            ids.push(id);
        }
        anyhow::ensure!(!ids.is_empty(), "no matching options for {underlying}");
        Ok(ids)
    }

    /// Builds the trade source map for the data engine and greeks calculator.
    ///
    /// Each option must resolve to one selected underlying by position UID.
    /// The caller selects the legs, which can span multiple series.
    ///
    /// # Errors
    /// Returns an error if IDs repeat, a leg is not an option, a window is missing,
    /// or an underlying cannot be resolved. No partial mapping is returned.
    pub fn option_chain_trade_sources(
        &self,
        option_ids: &[InstrumentId],
    ) -> anyhow::Result<HashMap<InstrumentId, (InstrumentId, u64)>> {
        let mut sources = HashMap::with_capacity(option_ids.len());

        for &id in option_ids {
            anyhow::ensure!(
                self.manifest(&id)?.family == InstrumentFamily::Option,
                "expected an option contract for {id}"
            );
            let underlying = self.derivative_underlying_id(id)?;
            let window = self
                .derivative_trading_window(id)?
                .with_context(|| format!("missing option trading window for {id}"))?;
            anyhow::ensure!(
                sources
                    .insert(id, (underlying, window.last_trade.as_u64()))
                    .is_none(),
                "duplicate option contract {id}"
            );
        }
        Ok(sources)
    }

    /// Return the trading lifetime captured by the catalog or first committed
    /// live reference. Missing final trading evidence and non-derivatives return
    /// `None`. This does not indicate whether a session is open.
    ///
    /// # Errors
    /// Returns an error if the ID is unknown or the stored lifetime is inconsistent.
    pub fn derivative_trading_window(
        &self,
        id: InstrumentId,
    ) -> anyhow::Result<Option<DerivativeTradingWindow>> {
        let manifest = self.manifest(&id)?;
        let _guard = self
            .listing_details
            .is_empty()
            .then(|| self.live_details.lock())
            .transpose()?;
        let Some(last) = self
            .listing_details
            .get(&id)
            .map(|(_, details)| details)
            .or_else(|| self.live_details.get(self.positions[&id]))
            .and_then(|details| details.last_trade)
        else {
            return Ok(None);
        };
        DerivativeTradingWindow::new(
            manifest
                .expected_activation
                .context("missing derivative activation")?,
            last,
            manifest
                .expected_expiry
                .context("missing derivative expiry")?,
        )
        .map(Some)
    }

    /// Group listings by the exchange code accepted by `TradingSchedules`.
    ///
    /// Each group preserves provider order. None retains listings for which
    /// the broker returned UNKNOWN. A schedule does not grant trading permission.
    ///
    /// # Errors
    /// Returns an error if an exchange code cannot be used in a broker request.
    pub fn trading_schedule_groups(
        &self,
    ) -> anyhow::Result<BTreeMap<Option<String>, Vec<InstrumentId>>> {
        let mut groups = BTreeMap::new();

        for manifest in &self.manifests {
            segment(&manifest.exchange)?;
            let code = manifest.exchange.to_ascii_uppercase();
            let key = (code != "UNKNOWN").then_some(code);
            groups
                .entry(key)
                .or_insert_with(Vec::new)
                .push(manifest.mapping.instrument);
        }
        Ok(groups)
    }

    /// Returns the broker position UID from the selected manifest.
    ///
    /// # Errors
    /// Returns an error if the native ID is unconfigured.
    pub fn position_uid(&self, id: InstrumentId) -> anyhow::Result<&str> {
        Ok(&self.manifest(&id)?.position_uid)
    }

    /// Returns the captured FIGI, if the selected listing supplied one.
    ///
    /// # Errors
    /// Returns an error if the native ID is unconfigured.
    pub fn figi(&self, id: InstrumentId) -> anyhow::Result<Option<&str>> {
        self.manifest(&id)?;
        let _guard = self
            .listing_details
            .is_empty()
            .then(|| self.live_details.lock())
            .transpose()?;
        Ok(self.listing_figi(id))
    }

    /// Native identity, broker UID, precision and lot size in selection order.
    pub fn mappings(&self) -> impl Iterator<Item = &MarketMapping> {
        self.manifests.iter().map(|m| &m.mapping)
    }

    /// Resolves an external LAST candle against the selected instrument grid.
    ///
    /// # Errors
    /// Returns an error if the instrument is unknown or the bar specification is unsupported.
    pub fn bar_mapping(&self, bar_type: BarType) -> anyhow::Result<(BarMapping, String)> {
        let market = self
            .mapping(bar_type.instrument_id())
            .context("bar instrument outside provider inventory")?;
        market.validate()?;
        let mapping = BarMapping {
            bar_type,
            price_precision: market.price_precision,
            size_precision: market.size_precision,
            volume_multiplier: market.lot_size.into(),
        };
        crate::tbank::interval(mapping.minutes()?)?;
        Ok((mapping, market.uid.clone()))
    }

    pub(crate) fn mapping(&self, id: InstrumentId) -> Option<&MarketMapping> {
        self.positions
            .get(&id)
            .map(|&index| &self.manifests[index].mapping)
    }

    pub(crate) fn class_code(&self, id: InstrumentId) -> anyhow::Result<&str> {
        Ok(&self.manifest(&id)?.class_code)
    }

    pub(crate) fn validate_offline_bars(
        &self,
        instruments: &[(BarMapping, String)],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.historical_terms().is_some(),
            "offline T-Bank history cannot refresh a live instrument provider"
        );
        anyhow::ensure!(
            !instruments.is_empty(),
            "offline history requires bar mappings"
        );

        for (mapping, uid) in instruments {
            let current = MarketMapping::from_bar(*mapping, uid)?;
            anyhow::ensure!(
                self.mapping(current.instrument) == Some(&current),
                "bar mapping conflicts with instrument provider"
            );
        }
        Ok(())
    }

    pub(crate) fn historical_terms(&self) -> Option<Arc<TermsBook>> {
        self.listing_details
            .is_empty()
            .then(|| Arc::clone(&self.book))
    }

    fn manifest(&self, id: &InstrumentId) -> anyhow::Result<&InstrumentManifest> {
        self.positions
            .get(id)
            .map(|index| &self.manifests[*index])
            .with_context(|| format!("unconfigured T-Bank instrument {id}"))
    }

    /// Select configured IDs in listing order using exact `family`, `class_code`,
    /// `exchange`, `ticker`, `uid`, `position_uid`, `isin`, and `figi` filters.
    /// All supplied fields must match. A security may span multiple listings.
    ///
    /// # Errors
    /// Returns an error if a filter or family is unknown or an identifier is invalid.
    pub fn matching_ids(
        &self,
        filters: &HashMap<String, String>,
    ) -> anyhow::Result<Vec<InstrumentId>> {
        Ok(self
            .select(None, Some(filters))?
            .into_iter()
            .map(|m| m.mapping.instrument)
            .collect())
    }

    fn select(
        &self,
        ids: Option<&[InstrumentId]>,
        filters: Option<&HashMap<String, String>>,
    ) -> anyhow::Result<Vec<&InstrumentManifest>> {
        let mut family = None;
        let mut board = None;
        let mut ticker = None;
        let mut exchange = None;
        let mut uid = None;
        let mut position_uid = None;
        let mut isin = None;
        let mut figi = None;

        for (key, value) in filters.into_iter().flatten() {
            validate_identity(value)?;

            match key.as_str() {
                "family" => {
                    family = Some(
                        serde_json::from_value::<InstrumentFamily>(Value::String(value.clone()))
                            .context("unknown instrument family")?,
                    );
                }
                "class_code" => board = Some(value),
                "ticker" => ticker = Some(value),
                "exchange" => exchange = Some(value),
                "uid" => uid = Some(value),
                "position_uid" => position_uid = Some(value),
                "isin" => isin = Some(value),
                "figi" => figi = Some(value),
                _ => anyhow::bail!("unsupported T-Bank instrument filter: {key}"),
            }
        }
        let _guard = (self.listing_details.is_empty() && (isin.is_some() || figi.is_some()))
            .then(|| self.live_details.lock())
            .transpose()?;
        let matches = |m: &InstrumentManifest| {
            family.is_none_or(|f| f == m.family)
                && board.is_none_or(|v| v == &m.class_code)
                && ticker.is_none_or(|v| v == &m.ticker)
                && exchange.is_none_or(|v| v == &m.exchange)
                && uid.is_none_or(|v| v == &m.mapping.uid)
                && position_uid.is_none_or(|v| v == &m.position_uid)
                && isin.is_none_or(|v| self.listing_isin(m) == Some(v.as_str()))
                && figi.is_none_or(|v| self.listing_figi(m.mapping.instrument) == Some(v.as_str()))
        };
        let Some(ids) = ids else {
            return Ok(self.manifests.iter().filter(|m| matches(m)).collect());
        };
        let mut seen = HashSet::new();
        ids.iter()
            .map(|id| {
                anyhow::ensure!(seen.insert(id), "duplicate requested instrument {id}");
                let manifest = self.manifest(id)?;
                anyhow::ensure!(
                    matches(manifest),
                    "requested instrument {id} outside filtered selection"
                );
                Ok(manifest)
            })
            .collect()
    }
}

// Compare the entire refresh before replacing a store or sending events.
// A clock correction between requests must not rewind the catalog.
pub(crate) fn validate_refresh<'a>(
    store: &InstrumentStore,
    items: impl Iterator<Item = &'a InstrumentAny>,
) -> anyhow::Result<()> {
    for item in items {
        if let Some(previous) = store.find(&item.id()) {
            anyhow::ensure!(
                item.ts_event() >= previous.ts_event() && item.ts_init() > previous.ts_init(),
                "non-monotonic instrument refresh for {}",
                item.id()
            );
        }
    }
    Ok(())
}

// A connected provider publishes the entire selection at once. Preserve
// the individual observation times, but never backdate availability to
// the first reference request in a serial batch.
fn prepare_publication(
    verified: &VerifiedInstrument,
    item: &mut InstrumentAny,
    book: &TermsBook,
    now: UnixNanos,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        item.ts_init() <= now && verified.observed_at <= now,
        "clock moved backwards while loading instruments"
    );
    let current = book.resolve(verified.manifest.mapping.instrument, now, now)?;
    anyhow::ensure!(
        current.id == verified.terms_id,
        "terms changed while loading instruments"
    );
    anyhow::ensure!(
        item.expiration_ns().is_none_or(|expiry| now < expiry),
        "instrument expired while loading definitions"
    );

    match item {
        InstrumentAny::Equity(equity) => equity.ts_init = now,
        InstrumentAny::CurrencyPair(pair) => pair.ts_init = now,
        InstrumentAny::Commodity(commodity) => commodity.ts_init = now,
        InstrumentAny::OptionContract(option) => option.ts_init = now,
        InstrumentAny::FuturesContract(future) => future.ts_init = now,
        InstrumentAny::Bond(bond) => {
            let activation = bond.activation_ns().context("missing bond activation")?;
            let maturity = bond
                .maturity_at()
                .map_or(BondMaturity::Perpetual, BondMaturity::Dated);
            *bond = verified.bond_available_at(book, activation, maturity, now)?;
        }
        _ => anyhow::bail!("unsupported T-Bank instrument definition"),
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct PendingReferences {
    previous: Arc<TermsBook>,
    book: Arc<TermsBook>,
    references: Vec<VerifiedInstrument>,
    publications: Vec<(InstrumentId, accrual::BondPublication)>,
}

impl PendingReferences {
    pub(crate) fn commit(self, universe: &TBankInstrumentUniverse) -> anyhow::Result<()> {
        let mut retained = universe
            .bond_publications
            .lock()
            .map_err(|_| anyhow::anyhow!("bond publication lock poisoned"))?;
        for (id, publication) in &self.publications {
            anyhow::ensure!(
                retained
                    .get(id)
                    .is_none_or(|old| publication.supersedes(old)),
                "out-of-order bond publication"
            );
        }
        universe.retain_with_commit(&self.references, || {
            universe.publish_bond_fx(&self.previous, self.book)
        })?;
        retained.extend(self.publications);
        Ok(())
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

    pub(crate) async fn refresh_filtered(
        &mut self,
        ids: Option<&[InstrumentId]>,
        filters: Option<&HashMap<String, String>>,
    ) -> anyhow::Result<()> {
        let (items, pending) = self.stage_refresh(ids, filters).await?;
        validate_refresh(&self.store, items.get_all().values())?;
        pending.commit(&self.universe)?;

        if ids.is_none() {
            self.store = items;
        } else {
            for item in items.get_all().values() {
                self.store.add(item.clone());
            }
        }
        Ok(())
    }

    // Connected data clients own a separate store. Defer all shared updates
    // until the client has checked its live store and subscription generation.
    pub(crate) async fn stage_refresh(
        &self,
        ids: Option<&[InstrumentId]>,
        filters: Option<&HashMap<String, String>>,
    ) -> anyhow::Result<(InstrumentStore, PendingReferences)> {
        self.universe.check_fx_environment(&self.client)?;
        let manifests = self.universe.select(ids, filters)?;
        let boards = self
            .universe
            .refresh_boards(&self.client, &manifests)
            .await?;
        let previous = self.universe.current_book();
        let book = self
            .universe
            .refresh_bond_fx(&self.client, &manifests, &previous)
            .await?;
        let mut staged = Vec::with_capacity(manifests.len());

        for manifest in manifests {
            let verified = self.client.verify_instrument(manifest, &book).await?;
            self.universe.check_listing(&verified)?;
            self.universe
                .check_publication_accrual(&self.client, &boards, &verified, &book)
                .await?;
            let definition = live_instruments::current_definition(
                &self.client,
                &verified,
                &book,
                live_instruments::DefinitionPurpose::Data,
            )
            .await?;
            staged.push((verified, definition.instrument));
        }
        let now = get_atomic_clock_realtime().get_time_ns();

        for board in boards.values() {
            board.check_refresh_time(now)?;
        }

        for (verified, item) in &mut staged {
            prepare_publication(verified, item, &book, now)?;
        }

        let mut publications = Vec::new();
        let load = Arc::new(());

        for (verified, item) in &staged {
            if let InstrumentAny::Bond(bond) = item
                && bond.currency() == Currency::RUB()
                && (self.universe.iss_rub_bonds.contains_key(&bond.id())
                    || self.universe.iss_fx_bonds.contains(&bond.id()))
            {
                let id = bond.id();
                let code = ticker_and_board(&id)?.1;
                let board = boards
                    .get(code)
                    .context("missing verified RUB bond board")?;
                let publication = accrual::BondPublication::new(
                    bond,
                    board,
                    &book,
                    &verified.source,
                    Arc::clone(&load),
                )?;
                publications.push((id, publication));
            }
        }
        let mut items = InstrumentStore::new();
        let mut references = Vec::with_capacity(staged.len());
        for (verified, item) in staged {
            items.add(item);
            references.push(verified);
        }

        if ids.is_none() {
            items.set_initialized();
        }
        Ok((
            items,
            PendingReferences {
                previous,
                book,
                references,
                publications,
            },
        ))
    }

    /// Returns the configured selection and its broker identity lookups.
    #[must_use]
    pub fn universe(&self) -> &TBankInstrumentUniverse {
        &self.universe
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
        self.refresh_filtered(None, filters).await
    }

    async fn load_ids(
        &mut self,
        ids: &[InstrumentId],
        filters: Option<&HashMap<String, String>>,
    ) -> anyhow::Result<()> {
        self.refresh_filtered(Some(ids), filters).await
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
    use nautilus_model::instruments::Instrument;

    use super::*;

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
    #[case("figi", json!("different"))]
    #[case("assetUid", json!("other"))]
    #[case("shareType", json!("SHARE_TYPE_PREFERRED"))]
    #[case("shareType", Value::Null)]
    #[case("nominal", json!({"currency":"rub","units":"5"}))]
    fn manifest_refresh_pins_live_contract_only(#[case] field: &str, #[case] change: Value) {
        let universe = TBankInstrumentUniverse::new(
            vec![manifest()],
            Arc::new(TermsBook::new(vec![terms()]).unwrap()),
        )
        .unwrap();
        let worker = universe.clone();
        let mut item = verify(
            json!({"instrument":listing()}),
            &manifest(),
            &terms(),
            10.into(),
        )
        .unwrap();
        universe.retain_live_details([&item]).unwrap();
        item.source["instrument"]["buyAvailableFlag"] = json!(false);
        worker.retain_live_details([&item]).unwrap();
        let saved = universe.snapshot_json().unwrap();
        let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        assert_eq!(restored.snapshot_json().unwrap(), saved);
        restored.retain_live_details([&item]).unwrap();
        item.source["instrument"][field] = change;
        assert!(worker.retain_live_details([&item]).is_err());
        assert!(restored.retain_live_details([&item]).is_err());
        assert!(restored.historical_terms().is_some());
        assert!(universe.historical_terms().is_some());
        universe
            .load_reference(item.manifest.mapping.instrument, item.source, 5.into())
            .unwrap();
    }

    #[rstest::rstest]
    #[case("isin", json!("RU0000000000"))]
    #[case("isin", Value::Null)]
    #[case("focusType", json!("equity"))]
    #[case("focusType", Value::Null)]
    fn manifest_refresh_pins_fund_identity_and_focus(#[case] field: &str, #[case] change: Value) {
        let mut selected = manifest();
        selected.family = InstrumentFamily::Fund;
        selected.isin = None;
        let universe = TBankInstrumentUniverse::new(
            vec![selected.clone()],
            Arc::new(TermsBook::new(vec![terms()]).unwrap()),
        )
        .unwrap();
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["focusType"] = json!("fixed_income");
        row["isin"] = json!("RU0000000001");
        let reference = |row: &Value, time: u64| {
            verify(json!({"instrument":row}), &selected, &terms(), time.into()).unwrap()
        };
        let original = reference(&row, 10);
        universe.retain_live_details([&original]).unwrap();
        let worker = universe.clone();
        row["buyAvailableFlag"] = json!(false);
        worker.retain_live_details([&reference(&row, 11)]).unwrap();
        row[field] = change;
        assert!(worker.retain_live_details([&reference(&row, 12)]).is_err());
        universe.retain_live_details([&original]).unwrap();
    }

    #[rstest::rstest]
    fn sandbox_terms_preserve_selected_revisions_and_reject_mid_batch_changes() {
        let mut other = listing();
        other["ticker"] = json!("OTHER");
        other["uid"] = json!("second");
        other["positionUid"] = json!("position-two");
        let (mut catalog, _) =
            TBankInstrumentUniverse::from_shares(vec![listing(), other], 10.into()).unwrap();
        let first = &catalog.manifests[0];
        let reference = |book: &TermsBook, at: u64| {
            first
                .verify_reference(json!({"instrument":listing()}), book, at.into())
                .unwrap()
        };
        let original = reference(&catalog.book, 11);
        let mut versions = catalog.book.ordered_versions();
        let mut correction = catalog.book.get(&original.terms_id).unwrap().clone();
        correction.supersedes = Some(correction.id.clone());
        correction.id = "corrected".into();
        correction.available_at = 12.into();
        correction.source_sha256 = "b".repeat(64);
        versions.push(correction);
        catalog.book = Arc::new(TermsBook::new(versions).unwrap());
        assert!(catalog.execution_terms(&[original], 12.into()).is_err());
        let saved = catalog.snapshot_json().unwrap();
        let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        assert_eq!(restored.snapshot_json().unwrap(), saved);
        assert!(restored.historical_terms().is_none());
        let id = first.mapping.instrument;
        assert!(restored.book.resolve(id, 9.into(), 9.into()).is_err());
        assert_eq!(
            restored.book.resolve(id, 11.into(), 11.into()).unwrap().id,
            "uid"
        );
        assert_eq!(
            restored.book.resolve(id, 13.into(), 13.into()).unwrap().id,
            "corrected"
        );
        let revised = reference(&catalog.book, 13);
        let selected = catalog.execution_terms(&[revised], 14.into()).unwrap();
        assert_eq!(selected.len(), 2);
        let book = TermsBook::new(selected).unwrap();
        let id = first.mapping.instrument;
        assert_ne!(
            book.resolve(id, 11.into(), 11.into()).unwrap().id,
            "corrected"
        );
        assert_eq!(
            book.resolve(id, 13.into(), 13.into()).unwrap().id,
            "corrected"
        );
    }

    #[rstest::rstest]
    fn failed_commit_does_not_pin_a_discarded_live_reference() {
        let universe = TBankInstrumentUniverse::new(
            vec![manifest()],
            Arc::new(TermsBook::new(vec![terms()]).unwrap()),
        )
        .unwrap();
        let mut item = verify(
            json!({"instrument":listing()}),
            &manifest(),
            &terms(),
            10.into(),
        )
        .unwrap();
        let rejected = universe.retain_with_commit([&item], || anyhow::bail!("commit failed"));
        assert!(rejected.is_err());
        assert!(universe.live_details.get(0).is_none());
        item.source["instrument"]["assetUid"] = json!("new");
        universe.retain_live_details([&item]).unwrap();
        assert!(universe.live_details.get(0).is_some());
    }

    #[rstest::rstest]
    fn manifest_live_identifiers_follow_committed_boards_and_snapshot() {
        let mut first = listing();
        first["figi"] = json!("BBG004730N88");
        let mut other = first.clone();
        other["uid"] = json!("other");
        other["classCode"] = json!("TQTF");
        let (catalog, equities) =
            TBankInstrumentUniverse::from_shares(vec![other.clone(), first.clone()], 10.into())
                .unwrap();
        let ids = [equities[0].id, equities[1].id];
        let mut manifests = catalog.manifests;
        for manifest in &mut manifests {
            manifest.isin = None;
        }
        let universe = TBankInstrumentUniverse::new(manifests, catalog.book).unwrap();
        let worker = universe.clone();
        let references = [other, first]
            .into_iter()
            .zip(&universe.manifests)
            .map(|(row, manifest)| {
                manifest
                    .verify_reference(json!({"instrument":row}), &universe.book, 11.into())
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let filters = HashMap::from([
            ("figi".to_owned(), "BBG004730N88".to_owned()),
            ("isin".to_owned(), "RU0009029540".to_owned()),
        ]);
        assert!(
            universe
                .retain_live_details([&references[0], &references[0]])
                .is_err()
        );
        let mut invalid = references[1].clone();
        invalid.source["instrument"]["figi"] = json!("bad figi");
        assert!(
            universe
                .retain_live_details([&references[0], &invalid])
                .is_err()
        );
        assert!(worker.matching_ids(&filters).unwrap().is_empty());
        assert!(worker.isin(ids[0]).unwrap().is_none());
        assert!(worker.figi(ids[0]).unwrap().is_none());
        universe
            .retain_live_details(references.iter().rev())
            .unwrap();
        let saved = universe.snapshot_json().unwrap();
        let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        for selection in [&worker, &restored] {
            assert_eq!(selection.snapshot_json().unwrap(), saved);
            assert_eq!(selection.matching_ids(&filters).unwrap(), ids);
            assert!(selection.id_by_figi("BBG004730N88", None).is_err());
            assert!(selection.id_by_isin("RU0009029540", None).is_err());
            for (id, board) in ids.into_iter().zip(["TQTF", "TQBR"]) {
                assert_eq!(selection.figi(id).unwrap(), Some("BBG004730N88"));
                assert_eq!(selection.isin(id).unwrap(), Some("RU0009029540"));
                assert_eq!(
                    selection.id_by_figi("BBG004730N88", Some(board)).unwrap(),
                    id
                );
                assert_eq!(
                    selection.id_by_isin("RU0009029540", Some(board)).unwrap(),
                    id
                );
            }
        }
        invalid.source["instrument"]["figi"] = json!("changed");
        assert!(worker.retain_live_details([&invalid]).is_err());
        assert_eq!(universe.snapshot_json().unwrap(), saved);
    }

    #[rstest::rstest]
    fn manifest_refresh_pins_no_prefix_of_conflicting_batch() {
        let mut other = listing();
        other["ticker"] = json!("OTHER");
        other["uid"] = json!("second");
        other["positionUid"] = json!("position-two");
        let (catalog, _) =
            TBankInstrumentUniverse::from_shares(vec![listing(), other.clone()], 10.into())
                .unwrap();
        let universe = TBankInstrumentUniverse::new(catalog.manifests, catalog.book).unwrap();
        let reference = |index: usize, row: Value| {
            universe.manifests[index]
                .verify_reference(json!({"instrument":row}), &universe.book, 11.into())
                .unwrap()
        };
        let first = reference(0, listing());
        let mut changed = first.clone();
        changed.source["instrument"]["assetUid"] = json!("different");
        let mut second = reference(1, other);
        universe.retain_live_details([&first]).unwrap();
        assert!(universe.retain_live_details([&second, &changed]).is_err());
        second.source["instrument"]["assetUid"] = json!("new");
        universe.retain_live_details([&second, &first]).unwrap();
        assert!(universe.retain_live_details([&changed]).is_err());
    }

    #[rstest::rstest]
    fn publication_preserves_observation_and_rejects_clock_regression() {
        let observed = UnixNanos::from(10);
        let available = UnixNanos::from(15);
        let verified = verify(share(), &manifest(), &terms(), observed).unwrap();
        let book = TermsBook::new(vec![terms()]).unwrap();
        let mut item = live_instruments::definition(&verified, &book, None)
            .unwrap()
            .instrument;
        prepare_publication(&verified, &mut item, &book, available).unwrap();
        assert_eq!(item.ts_event(), observed);
        assert_eq!(item.ts_init(), available);
        assert!(prepare_publication(&verified, &mut item, &book, observed).is_err());
        assert_eq!(item.ts_init(), available);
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
    #[case("kzt", "100")]
    #[case("xau", "1")]
    fn delivery_refresh_checks_both_asset_codes(#[case] code: &str, #[case] units: &str) {
        let mut row = json!({
            "uid":"uid", "positionUid":"position", "ticker":"ASSET_TOM",
            "classCode":"CETS", "realExchange":"REAL_EXCHANGE_MOEX", "exchange":"FX",
            "currency":"rub", "lot":1, "isoCurrencyName":code,
            "nominal":{"currency":code,"units":units}, "minPriceIncrement":{"nano":2_500_000}
        });
        let at = UnixNanos::from(20_u64);
        let universe = TBankInstrumentUniverse::from_listings(
            &[(InstrumentFamily::Currency, row.clone())],
            at,
        )
        .unwrap();
        let manifest = &universe.manifests[0];
        let reference =
            |row: &Value| manifest.verify_reference(json!({"instrument":row}), &universe.book, at);
        let original = reference(&row).unwrap();
        // A compact standalone archive may only identify the asset in its
        // nominal. A refresh cannot lose an ISO code already on record.
        row.as_object_mut().unwrap().remove("isoCurrencyName");
        let compact = reference(&row).unwrap();
        assert!(universe.check_listing(&compact).is_err());
        assert!(original.check_execution_refresh(&compact).is_err());
        row["isoCurrencyName"] = json!("cny");
        assert!(reference(&row).is_err());
        row["isoCurrencyName"] = json!(code.to_ascii_uppercase());
        row["nominal"]["currency"] = row["isoCurrencyName"].clone();
        let current = reference(&row).unwrap();
        universe.check_listing(&current).unwrap();
        original.check_execution_refresh(&current).unwrap();
        row["isoCurrencyName"] = json!("cny");
        row["nominal"]["currency"] = json!("cny");
        let changed = reference(&row).unwrap();
        assert!(universe.check_listing(&changed).is_err());
        assert!(original.check_execution_refresh(&changed).is_err());
    }

    #[rstest::rstest]
    fn mixed_snapshot_pins_deliverable_and_prices_native_units() {
        use nautilus_model::{instruments::Instrument, types::Quantity};

        let at = UnixNanos::from(20_u64);
        let mut row = json!({
            "uid":"kzt", "positionUid":"kzt-position", "ticker":"KZTRUB_TOM",
            "classCode":"CETS", "realExchange":"REAL_EXCHANGE_MOEX", "exchange":"FX",
            "currency":"rub", "lot":1000, "isoCurrencyName":"kzt",
            "nominal":{"currency":"kzt","units":"100"}, "minPriceIncrement":{"nano":2_500_000}
        });
        let rows = [
            (InstrumentFamily::Share, listing()),
            (InstrumentFamily::Currency, row.clone()),
        ];
        let universe = TBankInstrumentUniverse::from_listings(&rows, at).unwrap();
        let id = InstrumentId::from("KZTRUB_TOM-CETS.MOEX");
        assert_eq!(universe.mappings().nth(1).unwrap().instrument, id);
        assert_eq!(universe.mapping(id), universe.mappings().nth(1));
        assert!(universe.mapping(InstrumentId::from("OTHER.MOEX")).is_none());
        let pair = universe
            .load_reference(id, json!({"instrument":row}), at)
            .unwrap();
        assert_eq!(pair.base_currency(), Some(Currency::KZT()));
        assert_eq!(pair.multiplier().as_decimal(), Decimal::new(1, 2));
        let amount = pair
            .try_calculate_notional_value(Quantity::from(10_000), Price::from("18.4525"), None)
            .unwrap();
        assert_eq!(amount.as_decimal(), Decimal::new(184_525, 2));
        row["nominal"]["currency"] = json!("amd");
        assert!(
            universe
                .load_reference(id, json!({"instrument":row}), at)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case::share_class("shareType", json!("SHARE_TYPE_PREFERRED"))]
    #[case::asset("assetUid", json!("changed"))]
    #[case::nominal("nominal", json!({"currency":"rub","units":"30"}))]
    #[case::nominal_currency("nominal", json!({"currency":"usd","units":"3"}))]
    fn share_refresh_pins_contract_across_trading_status_changes(
        #[case] key: &str,
        #[case] replacement: Value,
    ) {
        let mut row = listing();
        row["assetUid"] = json!("original");
        row["nominal"] = json!({"currency":"rub","units":"3"});
        let (universe, equities) =
            TBankInstrumentUniverse::from_shares(vec![row.clone()], 10.into()).unwrap();
        let id = equities[0].id;
        row["nominal"] = json!({"currency":"RUB","units":3,"nano":0});
        row["buyAvailableFlag"] = json!(false);
        row["tradingStatus"] = json!("SECURITY_TRADING_STATUS_BREAK_IN_TRADING");
        universe
            .load_reference(id, json!({"instrument":row}), 11.into())
            .unwrap();
        let mut changed = row.clone();
        changed[key] = replacement;
        assert!(
            universe
                .load_reference(id, json!({"instrument":changed}), 12.into())
                .is_err()
        );
        universe
            .load_reference(id, json!({"instrument":row}), 13.into())
            .unwrap();
    }

    #[rstest::rstest]
    #[case::indexed("indexedNominalFlag", json!(true))]
    #[case::subordinated("subordinatedFlag", json!(true))]
    #[case::issue("issueKind", json!("documentary"))]
    #[case::call("callDate", json!("2029-01-01T00:00:00Z"))]
    #[case::base("baseTypeName", json!("different"))]
    #[case::spread("rateSpreadPct", json!({"units":"2","nano":1}))]
    #[case::lost_spread("rateSpreadPct", Value::Null)]
    #[case::bad_spread("rateSpreadPct", json!({"units":"2","nano":-1}))]
    #[case::repayment("amortizationFlag", json!(true))]
    #[case::coupon("floatingCouponFlag", json!(true))]
    #[case::schedule("couponQuantityPerYear", json!(4))]
    #[case::initial_nominal("initialNominal", json!({"currency":"rub","units":"500"}))]
    #[case::bond_type("bondType", json!("BOND_TYPE_STRUCTURAL"))]
    fn bond_refresh_pins_terms_but_allows_accrual_changes(
        #[case] key: &str,
        #[case] replacement: Value,
    ) {
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["bondType"] = json!("BOND_TYPE_UNSPECIFIED");
        row["amortizationFlag"] = json!(false);
        row["floatingCouponFlag"] = json!(false);
        row["indexedNominalFlag"] = json!(false);
        row["subordinatedFlag"] = json!(false);
        row["issueKind"] = json!("non_documentary");
        row["callDate"] = json!("2028-01-01T00:00:00Z");
        row["baseTypeName"] = json!("fixed");
        row["rateSpreadPct"] = json!({"units":"2"});
        row["couponQuantityPerYear"] = json!(2);
        row["initialNominal"] = json!({"currency":"rub","units":"1000"});
        row["nominal"] = row["initialNominal"].clone();
        let universe = TBankInstrumentUniverse::from_listings(
            &[(InstrumentFamily::Bond, row.clone())],
            10.into(),
        )
        .unwrap();
        let id = universe.manifests[0].mapping.instrument;
        row["rateSpreadPct"] = json!({"units":2,"nano":0});
        row["callDate"] = json!("2028-01-01T03:00:00+03:00");
        row["aciValue"] = json!({"currency":"rub","units":"4"});
        universe
            .archived_reference(id, json!({"instrument":row}), 11.into())
            .unwrap();
        row[key] = replacement;
        assert!(
            universe
                .archived_reference(id, json!({"instrument":row}), 12.into())
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case::instrument_uid("uid")]
    #[case::position_uid("positionUid")]
    #[case::lot_size("lot")]
    fn execution_refresh_rejects_an_independently_valid_replacement(#[case] field: &str) {
        let mut selected = manifest();
        let mut source = share();
        let mut dated = terms();
        let original = verify(source.clone(), &selected, &dated, 10.into()).unwrap();

        match field {
            "uid" => {
                selected.mapping.uid = "new-uid".into();
                source["instrument"][field] = json!(selected.mapping.uid);
            }
            "positionUid" => {
                selected.position_uid = "new-position".into();
                source["instrument"][field] = json!(selected.position_uid);
            }
            "lot" => {
                selected.mapping.lot_size = 100;
                dated.money.lot_size = Decimal::from(100);
                source["instrument"][field] = json!(100);
            }
            _ => unreachable!(),
        }
        let current = verify(source, &selected, &dated, 11.into()).unwrap();
        assert!(original.check_execution_refresh(&current).is_err());

        let universe = TBankInstrumentUniverse::new(
            vec![manifest()],
            Arc::new(TermsBook::new(vec![terms()]).unwrap()),
        )
        .unwrap();
        let mut committed = false;
        assert!(
            universe
                .retain_with_commit([&current], || {
                    committed = true;
                    Ok(())
                })
                .is_err()
        );
        assert!(!committed);
        universe.retain_live_details([&original]).unwrap();
    }

    #[rstest::rstest]
    #[case::share_type(InstrumentFamily::Share, "shareType", None)]
    #[case::share_nominal(InstrumentFamily::Share, "nominal", Some(json!({"currency":"rub","units":"5"})))]
    #[case::fund_focus(InstrumentFamily::Fund, "focusType", Some(json!("FOCUS_TYPE_EQUITY")))]
    #[case::fund_asset(InstrumentFamily::Fund, "assetUid", Some(json!("different")))]
    #[case::fund_figi(InstrumentFamily::Fund, "figi", None)]
    #[case::optional_isin(InstrumentFamily::Share, "isin", Some(json!("RU0000000000")))]
    fn cash_execution_refresh_requires_the_original_contract(
        #[case] family: InstrumentFamily,
        #[case] field: &str,
        #[case] change: Option<Value>,
    ) {
        let mut selected = manifest();
        selected.family = family;
        selected.isin = None;
        let mut row = listing();
        if family == InstrumentFamily::Fund {
            row.as_object_mut().unwrap().remove("shareType");
            row["focusType"] = json!("FOCUS_TYPE_FIXED_INCOME");
            row["assetUid"] = json!("asset");
            row["figi"] = json!("original");
        }
        let reference = |row: &Value, time: u64| {
            verify(json!({"instrument":row}), &selected, &terms(), time.into()).unwrap()
        };
        let original = reference(&row, 10);
        row["buyAvailableFlag"] = json!(false);
        row["tradingStatus"] = json!("SECURITY_TRADING_STATUS_BREAK_IN_TRADING");
        original
            .check_execution_refresh(&reference(&row, 11))
            .unwrap();
        assert!(
            original
                .check_execution_refresh(&reference(&row, 9))
                .is_err()
        );

        if let Some(value) = change {
            row[field] = value;
        } else {
            row.as_object_mut().unwrap().remove(field);
        }
        let current = reference(&row, 12);
        assert!(original.check_execution_refresh(&current).is_err());
    }

    #[rstest::rstest]
    fn production_bond_order_requires_explicit_non_indexed_nominal() {
        let (mut reference, _) = crate::orders::tests::fixture();
        reference.manifest.family = InstrumentFamily::Bond;
        reference.manifest.mapping.lot_size = 1;
        reference.source = json!({"instrument": {
            "nominal":{"currency":"rub","units":"1000"},
            "initialNominal":{"currency":"rub","units":"1000"},
            "floatingCouponFlag":false,"perpetualFlag":false,"amortizationFlag":false
        }});
        let nominal = Decimal::from(1000);
        assert_eq!(reference.production_bond_nominal().unwrap(), nominal);
        assert!(reference.production_bond_order_nominal().is_err());

        for flag in [json!(true), json!("false"), Value::Null] {
            reference.source["instrument"]["indexedNominalFlag"] = flag;
            assert!(reference.production_bond_history_nominal().is_err());
            assert!(reference.production_bond_order_nominal().is_err());
        }
        reference.source["instrument"]["indexedNominalFlag"] = json!(false);
        assert_eq!(reference.production_bond_order_nominal().unwrap(), nominal);
        reference.source["instrument"]["amortizationFlag"] = json!(true);
        assert!(reference.production_bond_order_nominal().is_err());
    }

    #[rstest::rstest]
    fn undated_floating_coupon_requires_unchanged_non_indexed_principal_for_history_only() {
        let (mut reference, _) = crate::orders::tests::bond_fixture();
        reference.source["instrument"]["floatingCouponFlag"] = json!(true);
        assert!(reference.production_bond_history_nominal().is_err());
        reference.source["instrument"]["indexedNominalFlag"] = json!(false);
        assert_eq!(
            reference.production_bond_history_nominal().unwrap(),
            Decimal::from(1000)
        );
        assert!(reference.production_bond_nominal().is_err());
        assert!(reference.production_bond_order_nominal().is_err());

        for (field, value) in [
            ("indexedNominalFlag", json!(true)),
            ("indexedNominalFlag", json!("false")),
            ("floatingCouponFlag", Value::Null),
            ("floatingCouponFlag", json!("true")),
            ("amortizationFlag", json!(true)),
            ("perpetualFlag", json!(true)),
            ("nominal", json!({"currency":"rub","units":"900"})),
            ("nominal", json!({"currency":"usd","units":"1000"})),
        ] {
            let mut changed = reference.clone();
            changed.source["instrument"][field] = value;
            assert!(changed.production_bond_history_nominal().is_err());
        }
        reference.manifest.mapping.lot_size = 2;
        assert!(reference.production_bond_history_nominal().is_err());
    }

    #[rstest::rstest]
    fn bond_execution_refresh_accepts_accrual_but_rejects_coupon_revision() {
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["bondType"] = json!("BOND_TYPE_UNSPECIFIED");
        row["nominal"] = json!({"currency":"rub","units":"1000"});
        row["couponQuantityPerYear"] = json!(2);
        let universe = TBankInstrumentUniverse::from_listings(
            &[(InstrumentFamily::Bond, row.clone())],
            10.into(),
        )
        .unwrap();
        let reference = |row: &Value, time: u64| {
            universe.manifests[0]
                .verify_reference(json!({"instrument":row}), &universe.book, time.into())
                .unwrap()
        };
        let original = reference(&row, 10);
        row["aciValue"] = json!({"currency":"rub","units":"5"});
        original
            .check_execution_refresh(&reference(&row, 11))
            .unwrap();
        row["couponQuantityPerYear"] = json!(4);
        assert!(
            original
                .check_execution_refresh(&reference(&row, 12))
                .is_err()
        );
    }

    #[rstest::rstest]
    fn contract_refresh_rejects_strike_and_direction_changes() {
        let row = json!({
            "basicAsset":"SBER", "assetType":"TYPE_SECURITY", "direction":"OPTION_DIRECTION_CALL",
            "style":"OPTION_STYLE_EUROPEAN", "strikePrice":{"currency":"rub","units":"300"}
        });
        let expected = listing_details(InstrumentFamily::Option, &row).unwrap();
        let mut current = verify(share(), &manifest(), &terms(), 20_u64.into()).unwrap();
        current.manifest.family = InstrumentFamily::Option;
        current.source["instrument"] = row.clone();
        current.source["instrument"]["buyAvailableFlag"] = json!(false);
        current.check_details(&expected).unwrap();
        current.source["instrument"]["strikePrice"]["units"] = json!("301");
        assert!(current.check_details(&expected).is_err());
        current.source["instrument"] = row;
        current.source["instrument"]["direction"] = json!("OPTION_DIRECTION_PUT");
        assert!(current.check_details(&expected).is_err());
    }

    #[tokio::test]
    async fn mixed_discovery_validates_the_entire_selection_before_io() {
        let client =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();
        let share = InstrumentId::from("SBER-TQBR.MOEX");
        let other = InstrumentId::from("SBER-TQBR.OTHER");

        for id in [share, other] {
            let error = client
                .moex_instruments(&[
                    (InstrumentFamily::Share, share),
                    (InstrumentFamily::Fund, id),
                ])
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("invalid or duplicate MOEX instrument")
            );
        }
    }

    #[tokio::test]
    async fn share_discovery_validates_the_entire_selection_before_io() {
        let client = TBankClient::new(Environment::Sandbox, "fixture".into(), 1).unwrap();
        let share = InstrumentId::from("SBER-TQBR.MOEX");
        let other = InstrumentId::from("SBER-TQBR.OTHER");

        assert_eq!(
            client.moex_shares(&[]).await.unwrap_err().to_string(),
            "expected at least one share"
        );

        for id in [share, other] {
            let error = client.moex_shares(&[share, id]).await.unwrap_err();
            assert_eq!(error.to_string(), "invalid or duplicate MOEX instrument");
        }
    }

    #[tokio::test]
    async fn direct_lookups_validate_all_boards_before_the_first_request() {
        let client = TBankClient::new(Environment::Sandbox, "fixture".into(), 1)
            .unwrap()
            .with_direct_lookups();
        let share = InstrumentId::from("SBER-TQBR.MOEX");
        let invalid = InstrumentId::from("MISSING.MOEX");

        for family in [
            InstrumentFamily::Share,
            InstrumentFamily::Fund,
            InstrumentFamily::Bond,
            InstrumentFamily::Currency,
            InstrumentFamily::Future,
            InstrumentFamily::Option,
        ] {
            let error = client
                .moex_instruments(&[(InstrumentFamily::Share, share), (family, invalid)])
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), "board-qualified instrument required");
        }
        let error = client.moex_shares(&[share, invalid]).await.unwrap_err();
        assert_eq!(error.to_string(), "board-qualified instrument required");
    }

    #[rstest::rstest]
    fn direct_lookup_requires_expected_family_and_board() {
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let source = json!({"instrument":listing()});
        let row = InstrumentFamily::Share
            .checked_listing(&id, source.clone())
            .unwrap();
        assert_eq!(row, listing());
        assert!(
            InstrumentFamily::Fund
                .checked_listing(&id, source.clone())
                .is_err()
        );
        let other = InstrumentId::from("SBER-TQTF.MOEX");
        assert!(
            InstrumentFamily::Share
                .checked_listing(&other, source)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    fn active_derivatives_reject_hidden_conflicts(#[case] family: InstrumentFamily) {
        let mut current = listing();
        current["firstTradeDate"] = json!("1970-01-01T00:00:00.000000005Z");
        current["lastTradeDate"] = json!("1970-01-01T00:00:00.000000015Z");
        current["expirationDate"] = json!("1970-01-01T00:00:00.000000020Z");
        let mut disabled = current.clone();
        disabled["apiTradeAvailableFlag"] = json!(false);
        disabled["uid"] = json!("another");
        let mut foreign = current.clone();
        foreign["realExchange"] = json!("REAL_EXCHANGE_RTS");
        let mut expired = current.clone();
        expired["ticker"] = json!("OLD");
        expired["lastTradeDate"] = json!("1970-01-01T00:00:00.000000010Z");
        let mut malformed = disabled.clone();
        malformed["ticker"] = json!("OTHER");
        malformed["apiTradeAvailableFlag"] = json!("true");

        for conflict in [disabled, foreign, expired, malformed] {
            for rows in [
                [current.clone(), conflict.clone()],
                [conflict, current.clone()],
            ] {
                assert!(active_derivatives(family, &rows, 10.into()).is_err());
            }
        }
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    fn active_derivatives_check_both_endpoints_and_preserve_full_catalog(
        #[case] family: InstrumentFamily,
    ) {
        let mut current = listing();
        current["firstTradeDate"] = json!("1970-01-01T00:00:00.000000005Z");
        current["lastTradeDate"] = json!("1970-01-01T00:00:00.000000015Z");
        current["expirationDate"] = json!("1970-01-01T00:00:00.000000020Z");
        let mut old = current.clone();
        old["uid"] = json!("old");
        old["ticker"] = json!("OLD");
        old["lastTradeDate"] = json!("1970-01-01T00:00:00.000000010Z");
        old["minPriceIncrement"] = Value::Null;
        let mut future = current.clone();
        future["uid"] = json!("future");
        future["ticker"] = json!("NEXT");
        future["firstTradeDate"] = json!("1970-01-01T00:00:00.000000011Z");
        let mut disabled = listing();
        disabled["uid"] = json!("disabled");
        disabled["ticker"] = json!("OFF");
        disabled["apiTradeAvailableFlag"] = json!(false);
        let mut foreign = listing();
        foreign["realExchange"] = json!("REAL_EXCHANGE_RTS");
        foreign["uid"] = json!("foreign");
        let rows = [old, disabled, current.clone(), future, foreign];
        assert_eq!(moex_identities(family.catalog(), &rows).unwrap().len(), 4);
        assert_eq!(
            active_derivatives(family, &rows, 10.into()).unwrap(),
            vec![(family, current.clone())]
        );
        let mut item = verify(share(), &manifest(), &terms(), 10.into()).unwrap();
        item.require_derivative_window(10.into()).unwrap();
        item.manifest.family = family;
        item.source["instrument"] = current.clone();
        let check = |at: u64| item.require_derivative_window(at.into());
        assert!(check(4).is_err());
        check(5).unwrap();
        check(14).unwrap();
        assert!(check(15).is_err());
        assert!(check(16).is_err());
        current["lastTradeDate"] = json!("1970-01-01T00:00:00.000000030Z");
        assert!(in_derivative_window(&current, 19.into()).unwrap());
        assert!(!in_derivative_window(&current, 20.into()).unwrap());
        assert!(active_derivatives(family, &[current.clone()], 20.into()).is_err());
        for invalid in [Value::Null, json!("1970-01-01T00:00:00.000000004Z")] {
            current["lastTradeDate"] = invalid;
            assert!(active_derivatives(family, &[current.clone()], 10.into()).is_err());
        }
    }

    #[rstest::rstest]
    #[case(InstrumentKind::Options)]
    #[case(InstrumentKind::Futures)]
    fn empty_derivative_catalog_is_not_a_successful_refresh(#[case] kind: InstrumentKind) {
        let err = moex_identities(kind, &[]).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("empty T-Bank {} catalog", kind.method())
        );
        assert!(
            moex_identities(InstrumentKind::Indicatives, &[])
                .unwrap()
                .is_empty()
        );
    }

    #[rstest::rstest]
    #[case(InstrumentKind::Shares)]
    #[case(InstrumentKind::Bonds)]
    #[case(InstrumentKind::Currencies)]
    #[case(InstrumentKind::Etfs)]
    #[case(InstrumentKind::Options)]
    #[case(InstrumentKind::Futures)]
    fn catalog_refresh_rejects_empty_moex_coverage(#[case] kind: InstrumentKind) {
        let mut foreign = listing();
        foreign["realExchange"] = json!("REAL_EXCHANGE_RTS");
        assert!(moex_identities(kind, &[]).is_err());
        assert!(moex_identities(kind, &[foreign]).is_err());
    }

    #[rstest::rstest]
    fn catalog_refresh_requires_every_uid_even_with_more_rows() {
        let kind = InstrumentKind::Indicatives;
        let boardless = json!({"uid":"index","ticker":"TRTI","exchange":"MOEX"});
        let mut extra = boardless.clone();
        extra["uid"] = json!("other");
        extra["ticker"] = json!("OTHER");
        let previous = moex_identities(kind, &[listing(), boardless.clone()]).unwrap();
        let baseline = catalog_baseline(kind, &previous).unwrap();
        let mut inactive = listing();
        inactive["apiTradeAvailableFlag"] = json!(false);
        let fresh = moex_identities(kind, &[extra.clone(), boardless, inactive]).unwrap();
        check_catalog_coverage(baseline.clone(), &fresh).unwrap();
        let mut changed = extra.clone();
        changed["uid"] = json!("third");
        let missing = moex_identities(kind, &[listing(), extra, changed]).unwrap();
        assert!(check_catalog_coverage(baseline, &missing).is_err());
    }

    #[rstest::rstest]
    #[case("figi", "other")]
    #[case("ticker", "OTHER")]
    #[case("classCode", "OTHER")]
    #[case("uid", "other")]
    fn catalog_refresh_rejects_reassigned_identities(#[case] key: &str, #[case] replacement: &str) {
        let kind = InstrumentKind::Shares;
        let previous = moex_identities(kind, &[listing()]).unwrap();
        let mut changed = listing();
        changed[key] = json!(replacement);
        let fresh = moex_identities(kind, &[changed]).unwrap();
        assert!(
            check_catalog_coverage(catalog_baseline(kind, &previous).unwrap(), &fresh).is_err()
        );
    }

    #[rstest::rstest]
    fn catalog_discovery_retains_inactive_identities_and_rejects_collisions() {
        let mut foreign = listing();
        foreign["realExchange"] = json!("REAL_EXCHANGE_RTS");
        foreign["uid"] = json!("foreign");
        let mut inactive = listing();
        inactive["apiTradeAvailableFlag"] = json!(false);
        inactive["minPriceIncrement"] = Value::Null;
        inactive["figi"] = json!("");
        let selected =
            moex_identities(InstrumentKind::Shares, &[foreign, inactive.clone()]).unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].0, Some(InstrumentId::from("SBER-TQBR.MOEX")));
        assert_eq!(selected[0].1.figi, None);
        inactive["uid"] = json!("other");
        assert!(moex_identities(InstrumentKind::Shares, &[listing(), inactive.clone()]).is_err());
        inactive["classCode"] = json!("");
        assert!(moex_identities(InstrumentKind::Shares, &[inactive]).is_err());
    }

    #[rstest::rstest]
    #[case("part/other")]
    #[case("part other")]
    #[case("..")]
    fn catalog_rejects_unroutable_uids_before_selection(#[case] uid: &str) {
        let mut row = listing();
        row["uid"] = json!(uid);
        assert!(moex_identities(InstrumentKind::Shares, &[row.clone()]).is_err());
        let mut identity = CatalogIdentity::deserialize(&row).unwrap();
        identity.figi = None;
        let prior = [(Some(InstrumentId::from("SBER-TQBR.MOEX")), identity)];
        assert!(catalog_baseline(InstrumentKind::Shares, &prior).is_err());
    }

    #[rstest::rstest]
    fn indicative_without_board_keeps_uid_without_inventing_a_native_id() {
        let row = json!({"uid":"trti-uid","ticker":"TRTI","classCode":"","exchange":"MOEX"});
        let items =
            moex_identities(InstrumentKind::Indicatives, &[row.clone(), listing()]).unwrap();
        assert_eq!(items.len(), 2);
        assert!(items[0].0.is_none());
        assert_eq!(items[0].1.uid, "trti-uid");
        assert_eq!(items[1].0, Some(InstrumentId::from("SBER-TQBR.MOEX")));
        assert!(moex_identities(InstrumentKind::Indicatives, &[row.clone(), row]).is_err());
    }

    #[rstest::rstest]
    fn manifest_lookup_preserves_configured_symbol_and_rejects_duplicate_board_alias() {
        let first = manifest();
        let id = first.mapping.instrument;
        let book = Arc::new(TermsBook::new(vec![terms()]).unwrap());
        let universe = TBankInstrumentUniverse::new(vec![first.clone()], book.clone()).unwrap();
        assert_eq!(universe.id_by_uid("uid").unwrap(), id);
        assert_eq!(universe.id_by_ticker("SBER", Some("TQBR")).unwrap(), id);
        assert_eq!(universe.isin(id).unwrap(), Some("RU0009029540"));
        assert_eq!(universe.id_by_isin("RU0009029540", None).unwrap(), id);
        assert_eq!(universe.position_uid(id).unwrap(), "position");
        assert_eq!(
            universe
                .id_by_position_uid("position", Some("TQBR"))
                .unwrap(),
            id
        );
        assert_eq!(universe.figi(id).unwrap(), None);
        assert!(universe.id_by_figi("uid", None).is_err());
        let mut alias = first.clone();
        alias.mapping.instrument = InstrumentId::from("SBER-TQBR.MOEX");
        alias.mapping.uid = "other".into();
        assert!(TBankInstrumentUniverse::new(vec![first, alias], book).is_err());
    }

    #[rstest::rstest]
    fn security_lookup_requires_a_unique_listing_even_with_a_board() {
        let first = listing();
        let mut alias = first.clone();
        alias["ticker"] = json!("OLD");
        alias["uid"] = json!("previous");
        let mut other = first.clone();
        other["classCode"] = json!("TQTF");
        other["uid"] = json!("other");
        let at = UnixNanos::from(20_u64);
        let (universe, equities) =
            TBankInstrumentUniverse::from_shares(vec![first.clone(), alias, other], at).unwrap();

        for board in [None, Some("TQBR"), Some("UNKNOWN")] {
            assert!(universe.id_by_isin("RU0009029540", board).is_err());
            assert!(universe.id_by_position_uid("position", board).is_err());
        }
        assert_eq!(universe.id_by_uid("previous").unwrap(), equities[1].id);
        assert_eq!(
            universe.id_by_isin("RU0009029540", Some("TQTF")).unwrap(),
            equities[2].id
        );
        assert_eq!(
            universe
                .id_by_position_uid("position", Some("TQTF"))
                .unwrap(),
            equities[2].id
        );

        for key in ["positionUid", "isin"] {
            let mut changed = first.clone();
            changed[key] = json!("different");
            assert!(
                universe
                    .load_reference(equities[0].id, json!({"instrument":changed}), at)
                    .is_err()
            );
        }
    }

    #[rstest::rstest]
    fn trading_schedule_groups_preserve_boards_and_unresolved_exchanges() {
        let make = |exchange: &str, board: &str| {
            let mut item = listing();
            item["exchange"] = json!(exchange);
            item["classCode"] = json!(board);
            item["uid"] = json!(board);
            (InstrumentFamily::Share, item)
        };
        let provider = TBankInstrumentUniverse::from_listings(
            &[
                make("moex", "TQBR"),
                make("Unknown", "TQTF"),
                make("MOEX", "TQTD"),
            ],
            5.into(),
        )
        .unwrap();
        let ids: Vec<_> = provider.mappings().map(|m| m.instrument).collect();
        let groups = provider.trading_schedule_groups().unwrap();
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[&None], [ids[1]]);
        assert_eq!(groups[&Some("MOEX".to_string())], [ids[0], ids[2]]);
        let invalid =
            TBankInstrumentUniverse::from_listings(&[make("../other", "TQBR")], 5.into()).unwrap();
        assert!(invalid.trading_schedule_groups().is_err());
    }

    #[rstest::rstest]
    fn listing_lookup_disambiguates_boards_and_pins_figi_on_refresh() {
        let mut first = listing();
        first["figi"] = json!("BBG004730N88");
        let mut second = first.clone();
        second["classCode"] = json!("TQTF");
        second["uid"] = json!("other");
        let at = UnixNanos::from(20_u64);
        let (universe, equities) =
            TBankInstrumentUniverse::from_shares(vec![first.clone(), second], at).unwrap();
        assert!(universe.id_by_ticker("SBER", None).is_err());
        assert!(universe.id_by_figi("BBG004730N88", None).is_err());
        assert_eq!(universe.id_by_uid("other").unwrap(), equities[1].id);
        assert_eq!(
            universe.id_by_figi("BBG004730N88", Some("TQTF")).unwrap(),
            equities[1].id
        );
        assert_eq!(
            universe.id_by_ticker("SBER", Some("TQBR")).unwrap(),
            equities[0].id
        );
        let id = equities[0].id;
        assert_eq!(universe.figi(id).unwrap(), Some("BBG004730N88"));
        universe
            .load_reference(id, json!({"instrument":first}), at)
            .unwrap();

        for changed in [Value::Null, json!("BBG004730N89")] {
            first["figi"] = changed;
            assert!(
                universe
                    .load_reference(id, json!({"instrument":first}), at)
                    .is_err()
            );
        }
    }

    #[rstest::rstest]
    fn share_selection_is_ordered_and_rejects_ambiguous_listings() {
        let first = InstrumentId::from("SBER-TQBR.MOEX");
        let second = InstrumentId::from("SBER-TQTF.MOEX");
        let mut other = listing();
        other["classCode"] = json!("TQTF");
        other["uid"] = json!("another");
        let selected = select_listings(&[listing(), other.clone()], &[second, first]).unwrap();
        assert_eq!(selected[0]["uid"], "another");
        assert_eq!(selected[1]["uid"], "uid");
        other["classCode"] = json!("TQBR");
        assert!(select_listings(&[listing(), other.clone()], &[first]).is_err());
        assert!(select_listings(&[listing()], &[second]).is_err());
        assert!(
            TBankInstrumentUniverse::from_shares(vec![listing(), other], 20_u64.into()).is_err()
        );
        let mut foreign = listing();
        foreign["realExchange"] = json!("REAL_EXCHANGE_RTS");
        assert!(TBankInstrumentUniverse::from_shares(vec![foreign], 20_u64.into()).is_err());
    }

    #[rstest::rstest]
    fn catalog_recovery_requires_bounded_qualified_selection_and_transport_failure() {
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let catalog = json!({"instruments":[listing()]});
        assert_eq!(
            catalog_selection(Ok(catalog), &[id], 1).unwrap(),
            Some(vec![listing()])
        );
        let interrupted = || Err(crate::tbank::CatalogTransportInterrupted.into());
        assert!(
            catalog_selection(interrupted(), &[id], 120)
                .unwrap()
                .is_none()
        );
        assert!(catalog_selection(interrupted(), &[id], 121).is_err());
        let unqualified = InstrumentId::from("SBER.MOEX");
        assert!(catalog_selection(interrupted(), &[id, unqualified], 2).is_err());
        assert!(
            catalog_selection(Err(anyhow::anyhow!("T-Bank transport failure")), &[id], 1).is_err()
        );

        for catalog in [
            json!({}),
            json!({"instruments":[]}),
            json!({"instruments":[listing(), listing()]}),
        ] {
            assert!(catalog_selection(Ok(catalog), &[id], 1).is_err());
        }
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Bond, 8)]
    #[case(InstrumentFamily::Option, 8)]
    #[case(InstrumentFamily::Share, 16)]
    #[case(InstrumentFamily::Currency, 1)]
    #[case(InstrumentFamily::Fund, 1)]
    #[case(InstrumentFamily::Future, 1)]
    fn direct_lookup_is_bounded_and_requires_qualified_symbols(
        #[case] family: InstrumentFamily,
        #[case] limit: usize,
    ) {
        let mut ids: Vec<_> = (0..=limit)
            .map(|i| InstrumentId::from(format!("S{i}-TQBR.MOEX").as_str()))
            .collect();
        assert!(!family.direct_lookup(&[]));
        assert!(family.direct_lookup(&ids[..limit]));
        assert!(!family.direct_lookup(&ids));
        ids[limit - 1] = InstrumentId::from("UNQUALIFIED.MOEX");
        assert!(!family.direct_lookup(&ids[..limit]));
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Fund)]
    #[case(InstrumentFamily::Currency)]
    #[case(InstrumentFamily::Future)]
    fn direct_lookup_groups_only_qualified_boards_of_one_ticker(#[case] family: InstrumentFamily) {
        let mut ids: Vec<_> = (0..9)
            .map(|i| InstrumentId::from(format!("ASSET-TOM-B{i}.MOEX").as_str()))
            .collect();
        assert!(family.direct_lookup(&ids[..8]));
        assert!(!family.direct_lookup(&ids));
        ids[1] = InstrumentId::from("ASSET-TOD-B1.MOEX");
        assert!(!family.direct_lookup(&ids[..2]));
        ids[1] = InstrumentId::from("ASSET.MOEX");
        assert!(!family.direct_lookup(&ids[..2]));
    }

    #[rstest::rstest]
    fn identity_filters_return_all_matching_listings_without_guessing_a_board() {
        let mut first = listing();
        first["figi"] = json!("first-figi");
        let mut other = first.clone();
        other["classCode"] = json!("TQTF");
        other["uid"] = json!("other");
        other["figi"] = json!("");
        let (universe, equities) =
            TBankInstrumentUniverse::from_shares(vec![other, first], 20_u64.into()).unwrap();
        let ids = [equities[0].id, equities[1].id];
        let mut filters = HashMap::from([
            ("isin".to_owned(), "RU0009029540".to_owned()),
            ("position_uid".to_owned(), "position".to_owned()),
        ]);
        assert_eq!(universe.matching_ids(&filters).unwrap(), ids);
        filters.insert("figi".into(), "first-figi".into());
        assert_eq!(universe.matching_ids(&filters).unwrap(), [ids[1]]);
        filters.insert("uid".into(), "other".into());
        assert!(universe.matching_ids(&filters).unwrap().is_empty());
        filters.remove("figi");
        assert_eq!(universe.matching_ids(&filters).unwrap(), [ids[0]]);
        filters.insert("position_uid".into(), "other".into());
        assert!(universe.matching_ids(&filters).unwrap().is_empty());
    }

    #[tokio::test]
    async fn provider_filters_are_ordered_and_validate_all_ids_before_io() {
        let first = listing();
        let mut other = first.clone();
        other["classCode"] = json!("TQTF");
        other["uid"] = json!("second");
        let (universe, equities) =
            TBankInstrumentUniverse::from_shares(vec![other, first], 20_u64.into()).unwrap();
        let ids = [equities[0].id, equities[1].id];
        let mut filters = HashMap::from([
            ("family".to_string(), "share".to_string()),
            ("exchange".to_string(), "MOEX".to_string()),
            ("ticker".to_string(), "SBER".to_string()),
        ]);
        assert_eq!(universe.matching_ids(&filters).unwrap(), ids);
        filters.insert("class_code".into(), "TQTF".into());
        assert_eq!(universe.matching_ids(&filters).unwrap(), [ids[0]]);
        let client =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();
        let mut provider = TBankInstrumentProvider::new(client, universe);
        provider
            .store_mut()
            .add(InstrumentAny::Equity(equities[0].clone()));
        let error = provider.load_ids(&ids, Some(&filters)).await.unwrap_err();
        assert!(error.to_string().contains("outside filtered selection"));
        assert!(provider.load(&ids[1], Some(&filters)).await.is_err());
        filters.insert("family".into(), "unknown".into());
        assert!(provider.load_all(Some(&filters)).await.is_err());
        assert!(provider.store().contains(&ids[0]));
        assert!(!provider.store().is_initialized());
        filters.insert("family".into(), "bond".into());
        provider.load_all(Some(&filters)).await.unwrap();
        assert!(provider.store().is_initialized());
        assert_eq!(provider.store().count(), 0);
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

    #[tokio::test]
    async fn perpetual_bond_requires_positive_evidence_and_has_no_expiry() {
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["bondType"] = json!("BOND_TYPE_UNSPECIFIED");
        row["nominal"] = json!({"currency":"rub","units":"1000"});
        row["placementDate"] = json!("1970-01-01T00:00:00.000000001Z");
        let at = UnixNanos::from(20_u64);
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let build = |row: &Value| {
            TBankInstrumentUniverse::from_listings(&[(InstrumentFamily::Bond, row.clone())], at)
                .unwrap()
        };
        assert!(
            build(&row)
                .load_reference(id, json!({"instrument":row}), at)
                .is_err()
        );
        row["perpetualFlag"] = json!(true);
        let universe = build(&row);
        let source = json!({"instrument":row});
        let verified = universe.archived_reference(id, source.clone(), at).unwrap();
        assert!(
            live_instruments::spot_instrument(&verified, Currency::RUB(), Some(&universe.book))
                .is_err()
        );
        let client =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();
        assert!(
            live_instruments::current_definition(
                &client,
                &verified,
                &universe.book,
                live_instruments::DefinitionPurpose::Execution { max_age_ns: 10 }
            )
            .await
            .is_err()
        );
        let InstrumentAny::Bond(bond) = universe.load_reference(id, source, at).unwrap() else {
            panic!("expected a bond");
        };
        assert_eq!(bond.maturity_at(), None);
        let restored: Bond = serde_json::from_value(serde_json::to_value(&bond).unwrap()).unwrap();
        assert_eq!(restored, bond);
        restored.validate_definition(&universe.book).unwrap();
        row["maturityDate"] = json!("1971-01-01T00:00:00Z");
        assert!(
            build(&row)
                .load_reference(id, json!({"instrument":row}), at)
                .is_err()
        );
        row["perpetualFlag"] = json!(false);
        assert!(
            universe
                .load_reference(id, json!({"instrument":row}), at)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn foreign_bond_catalog_requires_matching_visible_terms_and_blocks_execution() {
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["bondType"] = json!("BOND_TYPE_UNSPECIFIED");
        row["nominal"] = json!({"currency":"usd","units":"1000"});
        row["placementDate"] = json!("1970-01-01T00:00:00.000000001Z");
        row["maturityDate"] = json!("1971-01-01T00:00:00Z");
        let at = UnixNanos::from(20_u64);
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let mut fx = terms();
        fx.instrument = id;
        fx.effective_to = Some(21_u64.into());
        fx.money.quotation = QuoteConvention::CleanPercent {
            nominal: Decimal::from(1000),
            nominal_currency: Currency::USD(),
            nominal_fx: Some(Decimal::from(90)),
        };
        let build = |publications| {
            TBankInstrumentUniverse::from_listings_with_bond_terms(
                &[(InstrumentFamily::Bond, row.clone())],
                at,
                publications,
            )
        };
        assert!(build(vec![]).is_err());
        assert!(build(vec![fx.clone(), fx.clone()]).is_err());
        assert!(
            build(vec![DatedTerms {
                effective_to: None,
                ..fx.clone()
            }])
            .is_err()
        );
        assert!(
            build(vec![DatedTerms {
                available_at: 21_u64.into(),
                ..fx.clone()
            }])
            .is_err()
        );
        let universe = build(vec![fx]).unwrap();
        assert!(universe.historical_terms().is_none());
        let source = json!({"instrument":row});
        let verified = universe.archived_reference(id, source.clone(), at).unwrap();
        assert!(
            live_instruments::spot_instrument(&verified, Currency::RUB(), Some(&universe.book))
                .is_err()
        );
        assert!(
            universe
                .load_reference(id, source.clone(), 21_u64.into())
                .is_err()
        );
        let InstrumentAny::Bond(bond) = universe.load_reference(id, source, at).unwrap() else {
            panic!("expected a bond");
        };
        assert_eq!(bond.currency(), Currency::RUB());
        assert_eq!(bond.nominal_currency(), Currency::USD());
    }

    #[rstest::rstest]
    fn dollar_bond_catalog_does_not_authorize_ruble_execution() {
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["bondType"] = json!("BOND_TYPE_UNSPECIFIED");
        row["currency"] = json!("usd");
        row["nominal"] = json!({"currency":"usd","units":"1000"});
        row["placementDate"] = json!("1970-01-01T00:00:00.000000001Z");
        row["maturityDate"] = json!("1971-01-01T00:00:00Z");
        let at = UnixNanos::from(20_u64);
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let universe =
            TBankInstrumentUniverse::from_listings(&[(InstrumentFamily::Bond, row.clone())], at)
                .unwrap();
        let verified = universe
            .archived_reference(id, json!({"instrument":row}), at)
            .unwrap();
        let InstrumentAny::Bond(bond) = universe
            .load_reference(id, json!({"instrument":row}), at)
            .unwrap()
        else {
            panic!("expected a bond");
        };
        assert_eq!(bond.currency(), Currency::USD());
        assert!(
            live_instruments::spot_instrument(&verified, Currency::RUB(), Some(&universe.book))
                .is_err()
        );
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
        assert_eq!(bond.isin().unwrap().as_str(), "RU0009029540");
        assert_eq!(bond.lot_size(), Decimal::from(10));
        assert!(
            verified
                .bond_definition(&book, 1_u64.into(), 10_u64.into())
                .is_err()
        );
        let mut published = InstrumentAny::Bond(bond);
        prepare_publication(&verified, &mut published, &book, 15_u64.into()).unwrap();
        assert_eq!(published.ts_event(), observed);
        assert_eq!(published.ts_init(), UnixNanos::from(15));
        assert!(prepare_publication(&verified, &mut published, &book, 20_u64.into()).is_err());
        let InstrumentAny::Bond(published) = published else {
            panic!("expected bond");
        };
        published.validate_definition(&book).unwrap();
        assert_eq!(published.isin().unwrap().as_str(), "RU0009029540");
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
    fn retained_derivative_requires_original_publication_and_matching_native_economics() {
        let mut entry = manifest();
        entry.family = InstrumentFamily::Option;
        entry.expected_expiry = Some(20_u64.into());
        entry.expected_activation = Some(1_u64.into());
        entry.expected_underlying_units = Some(Decimal::ONE);
        let mut row = share()["instrument"].clone();
        row["paymentType"] = json!("OPTION_PAYMENT_TYPE_PREMIUM");
        row["settlementType"] = json!("OPTION_EXECUTION_TYPE_CASH_SETTLEMENT");
        row["settlementCurrency"] = json!("rub");
        row["basicAssetSize"] = json!({"units":"1"});
        row["basicAsset"] = json!("SBER");
        row["assetType"] = json!("TYPE_SECURITY");
        row["direction"] = json!("OPTION_DIRECTION_PUT");
        row["style"] = json!("OPTION_STYLE_EUROPEAN");
        row["strikePrice"] = json!({"units":"270","currency":"rub"});
        row["expirationDate"] = json!("1970-01-01T00:00:00.000000020Z");
        row["firstTradeDate"] = json!("1970-01-01T00:00:00.000000001Z");
        row["lastTradeDate"] = json!("1970-01-01T00:00:00.000000015Z");
        let bytes = serde_json::to_vec(&row).unwrap();
        let mut term = terms();
        term.source_sha256 = evidence_digest(&bytes);
        let publication = [term.clone()];
        let verified = entry.retained_derivative(&publication, &bytes).unwrap();
        assert!(
            !verified.api_trade_available && !verified.buy_available && !verified.sell_available
        );
        assert_eq!(verified.observed_at, term.available_at);
        let book = TermsBook::new(publication.to_vec()).unwrap();
        let original = live_instruments::definition(&verified, &book, None)
            .unwrap()
            .instrument;
        let mut cached = original.clone();
        let check = crate::class_execution::check_retained_derivative;
        let InstrumentAny::OptionContract(contract) = &mut cached else {
            panic!("expected native option");
        };
        contract.ts_init = 42_u64.into();
        check(&cached, &original).unwrap();
        let InstrumentAny::OptionContract(contract) = &mut cached else {
            unreachable!();
        };
        contract.strike_price = Price::from("271");
        assert!(check(&cached, &original).is_err());
        assert!(entry.retained_derivative(&[], &bytes).is_err());
        assert!(
            entry
                .retained_derivative(&[term.clone(), term.clone()], &bytes)
                .is_err()
        );
        assert!(
            manifest()
                .retained_derivative(&publication, &bytes)
                .is_err()
        );
        row["lastTradeDate"] = json!("1970-01-01T00:00:00.000000001Z");
        let altered = serde_json::to_vec(&row).unwrap();
        assert!(entry.retained_derivative(&publication, &altered).is_err());
        term.source_sha256 = evidence_digest(&altered);
        assert!(entry.retained_derivative(&[term], &altered).is_err());
    }

    #[rstest::rstest]
    fn derivative_window_survives_catalog_and_live_restart() {
        let mut row = share()["instrument"].clone();
        row["classCode"] = json!("SPBFUT");
        row["realExchange"] = json!("REAL_EXCHANGE_MOEX");
        row["futuresType"] = json!("DELIVERY_TYPE_PHYSICAL_DELIVERY");
        row["minPriceIncrementAmount"] = json!({"units":"1"});
        row["basicAssetSize"] = json!({"units":"100"});
        row["basicAsset"] = json!("SBER");
        row["basicAssetPositionUid"] = json!("underlying");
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
        let explicit =
            TBankInstrumentUniverse::new(catalog.manifests.clone(), Arc::clone(&catalog.book))
                .unwrap();
        let read = |row: &Value| {
            catalog.manifests[0]
                .verify_reference(json!({"instrument":row}), &catalog.book, 6.into())
                .unwrap()
        };
        let original = read(&row);
        assert!(explicit.derivative_trading_window(id).unwrap().is_none());
        assert!(
            explicit
                .retain_with_commit([&original], || anyhow::bail!("discard"))
                .is_err()
        );
        assert!(explicit.derivative_trading_window(id).unwrap().is_none());
        explicit.retain_live_details([&original]).unwrap();
        let combined = TBankInstrumentUniverse::from_catalogs(&[(&catalog, None)]).unwrap();

        for selection in [&combined, &explicit] {
            let saved = selection.snapshot_json().unwrap();
            let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
            let window = restored.derivative_trading_window(id).unwrap().unwrap();
            assert_eq!(window, DerivativeTradingWindow::from_listing(&row).unwrap());
            assert!(!window.contains(0.into()));
            assert!(window.contains(1.into()));
            assert!(window.contains(14.into()));
            assert!(!window.contains(15.into()));
            assert!(!window.contains(20.into()));
            let check = |item: &VerifiedInstrument| {
                restored.check_listing(item)?;
                restored.retain_live_details([item])
            };
            let mut same = row.clone();
            same["lastTradeDate"] = json!("1970-01-01T03:00:00.000000015+03:00");
            same["apiTradeAvailableFlag"] = json!(false);
            check(&read(&same)).unwrap();

            for (field, change) in [
                (
                    "lastTradeDate",
                    Some(json!("1970-01-01T00:00:00.000000016Z")),
                ),
                ("lastTradeDate", None),
                ("futuresType", Some(json!("DELIVERY_TYPE_CASH_SETTLEMENT"))),
                ("basicAssetPositionUid", Some(json!("other"))),
                ("basicAssetPositionUid", None),
            ] {
                let mut other = row.clone();
                if let Some(value) = change {
                    other[field] = value;
                } else {
                    other.as_object_mut().unwrap().remove(field);
                }
                let changed = read(&other);
                assert!(check(&changed).is_err(), "{field}");
                assert!(
                    original.check_execution_refresh(&changed).is_err(),
                    "{field}"
                );
            }
            assert_eq!(restored.snapshot_json().unwrap(), saved);
        }
    }

    #[rstest::rstest]
    fn rfud_futures_terms_keep_independent_conflicts_after_restore() {
        use crate::moex::MoexContractSnapshot;

        let mut row = share()["instrument"].clone();
        row["classCode"] = json!("SPBFUT");
        row["lot"] = json!(1);
        row["realExchange"] = json!("REAL_EXCHANGE_MOEX");
        row["futuresType"] = json!("DELIVERY_TYPE_CASH_SETTLEMENT");
        row["minPriceIncrementAmount"] = json!({"nano":830_030_000});
        row["initialMarginOnBuy"] = json!({"units":"12","currency":"rub"});
        row["initialMarginOnSell"] = json!({"units":"15","currency":"rub"});
        row["basicAssetSize"] = json!({"units":"100"});
        row["basicAsset"] = json!("SBER");
        row["assetType"] = json!("TYPE_SECURITY");
        row["expirationDate"] = json!("1970-01-03T00:00:00Z");
        row["firstTradeDate"] = json!("1970-01-01T00:00:00.000000001Z");
        row["lastTradeDate"] = json!("1970-01-02T12:00:00Z");
        let start = 1_000_000_000_u64;
        let catalog = TBankInstrumentUniverse::from_listings(
            &[(InstrumentFamily::Future, row)],
            (start + 10).into(),
        )
        .unwrap();
        let saved = catalog.snapshot_json().unwrap();
        let provider = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        let body = br#"{"securities":{"columns":["SECID","BOARDID","MINSTEP","STEPPRICE","LASTTRADEDATE","LASTDELDATE","IMTIME","INITIALMARGIN"],"data":[["SBER","RFUD",0.02,0.82081,"1970-01-02","1970-01-02","1970-01-01 03:00:01",16]]}}"#;
        let snapshot =
            MoexContractSnapshot::from_response(body, (start + 15).into(), "RFUD", "SBER").unwrap();
        let at = (start + 30).into();
        let report = provider
            .compare_futures_terms(&snapshot, at, 14, 29)
            .unwrap();
        assert_eq!(
            report.conflicts,
            [
                FuturesTermsConflict::PriceIncrement,
                FuturesTermsConflict::TickValue,
                FuturesTermsConflict::InitialMargin,
                FuturesTermsConflict::StaleBrokerReference,
                FuturesTermsConflict::StaleExchangeReference,
                FuturesTermsConflict::StaleMargin,
            ]
        );
        assert_eq!(report.deadline_ns, start + 24);
        assert_eq!(report.exchange_source_sha256, evidence_digest(body));
        assert_eq!(report.broker_tick_rub, Decimal::new(83003, 5));
        assert_eq!(report.exchange_tick_rub, Decimal::new(82081, 5));
        assert!(
            provider
                .confirmed_futures_margin(&snapshot, at, 500, 100)
                .is_err()
        );
        assert!(
            provider
                .compare_futures_terms(&snapshot, (start + 14).into(), 500, 100)
                .is_err()
        );
        assert_eq!(provider.snapshot_json().unwrap(), saved);
    }

    #[rstest::rstest]
    fn archived_contract_uses_original_catalog_digest_after_snapshot_restore() {
        let mut row = share()["instrument"].clone();
        row["classCode"] = json!("SPBFUT");
        row["realExchange"] = json!("REAL_EXCHANGE_MOEX");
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
        let restored =
            TBankInstrumentUniverse::from_snapshot_json(&catalog.snapshot_json().unwrap()).unwrap();
        let (item, book) = restored
            .archived_contract(&serde_json::to_vec_pretty(&row).unwrap())
            .unwrap();
        assert_eq!(item.observed_at, UnixNanos::from(5));
        assert!(!item.api_trade_available);
        let id = item.manifest.mapping.instrument;
        assert!(book.resolve(id, 4.into(), 4.into()).is_err());
        assert_eq!(
            book.resolve(id, 5.into(), 5.into()).unwrap().id,
            item.terms_id
        );
        row["lastTradeDate"] = json!("1970-01-01T00:00:00.000000016Z");
        assert!(
            restored
                .archived_contract(&serde_json::to_vec(&row).unwrap())
                .is_err()
        );
    }

    #[rstest::rstest]
    fn retained_future_checks_the_cached_multiplier_without_repricing() {
        use nautilus_model::types::Quantity;

        let mut entry = manifest();
        entry.family = InstrumentFamily::Future;
        entry.expected_expiry = Some(20_u64.into());
        entry.expected_activation = Some(1_u64.into());
        entry.expected_underlying_units = Some(Decimal::from(1000));
        let mut row = share()["instrument"].clone();
        row["minPriceIncrementAmount"] = json!({"units":"1"});
        row["basicAssetSize"] = json!({"units":"1000"});
        row["basicAsset"] = json!("INDEX");
        row["assetType"] = json!("TYPE_INDEX");
        row["expirationDate"] = json!("1970-01-01T00:00:00.000000020Z");
        row["firstTradeDate"] = json!("1970-01-01T00:00:00.000000001Z");
        row["lastTradeDate"] = json!("1970-01-01T00:00:00.000000015Z");
        let bytes = serde_json::to_vec(&row).unwrap();
        let mut term = terms();
        term.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::ONE,
        };
        term.source_sha256 = evidence_digest(&bytes);
        let verified = entry
            .retained_derivative(std::slice::from_ref(&term), &bytes)
            .unwrap();
        assert!(!verified.api_trade_available);
        let book = TermsBook::new(vec![term]).unwrap();
        let definition =
            live_instruments::definition(&verified, &book, Some(Decimal::new(1, 1))).unwrap();
        let mut cached = definition.instrument.clone();
        let check = crate::class_execution::check_retained_derivative;
        check(&cached, &definition.instrument).unwrap();
        let InstrumentAny::FuturesContract(future) = &mut cached else {
            panic!("expected futures contract");
        };
        future.multiplier = Quantity::from(1000);
        assert!(check(&cached, &definition.instrument).is_err());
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

//! Explicit UID and sourced dated instrument identity validation for T-Bank.
//!
//! Current broker metadata is evidence of current terms, not historical terms.
//! The caller supplies independently retained and authenticated publications.

use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::{
    UnixNanos, datetime::try_datetime_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_model::{
    financial::{DatedTerms, QuoteConvention, TermsBook},
    identifiers::Symbol,
    instruments::Bond,
    types::{Currency, Price},
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    common::segment,
    market::MarketMapping,
    tbank::{Quotation, TBankClient},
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

#[cfg(test)]
mod tests {
    use nautilus_model::financial::{MarginRates, MoneyTerms};

    use super::*;

    fn manifest() -> InstrumentManifest {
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

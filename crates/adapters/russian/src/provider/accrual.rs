//! Reconcile one day's broker accrual with the independently denominated bond reference.

use anyhow::Context;
use jiff::{Timestamp, civil::Date, tz::TimeZone};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::InstrumentClose,
    enums::InstrumentCloseType,
    financial::{BondConsideration, ExactMoney, PublishedBondQuote, QuantityUnit, QuoteConvention},
    identifiers::InstrumentId,
    instruments::{Bond, Instrument, InstrumentAny},
    types::Currency,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{InstrumentFamily, TBankInstrumentUniverse};
use crate::{
    live_instruments,
    tbank::{Environment, Quotation, TBankClient, evidence_digest},
};

/// Retain both responses together. Authenticate archived inputs before replay.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BondAccrualSnapshot {
    environment: Environment,
    uid: String,
    started_at: UnixNanos,
    reference_at: UnixNanos,
    available_at: UnixNanos,
    reference: Value,
    calendar: Value,
}

fn day(at: UnixNanos) -> anyhow::Result<Date> {
    Ok(Timestamp::from_nanosecond(i128::from(at.as_u64()))?
        .to_zoned(TimeZone::get("Europe/Moscow")?)
        .date())
}

fn explicit_amount(value: &Value) -> anyhow::Result<Decimal> {
    anyhow::ensure!(
        !value["units"].is_null() || !value["nano"].is_null(),
        "missing accrual amount"
    );
    serde_json::from_value::<Quotation>(value.clone())?.decimal()
}

impl TBankClient {
    /// Capture the current Moscow day's reference and accrual for one selected bond.
    /// No account or order is required. Validate the snapshot with the provider before use.
    ///
    /// # Errors
    /// Returns an error if discovery, identity, environment or the broker read fails.
    pub async fn bond_accrual_snapshot(
        &self,
        provider: &TBankInstrumentUniverse,
        instrument: InstrumentId,
    ) -> anyhow::Result<BondAccrualSnapshot> {
        provider.check_fx_environment(self)?;
        let manifest = provider.manifest(&instrument)?;
        anyhow::ensure!(manifest.family == InstrumentFamily::Bond, "bond required");
        let clock = get_atomic_clock_realtime();
        let started_at = clock.get_time_ns();
        let verified = self
            .verify_instrument(manifest, &provider.current_book())
            .await?;
        provider.check_listing(&verified)?;
        let date = day(verified.observed_at)?;
        let uid = manifest.mapping.uid.clone();
        let calendar = self
            .post(
                "InstrumentsService",
                "GetAccruedInterests",
                json!({
                    "instrumentId":uid,
                    "from":format!("{date}T00:00:00Z"),
                    "to":format!("{date}T23:59:59Z"),
                }),
            )
            .await?;
        provider.retain_live_details([&verified])?;
        Ok(BondAccrualSnapshot {
            environment: self.environment(),
            uid,
            started_at,
            reference_at: verified.observed_at,
            available_at: clock.get_time_ns(),
            reference: verified.source,
            calendar,
        })
    }
}

impl TBankInstrumentUniverse {
    /// Value a position at the accrual snapshot using an already observed session close.
    /// The caller sets the maximum age from exchange time, including non-trading days.
    /// This valuation does not establish a future settlement amount.
    ///
    /// # Errors
    /// Returns an error if the close is stale or unavailable, terms changed, or the
    /// accrual, instrument lifecycle or native quantity fails validation.
    pub fn bond_close_valuation(
        &self,
        close: &InstrumentClose,
        snapshot: &BondAccrualSnapshot,
        quantity: Decimal,
        max_close_age_ns: u64,
    ) -> anyhow::Result<BondConsideration> {
        let at = snapshot.available_at;
        let id = close.instrument_id;
        anyhow::ensure!(
            close.close_type == InstrumentCloseType::EndOfSession
                && !close.ts_event.is_zero()
                && close.ts_event <= close.ts_init
                && close.ts_init <= at
                && max_close_age_ns > 0
                && at.as_u64() - close.ts_event.as_u64() <= max_close_age_ns,
            "invalid, unavailable or stale bond session close"
        );

        if let Some((observed_at, _)) = self.listing_details.get(&id) {
            anyhow::ensure!(
                *observed_at <= close.ts_event,
                "bond session close predates catalog observation"
            );
        }
        let book = self.current_book();
        let original = book.resolve(id, close.ts_event, close.ts_event)?;
        anyhow::ensure!(
            original == book.resolve(id, at, at)?,
            "bond terms changed since session close"
        );
        let (bond, quote) = self.bond_mark(id, snapshot, close.close_price.as_decimal())?;
        anyhow::ensure!(
            bond.activation_ns()
                .is_none_or(|start| start <= close.ts_event),
            "session close predates bond activation"
        );
        let value = bond.consideration(&book, &quote, quantity, QuantityUnit::Native)?;
        value.dirty()?;
        Ok(value)
    }

    /// Value a caller-supplied clean percentage at capture time. This indicative mark
    /// cannot establish the accrued amount or exchange rate at future settlement.
    ///
    /// # Errors
    /// Returns an error if identity, dates, terms, nominal or per-security accrual disagree.
    pub fn bond_mark(
        &self,
        instrument: InstrumentId,
        snapshot: &BondAccrualSnapshot,
        clean_percent: Decimal,
    ) -> anyhow::Result<(Bond, PublishedBondQuote)> {
        let at = snapshot.available_at;
        let date = day(at)?;
        anyhow::ensure!(
            !snapshot.started_at.is_zero()
                && snapshot.started_at <= snapshot.reference_at
                && snapshot.reference_at <= at
                && at.as_u64() - snapshot.started_at.as_u64() <= 120_000_000_000
                && day(snapshot.started_at)? == date,
            "invalid bond accrual chronology"
        );
        let manifest = self.manifest(&instrument)?;
        anyhow::ensure!(
            manifest.family == InstrumentFamily::Bond
                && manifest.mapping.uid == snapshot.uid
                && self
                    .broker_fx_environment
                    .is_none_or(|env| env == snapshot.environment),
            "bond accrual identity mismatch"
        );
        let book = self.current_book();
        let verified = self.archived_reference(
            instrument,
            snapshot.reference.clone(),
            snapshot.reference_at,
        )?;
        let InstrumentAny::Bond(bond) =
            live_instruments::definition(&verified, &book, None)?.instrument
        else {
            anyhow::bail!("bond definition required");
        };
        let terms = book.resolve(instrument, at, at)?;
        let QuoteConvention::CleanPercent {
            nominal,
            nominal_currency,
            nominal_fx,
        } = terms.money.quotation
        else {
            anyhow::bail!("bond terms required");
        };
        anyhow::ensure!(
            terms.id == verified.terms_id && terms.money.currency == Currency::RUB(),
            "unchanged RUB settlement terms required"
        );
        let rows = snapshot.calendar["accruedInterests"]
            .as_array()
            .context("missing accrual calendar")?;
        let [row] = rows.as_slice() else {
            anyhow::bail!("expected a single accrual day");
        };
        anyhow::ensure!(
            row["date"] == format!("{date}T00:00:00Z")
                && explicit_amount(&row["nominal"])? == nominal,
            "accrual date or nominal mismatch"
        );
        let reference_amount = &snapshot.reference["instrument"]["aciValue"];
        let amount = explicit_amount(reference_amount)?;
        anyhow::ensure!(
            amount >= Decimal::ZERO
                && live_instruments::money(reference_amount, nominal_currency)? == amount,
            "invalid nominal currency accrual"
        );
        // Quotation::decimal always has scale nine. The calendar lacks a currency
        // tag, so require exact agreement with a separately converted MoneyValue.
        let mut expected = ExactMoney {
            currency: nominal_currency,
            amount_nanos: amount.mantissa(),
        };

        if nominal_currency != terms.money.currency {
            expected = expected.convert_at_rate(
                terms.money.currency,
                nominal_fx.context("missing nominal FX")?,
            )?;
        }
        let accrued_per_bond = explicit_amount(&row["value"])?;
        anyhow::ensure!(
            accrued_per_bond.mantissa() == expected.amount_nanos,
            "calendar and converted bond accrual disagree"
        );
        let quote = PublishedBondQuote {
            instrument,
            terms_id: verified.terms_id,
            trade_at: at,
            settlement_at: at,
            available_at: at,
            accrual_source_sha256: evidence_digest(&serde_json::to_vec(&(
                snapshot,
                &terms.source_sha256,
            ))?),
            clean_percent,
            accrued_per_bond,
        };
        bond.consideration(&book, &quote, terms.money.lot_size, QuantityUnit::Native)?;
        Ok((bond, quote))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::tests::listing;

    fn bond_snapshot() -> (TBankInstrumentUniverse, InstrumentId, BondAccrualSnapshot) {
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["bondType"] = json!("BOND_TYPE_UNSPECIFIED");
        row["nominal"] = json!({"currency":"rub","units":"1000"});
        row["aciValue"] = json!({"currency":"rub","units":"0"});
        row["placementDate"] = json!("1970-01-01T00:00:00.000000001Z");
        row["maturityDate"] = json!("1971-01-01T00:00:00Z");
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let universe = TBankInstrumentUniverse::from_listings(
            &[(InstrumentFamily::Bond, row.clone())],
            10_u64.into(),
        )
        .unwrap();
        let midnight = 21 * 3_600_000_000_000_u64;
        let snapshot = BondAccrualSnapshot {
            environment: Environment::Sandbox,
            uid: row["uid"].as_str().unwrap().into(),
            started_at: (midnight - 2).into(),
            reference_at: (midnight - 1).into(),
            available_at: midnight.into(),
            reference: json!({"instrument":row}),
            calendar: json!({"accruedInterests":[{
                "date":"1970-01-02T00:00:00Z",
                "nominal":{"units":"1000"},
                "value":{"nano":0}
            }]}),
        };
        (universe, id, snapshot)
    }

    #[rstest::rstest]
    fn closing_valuation_uses_exchange_age_and_observed_accrual() {
        use nautilus_model::types::Price;

        let (universe, id, mut snapshot) = bond_snapshot();
        let at = snapshot.available_at.as_u64();
        snapshot.started_at = at.into();
        snapshot.reference_at = at.into();
        snapshot.reference["instrument"]["aciValue"]["nano"] = json!(500_000_000);
        snapshot.calendar["accruedInterests"][0]["value"] = json!({"nano":500_000_000});
        let close = InstrumentClose::new(
            id,
            Price::from("99.00"),
            InstrumentCloseType::EndOfSession,
            (at - 5).into(),
            (at - 1).into(),
        );
        let value = |event: InstrumentClose, age| {
            universe.bond_close_valuation(&event, &snapshot, Decimal::TWO, age)
        };
        let mark = value(close, 5).unwrap();
        assert_eq!(mark.clean.amount_nanos, 1_980_000_000_000);
        assert_eq!(mark.accrued.amount_nanos, 1_000_000_000);
        assert_eq!(mark.dirty().unwrap().amount_nanos, 1_981_000_000_000);
        assert!(value(close, 4).is_err());
        assert!(value(close, 0).is_err());

        for invalid in [
            InstrumentClose {
                close_type: InstrumentCloseType::Settlement,
                ..close
            },
            InstrumentClose {
                close_type: InstrumentCloseType::ContractExpired,
                ..close
            },
            InstrumentClose {
                ts_init: (at + 1).into(),
                ..close
            },
            InstrumentClose {
                ts_event: at.into(),
                ..close
            },
            InstrumentClose {
                ts_event: 0_u64.into(),
                ..close
            },
            InstrumentClose {
                ts_event: 9_u64.into(),
                ..close
            },
            InstrumentClose {
                close_price: Price::from("99.001"),
                ..close
            },
            InstrumentClose {
                instrument_id: InstrumentId::from("OTHER.MOEX"),
                ..close
            },
        ] {
            assert!(value(invalid, at).is_err(), "{invalid:?}");
        }
        assert!(
            universe
                .bond_close_valuation(&close, &snapshot, Decimal::ZERO, 5)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn zero_must_be_explicit_and_both_reads_must_share_a_moscow_day() {
        let (universe, id, mut snapshot) = bond_snapshot();
        let midnight = snapshot.available_at.as_u64();
        let mark = |s: &BondAccrualSnapshot| universe.bond_mark(id, s, Decimal::from(100));
        assert!(mark(&snapshot).is_err());
        snapshot.started_at = midnight.into();
        snapshot.reference_at = midnight.into();
        assert_eq!(mark(&snapshot).unwrap().1.accrued_per_bond, Decimal::ZERO);
        snapshot.available_at = (midnight + 120_000_000_001).into();
        assert!(mark(&snapshot).is_err());
        snapshot.available_at = midnight.into();
        snapshot.calendar["accruedInterests"][0]["value"] = json!({});
        assert!(mark(&snapshot).is_err());
        snapshot.calendar["accruedInterests"][0]["value"] = json!({"nano":0});
        snapshot.reference["instrument"]["aciValue"] = json!({"currency":"rub"});
        assert!(mark(&snapshot).is_err());
    }
}

//! Convert dated MOEX perpetual publications to native RUB clearing inputs.
use anyhow::Context;
use jiff::{Timestamp, ToSpan, civil::Date, tz::TimeZone};
use nautilus_core::UnixNanos;
use nautilus_model::financial::PerpetualSettlement;
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize};

use super::{IssFuturesHistory, MoexFuturesSettlement, daily, digest};
use crate::common::segment;

/// Explicit tie rule for funding at exactly half a kopeck.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FundingMidpoint {
    Reject,
    AwayFromZero,
    NearestEven,
}

/// Evidence for a perpetual contract over an inclusive range of Moscow trade dates.
/// The multiplier is the number of underlying units per native contract.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PerpetualSpecification {
    pub secid: String,
    pub from: Date,
    pub till: Date,
    pub units_per_contract: u32,
    pub midpoint: FundingMidpoint,
    pub available_at: UnixNanos,
    pub source_sha256: String,
}

/// Authenticated final RUB amounts per underlying unit for one exchange date.
/// The digest must cover both values, including an explicit zero dividend.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PerpetualFixing {
    pub secid: String,
    pub trade_date: Date,
    #[serde(deserialize_with = "exact")]
    pub funding_rub: Decimal,
    #[serde(deserialize_with = "exact")]
    pub dividend_rub: Decimal,
    pub available_at: UnixNanos,
    pub source_sha256: String,
}

pub(super) fn exact<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Decimal, D::Error> {
    let text = String::deserialize(deserializer)?;
    Decimal::from_str_exact(&text).map_err(serde::de::Error::custom)
}

fn evidence(at: UnixNanos, sha: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !at.is_zero()
            && sha.len() == 64
            && sha
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "missing perpetual publication evidence"
    );
    Ok(())
}

pub(super) fn moscow(at: UnixNanos) -> anyhow::Result<Date> {
    Ok(Timestamp::from_nanosecond(i128::from(at.as_u64()))?
        .to_zoned(TimeZone::get("Europe/Moscow")?)
        .date())
}

impl PerpetualSpecification {
    fn check(&self, secid: &str, date: Date) -> anyhow::Result<()> {
        segment(&self.secid)?;
        evidence(self.available_at, &self.source_sha256)?;
        anyhow::ensure!(
            self.secid == secid
                && self.units_per_contract > 0
                && (self.from..=self.till).contains(&date),
            "missing dated perpetual specification"
        );
        Ok(())
    }

    // Work on the exact ratio. Decimal multiplication can silently reduce scale.
    fn kopecks(&self, amount: Decimal, funding: bool) -> anyhow::Result<i64> {
        let amount = amount.normalize();
        let top = amount
            .mantissa()
            .checked_mul(i128::from(self.units_per_contract))
            .and_then(|v| v.checked_mul(100))
            .context("perpetual amount overflow")?;
        let base = 10_i128.pow(amount.scale());
        let whole = top / base;
        let fraction = (top % base).abs() * 2;
        anyhow::ensure!(
            funding || fraction == 0,
            "fractional dividend kopeck requires an explicit settlement"
        );
        let increment = if fraction == base {
            match self.midpoint {
                FundingMidpoint::Reject => anyhow::bail!("ambiguous half-kopeck funding"),
                FundingMidpoint::AwayFromZero => true,
                FundingMidpoint::NearestEven => whole % 2 != 0,
            }
        } else {
            fraction > base
        };
        let rounded = if increment {
            whole
                .checked_add(top.signum())
                .context("perpetual rounding overflow")?
        } else {
            whole
        };
        Ok(i64::try_from(rounded)?)
    }

    /// Convert a final publication to one settlement before submitting a clearing schedule.
    /// The caller authenticates the source documents and specifies the actual session boundary.
    ///
    /// # Errors
    /// Returns an error if identity, date, clocks, evidence or arithmetic are invalid.
    pub fn settlement(
        &self,
        fixing: &PerpetualFixing,
        at: UnixNanos,
    ) -> anyhow::Result<PerpetualSettlement> {
        self.check(&fixing.secid, fixing.trade_date)?;
        evidence(fixing.available_at, &fixing.source_sha256)?;
        let available_at = self.available_at.max(fixing.available_at);
        let date = moscow(at)?;
        anyhow::ensure!(
            available_at <= at
                && moscow(fixing.available_at)? >= fixing.trade_date
                && (fixing.trade_date..=fixing.trade_date.checked_add(1.day())?).contains(&date),
            "perpetual fixing outside clearing window"
        );
        let source = serde_json::to_vec(&("moex-perpetual-v1", self, fixing, at))?;
        Ok(PerpetualSettlement {
            instrument: format!("{}-SPBFUT.MOEX", self.secid).parse()?,
            at,
            available_at,
            source_sha256: digest(&source),
            funding_kopecks: self.kopecks(fixing.funding_rub, true)?,
            dividend_kopecks: self.kopecks(fixing.dividend_rub, false)?,
            variation_only: false,
        })
    }
}

fn validate_specs(secid: &str, specifications: &[PerpetualSpecification]) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..=31).contains(&specifications.len()),
        "expected one to 31 perpetual specifications"
    );

    for spec in specifications {
        spec.check(secid, spec.from)?;
    }
    Ok(())
}

fn contract_funding(
    specifications: &[PerpetualSpecification],
    date: Date,
    amount: Option<Decimal>,
    as_of: Option<UnixNanos>,
) -> anyhow::Result<i64> {
    let mut matching = specifications.iter().filter(|s| {
        (s.from..=s.till).contains(&date) && as_of.is_none_or(|at| s.available_at <= at)
    });
    let spec = matching
        .next()
        .context("missing dated perpetual specification")?;
    anyhow::ensure!(
        matching.next().is_none(),
        "ambiguous perpetual specification"
    );
    spec.kopecks(amount.context("missing RFUD funding")?, true)
}

impl MoexFuturesSettlement {
    /// Calculate signed funding per contract from evidence visible at the strategy clock.
    /// The caller authenticates the specifications. This calculation has no cash effect.
    ///
    /// # Errors
    /// Returns an error if the observation is invalid or unavailable, the visible
    /// specification is missing or ambiguous, or the amount cannot be converted.
    pub fn funding_kopecks(
        &self,
        specifications: &[PerpetualSpecification],
        as_of: UnixNanos,
    ) -> anyhow::Result<i64> {
        evidence(self.ts_init, &self.source_sha256)?;
        anyhow::ensure!(
            self.ts_event == self.ts_init && self.ts_init <= as_of,
            "invalid or unavailable RFUD receipt"
        );
        let id = self.instrument_id.to_string();
        let secid = id
            .strip_suffix("-SPBFUT.MOEX")
            .context("expected MOEX futures identifier")?;
        let date = self.trade_date.parse::<Date>()?;
        anyhow::ensure!(
            date.to_string() == self.trade_date,
            "invalid RFUD trade date"
        );
        daily::validate(secid, date, date, self.ts_init)?;
        validate_specs(secid, specifications)?;
        contract_funding(specifications, date, self.swap_rate_rub, Some(as_of))
    }
}

impl IssFuturesHistory {
    /// Calculate retrospective signed RUB funding per native contract on every RFUD date.
    /// Each row requires exactly one operator-authenticated specification.
    /// The download clock remains the original receipt time of this history.
    ///
    /// # Errors
    /// Returns an error if coverage is missing or ambiguous or an amount cannot be converted.
    pub fn funding_kopecks(
        &self,
        specifications: &[PerpetualSpecification],
    ) -> anyhow::Result<Vec<(Date, i64)>> {
        validate_specs(&self.secid, specifications)?;
        let mut result = Vec::with_capacity(self.rows.len());
        for row in &self.rows {
            let funding =
                contract_funding(specifications, row.trade_date, row.swap_rate_rub, None)?;
            result.push((row.trade_date, funding));
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::json;

    use super::*;
    use crate::moex::FuturesSettlement;

    fn spec() -> PerpetualSpecification {
        serde_json::from_value(json!({
            "secid":"IMOEXF","from":"2025-01-01","till":"2025-01-31",
            "available_at":"2024-12-01T10:00:00Z","source_sha256":"a".repeat(64),
            "units_per_contract":10,"midpoint":"reject"
        }))
        .unwrap()
    }

    fn fixing() -> PerpetualFixing {
        serde_json::from_value(json!({
            "secid":"IMOEXF","trade_date":"2025-01-10",
            "available_at":"2025-01-10T20:45:00Z","source_sha256":"b".repeat(64),
            "funding_rub":"3.0048","dividend_rub":"7.86"
        }))
        .unwrap()
    }

    #[rstest]
    fn converts_daily_publication_and_binds_both_sources() {
        let terms = spec();
        let mut row = fixing();
        let at: UnixNanos = serde_json::from_value(json!("2025-01-10T21:15:00Z")).unwrap();
        let payment = terms.settlement(&row, at).unwrap();
        assert_eq!(payment.funding_kopecks, 3005);
        assert_eq!(payment.dividend_kopecks, 7860);
        assert_eq!(payment.available_at, row.available_at);
        assert_eq!(payment.instrument.to_string(), "IMOEXF-SPBFUT.MOEX");
        assert_eq!(payment.at, at);
        assert_eq!(payment.source_sha256.len(), 64);
        row.source_sha256 = "c".repeat(64);
        let revised = terms.settlement(&row, at).unwrap();
        assert_ne!(payment.source_sha256, revised.source_sha256);
        let mut replacement = terms.clone();
        replacement.source_sha256 = "d".repeat(64);
        assert_ne!(
            replacement.settlement(&row, at).unwrap().source_sha256,
            revised.source_sha256
        );
        row.dividend_rub = Decimal::new(1, 4);
        assert!(terms.settlement(&row, at).is_err());
    }

    #[rstest]
    #[case("0.0015", 2, 2)]
    #[case("-0.0025",-3,-2)]
    #[case("0.0005", 1, 0)]
    #[case("-0.0005",-1,0)]
    fn ties_require_explicit_rounding(#[case] input: &str, #[case] away: i64, #[case] even: i64) {
        let mut terms = spec();
        let value = Decimal::from_str_exact(input).unwrap();
        assert!(terms.kopecks(value, true).is_err());
        terms.midpoint = FundingMidpoint::AwayFromZero;
        assert_eq!(terms.kopecks(value, true).unwrap(), away);
        terms.midpoint = FundingMidpoint::NearestEven;
        assert_eq!(terms.kopecks(value, true).unwrap(), even);
    }

    #[rstest]
    fn rejects_late_missing_or_inconsistent_publications() {
        let terms = spec();
        let mut row = fixing();
        let at = row.available_at;
        let mut late = terms.clone();
        late.available_at = UnixNanos::from(at.as_u64() + 1);
        assert!(late.settlement(&row, at).is_err());
        assert!(
            terms
                .settlement(&row, UnixNanos::from(at.as_u64() - 1))
                .is_err()
        );
        assert!(
            terms
                .settlement(&row, UnixNanos::from(at.as_u64() + 172_800_000_000_000))
                .is_err()
        );
        row.trade_date = "2025-01-11".parse().unwrap();
        assert!(terms.settlement(&row, at).is_err());
        let mut row = fixing();
        row.secid = "USDRUBF".into();
        assert!(terms.settlement(&row, at).is_err());
        let mut row = fixing();
        row.source_sha256.clear();
        assert!(terms.settlement(&row, at).is_err());
        assert!(terms.kopecks(Decimal::MAX, true).is_err());
        assert!(terms.kopecks(Decimal::MIN, true).is_err());
    }

    #[rstest]
    fn event_funding_requires_visible_source_and_unique_terms() {
        let terms = spec();
        let receipt = UnixNanos::from(1_740_000_000_000_000_001_u64);
        let mut row = MoexFuturesSettlement {
            instrument_id: "IMOEXF-SPBFUT.MOEX".parse().unwrap(),
            trade_date: "2025-01-10".to_owned(),
            settle_price: None,
            swap_rate_rub: Some(Decimal::new(-30269, 4)),
            swap_rate_curr: None,
            open_position: None,
            source_sha256: "c".repeat(64),
            ts_event: receipt,
            ts_init: receipt,
        };
        let specs = std::slice::from_ref(&terms);
        let before = UnixNanos::from(receipt.as_u64() - 1);
        assert!(row.funding_kopecks(specs, before).is_err());
        assert_eq!(row.funding_kopecks(specs, receipt).unwrap(), -3027);

        let mut later = terms.clone();
        later.available_at = UnixNanos::from(receipt.as_u64() + 1);
        later.units_per_contract = 100;
        let both = [terms.clone(), later.clone()];
        assert_eq!(row.funding_kopecks(&both, receipt).unwrap(), -3027);
        assert!(row.funding_kopecks(&both, later.available_at).is_err());
        assert!(
            row.funding_kopecks(std::slice::from_ref(&later), receipt)
                .is_err()
        );
        assert_eq!(
            row.funding_kopecks(std::slice::from_ref(&later), later.available_at)
                .unwrap(),
            -30269
        );

        row.ts_event = before;
        assert!(row.funding_kopecks(specs, receipt).is_err());
        row.ts_event = receipt;
        row.instrument_id = "IMOEXF-SPBOPT.MOEX".parse().unwrap();
        assert!(row.funding_kopecks(specs, receipt).is_err());
        row.instrument_id = "IMOEXF-SPBFUT.MOEX".parse().unwrap();
        row.source_sha256.clear();
        assert!(row.funding_kopecks(specs, receipt).is_err());
    }

    #[rstest]
    fn selects_dated_lot_preserving_signed_rub_and_missing_data() {
        let mut first = spec();
        first.till = "2025-01-10".parse().unwrap();
        let mut second = spec();
        second.from = "2025-01-11".parse().unwrap();
        second.units_per_contract = 100;
        let mut history = IssFuturesHistory {
            secid: "IMOEXF".into(),
            received_at: fixing().available_at,
            source_sha256: "d".repeat(64),
            rows: [first.till, second.from]
                .map(|trade_date| FuturesSettlement {
                    trade_date,
                    settle_price: None,
                    swap_rate_rub: Some(Decimal::new(-30269, 4)),
                    swap_rate_curr: Some(Decimal::ZERO),
                    open_position: None,
                })
                .to_vec(),
        };
        assert_eq!(
            history
                .funding_kopecks(&[second.clone(), first.clone()])
                .unwrap(),
            vec![(first.till, -3027), (second.from, -30269)]
        );
        assert!(history.funding_kopecks(&[first.clone()]).is_err());
        assert!(history.funding_kopecks(&[first, spec()]).is_err());
        history.rows[0].swap_rate_rub = None;
        assert!(history.funding_kopecks(&[spec()]).is_err());
        history.rows[0].swap_rate_rub = Some(Decimal::ZERO);
        assert_eq!(history.funding_kopecks(&[spec()]).unwrap()[0].1, 0);
    }
}

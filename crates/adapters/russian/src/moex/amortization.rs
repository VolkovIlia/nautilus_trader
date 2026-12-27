//! Verified principal transitions across an ISS settlement date.
use anyhow::Context;
use jiff::{Timestamp, civil::Date, tz::TimeZone};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    financial::{DatedTerms, MarginRates, MoneyTerms, QuoteConvention, TermsBook},
    identifiers::InstrumentId,
    types::Currency,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use url::Url;

use super::{
    BASE, BondListing, IssBondBoard, MAX_PAGE_BYTES, MoexIssClient, Table, board::exact_number,
    digest,
};

#[derive(Deserialize)]
struct Response {
    amortizations: Table,
}

#[derive(Clone, Debug)]
pub(super) struct Schedule {
    initial: Decimal,
    maturity: Date,
    payments_sha256: String,
    terms: Vec<DatedTerms>,
}

fn midnight(date: Date) -> anyhow::Result<UnixNanos> {
    let time = date
        .at(0, 0, 0, 0)
        .to_zoned(TimeZone::get("Europe/Moscow")?)?;
    Ok(UnixNanos::from(u64::try_from(
        time.timestamp().as_nanosecond(),
    )?))
}

impl BondListing {
    fn publication(
        &self,
        hash: &str,
        received: UnixNanos,
        nominal: Decimal,
        effective_from: UnixNanos,
        effective_to: Option<UnixNanos>,
    ) -> DatedTerms {
        let id = self.id;
        DatedTerms {
            id: format!("{id}-{hash}-{effective_from}"),
            instrument: id,
            effective_from,
            effective_to,
            available_at: received,
            source_sha256: hash.to_owned(),
            supersedes: None,
            money: MoneyTerms {
                currency: self.currency,
                lot_size: Decimal::from(self.lot),
                quantity_increment: Decimal::ONE,
                price_increment: self.tick,
                margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal,
                    nominal_currency: self.currency,
                    nominal_fx: None,
                },
            },
        }
    }
}

impl IssBondBoard {
    /// Build bounded RUB indexation terms from the observed face and settlement values.
    /// Indexation does not establish a principal repayment or cash entitlement.
    ///
    /// # Errors
    /// Returns an error if the listing is unknown, unsupported, expired or incomplete.
    pub fn indexed_terms(&self, id: InstrumentId) -> anyhow::Result<Vec<DatedTerms>> {
        let row = self.listing(id)?;
        anyhow::ensure!(
            row.indexed == Some(true)
                && row.currency == Currency::RUB()
                && row.nominal_currency == row.currency,
            "indexed RUB bond required"
        );
        let nominal = row
            .settlement_nominal
            .filter(|v| *v > Decimal::ZERO)
            .context("missing indexed settlement principal")?;
        let received = self.received_at();
        let boundary = midnight(row.settlement)?;
        let end = midnight(row.settlement.tomorrow()?)?;
        anyhow::ensure!(received < end, "expired indexed settlement date");
        let hash = digest(&serde_json::to_vec(&(self.source_sha256(), received))?);
        let mut terms = Vec::new();
        if received < boundary {
            terms.push(row.publication(&hash, received, row.nominal, received, Some(boundary)));
        }
        terms.push(row.publication(&hash, received, nominal, received.max(boundary), Some(end)));
        TermsBook::new(terms.clone())?;
        Ok(terms)
    }

    /// Attach a complete RUB amortization schedule from an authenticated ISS response.
    /// Requires a partial repayment on the future settlement date.
    ///
    /// # Errors
    /// Returns an error if identity, dates, principal or repayment amounts disagree.
    pub fn with_amortization(
        mut self,
        id: InstrumentId,
        bytes: &[u8],
        received: UnixNanos,
    ) -> anyhow::Result<Self> {
        let row = self.listing(id)?;
        let zone = TimeZone::get("Europe/Moscow")?;
        let date = |at: UnixNanos| -> anyhow::Result<Date> {
            Ok(Timestamp::from_nanosecond(i128::from(at.as_u64()))?
                .to_zoned(zone.clone())
                .date())
        };
        let today = date(received)?;
        anyhow::ensure!(
            row.indexed != Some(true)
                && !self.schedules.contains_key(&id)
                && bytes.len() <= MAX_PAGE_BYTES
                && received >= self.received_at()
                && today == date(self.received_at())?
                && today < row.settlement
                && row.currency == Currency::RUB()
                && row.nominal_currency == row.currency,
            "invalid ISS amortization evidence"
        );
        let table = serde_json::from_slice::<Response>(bytes)?.amortizations;
        anyhow::ensure!(
            table.columns
                == [
                    "isin",
                    "name",
                    "issuevalue",
                    "amortdate",
                    "facevalue",
                    "initialfacevalue",
                    "faceunit",
                    "valueprc",
                    "value",
                    "value_rub",
                    "data_source",
                    "secid",
                    "primary_boardid"
                ],
            "invalid ISS amortization columns"
        );
        let first = table.data.first().context("missing ISS amortization")?;
        let initial = exact_number(first.get(5).context("missing initial principal")?)?;
        anyhow::ensure!(
            initial > Decimal::ZERO
                && initial.scale() <= 9
                && initial <= Decimal::from(1_000_000_000_000_u64),
            "unsupported principal precision"
        );
        let (ticker, board) = id
            .symbol
            .as_str()
            .rsplit_once('-')
            .context("missing board")?;
        let mut payments = Vec::with_capacity(table.data.len());
        let mut outstanding = initial;
        let mut prior = None;
        let mut next = None;
        let mut after = None;

        for r in &table.data {
            anyhow::ensure!(
                r.len() == table.columns.len()
                    && r[0] == row.isin
                    && r[6] == "RUB"
                    && r[10] == "amortization"
                    && r[11] == ticker
                    && r[12] == board,
                "invalid ISS amortization identity"
            );
            let day = r[3]
                .as_str()
                .context("missing amortization date")?
                .parse::<Date>()?;
            let amount = exact_number(&r[8])?;
            let percent = exact_number(&r[7])?;
            anyhow::ensure!(
                r[3] == day.to_string()
                    && prior.is_none_or(|d| d < day)
                    && exact_number(&r[4])? == row.nominal
                    && exact_number(&r[5])? == initial
                    && amount.scale() <= 9
                    && percent.scale() <= 6
                    && percent <= Decimal::ONE_HUNDRED
                    && percent > Decimal::ZERO
                    && amount > Decimal::ZERO
                    && amount <= outstanding
                    && exact_number(&r[9])? == amount
                    && initial
                        .checked_mul(percent)
                        .context("principal percentage overflow")?
                        == amount
                            .checked_mul(Decimal::ONE_HUNDRED)
                            .context("principal overflow")?,
                "inconsistent ISS amortization schedule"
            );
            payments.push((day.to_string(), amount.normalize().to_string()));
            prior = Some(day);
            if day > today && after.is_none() {
                anyhow::ensure!(
                    day == row.settlement && outstanding == row.nominal && amount < outstanding,
                    "expected partial principal repayment at settlement"
                );
                after = Some(outstanding - amount);
            } else if day > row.settlement && next.is_none() {
                next = Some(midnight(day)?);
            }
            outstanding -= amount;
        }
        anyhow::ensure!(
            outstanding.is_zero() && next.is_some(),
            "incomplete ISS principal schedule"
        );
        let hash = digest(&serde_json::to_vec(&(
            self.source_sha256(),
            self.received_at(),
            digest(bytes),
            received,
        ))?);
        let boundary = midnight(row.settlement)?;
        let after = after.context("missing principal transition")?;
        anyhow::ensure!(
            row.settlement_nominal.is_none_or(|value| value == after),
            "ISS settlement principal conflicts with amortization"
        );
        let mut terms = vec![
            row.publication(&hash, received, row.nominal, received, Some(boundary)),
            row.publication(&hash, received, after, boundary, next),
        ];
        terms[1].supersedes = Some(terms[0].id.clone());
        TermsBook::new(terms.clone())?;
        self.schedules.insert(
            id,
            Schedule {
                initial,
                maturity: prior.context("missing maturity")?,
                payments_sha256: digest(&serde_json::to_vec(&payments)?),
                terms,
            },
        );
        Ok(self)
    }

    /// Native terms before and after the repayment, bounded by the next payment.
    #[must_use]
    pub fn amortization_terms(&self, id: InstrumentId) -> Option<&[DatedTerms]> {
        self.schedules.get(&id).map(|s| s.terms.as_slice())
    }

    // Compare economic revisions independently of receipt times and unrelated ISS fields.
    pub(crate) fn payment_digest(&self, id: InstrumentId) -> Option<&str> {
        self.schedules.get(&id).map(|s| s.payments_sha256.as_str())
    }

    pub(crate) fn amortization_identity(&self, id: InstrumentId) -> Option<(Decimal, Date)> {
        self.schedules.get(&id).map(|s| (s.initial, s.maturity))
    }
}

impl MoexIssClient {
    /// Retrieve the full ISS payment schedule and verify the settlement transition.
    ///
    /// # Errors
    /// Returns an error if the listing is unknown, the request fails or the transition is invalid.
    pub async fn bond_amortization(
        &self,
        board: IssBondBoard,
        id: InstrumentId,
    ) -> anyhow::Result<IssBondBoard> {
        let isin = &board.listing(id)?.isin;
        let url = Url::parse(&format!(
            "{BASE}securities/{isin}/bondization.json?iss.meta=off&limit=unlimited"
        ))?;
        let response = self.get_page(&url).await?;
        anyhow::ensure!(
            response.status.as_u16() == 200,
            "incomplete ISS amortization response"
        );
        board.with_amortization(
            id,
            &response.body,
            get_atomic_clock_realtime().get_time_ns(),
        )
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    #[rstest::rstest]
    fn principal_transition_requires_complete_ordered_rub_payments() {
        let board = json!({"securities":{
            "columns":["SECID","BOARDID","ISIN","SECTYPE","LOTSIZE","MINSTEP","STATUS","FACEVALUE","FACEUNIT","ACCRUEDINT","SETTLEDATE","CURRENCYID"],
            "data":[["RU000A105RF6","TQCB","RU000A105RF6","8",1,0.01,"A",600,"SUR",0,"1970-01-04","SUR"]]
        }});
        let at = UnixNanos::from(100_000_000_000_000_u64);
        let source =
            IssBondBoard::from_response(&serde_json::to_vec(&board).unwrap(), at, "TQCB").unwrap();
        let id = source.listings()[0].id;
        let payment = |day: &str, pct: u64| {
            json!([
                "RU000A105RF6",
                "example",
                10000,
                day,
                600,
                1000,
                "RUB",
                pct,
                pct * 10,
                pct * 10,
                "amortization",
                "RU000A105RF6",
                "TQCB"
            ])
        };
        let previous = payment("1970-01-01", 40);
        let current = payment("1970-01-04", 10);
        let final_payment = payment("1970-02-04", 50);
        let attach = |rows: Value| {
            let response = json!({"amortizations":{
                "columns":["isin","name","issuevalue","amortdate","facevalue","initialfacevalue","faceunit","valueprc","value","value_rub","data_source","secid","primary_boardid"],
                "data":rows
            }});
            source
                .clone()
                .with_amortization(id, &serde_json::to_vec(&response).unwrap(), at)
        };
        let rows = json!([previous, current, final_payment]);
        let verified = attach(rows.clone()).unwrap();
        let mut renamed = rows.clone();
        renamed[1][1] = json!("renamed");
        let same = attach(renamed).unwrap();
        assert_eq!(verified.payment_digest(id), same.payment_digest(id));
        let revised = attach(json!([
            previous,
            current,
            payment("1970-01-20", 20),
            payment("1970-02-04", 30),
        ]))
        .unwrap();
        assert_ne!(verified.payment_digest(id), revised.payment_digest(id));
        let terms = verified.amortization_terms(id).unwrap();
        let boundary = midnight("1970-01-04".parse().unwrap()).unwrap();
        assert_eq!(terms[0].effective_to, Some(boundary));
        assert_eq!(terms[1].effective_from, boundary);
        assert_eq!(terms[1].supersedes.as_ref(), Some(&terms[0].id));
        assert!(terms[1].is_bond_principal_reduction_from(&terms[0], boundary));
        let book = TermsBook::new(terms.to_vec()).unwrap();
        assert_eq!(book.resolve(id, at, at).unwrap(), &terms[0]);
        assert_eq!(book.resolve(id, boundary, at).unwrap(), &terms[1]);
        assert!(
            book.resolve(id, boundary, (at.as_u64() - 1).into())
                .is_err()
        );
        assert!(
            book.resolve(id, terms[1].effective_to.unwrap(), at)
                .is_err()
        );

        for malformed in [
            json!([current, final_payment]),
            json!([previous, current]),
            json!([previous, current, current, final_payment]),
            json!([previous, final_payment, current]),
        ] {
            assert!(attach(malformed).is_err());
        }

        for (i, v) in [
            (0, json!("RU000A105RF7")),
            (3, json!("1970-01-03")),
            (4, json!(601)),
            (5, json!(999)),
            (6, json!("USD")),
            (7, json!(9)),
            (8, json!(101)),
            (9, json!(101)),
            (10, json!("coupon")),
            (11, json!("OTHER")),
            (12, json!("TQOB")),
        ] {
            let mut bad = rows.clone();
            bad[1][i] = v;
            assert!(attach(bad).is_err());
        }
    }
}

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
use crate::common::segment;

#[derive(Deserialize)]
struct Response {
    amortizations: Table,
}

#[derive(Clone, Debug)]
pub(super) struct Schedule {
    initial: Decimal,
    repayments: Vec<(Date, Decimal)>,
    trailing_dates: Option<(Date, Date)>,
    payments_sha256: String,
    terms: Vec<DatedTerms>,
}

// A future repayment does not establish a cash amount at today's index.
// Retain only the evidence needed to exclude payments through settlement.
#[derive(Clone, Debug)]
pub(super) struct IndexedSchedule {
    initial: Decimal,
    maturity: Date,
    received: UnixNanos,
    payments_sha256: String,
}

fn indexed_schedule(
    listing: &BondListing,
    table: &Table,
    initial: Decimal,
    received: UnixNanos,
) -> anyhow::Result<IndexedSchedule> {
    let (ticker, board) = listing
        .id
        .symbol
        .as_str()
        .rsplit_once('-')
        .context("missing board")?;
    let mut previous = listing.settlement;
    let mut remaining = initial;
    let mut payments = Vec::new();

    for row in &table.data {
        anyhow::ensure!(
            row.len() == table.columns.len()
                && row[0] == listing.isin
                && row[6] == "RUB"
                && row[11] == ticker
                && row[12] == board
                && exact_number(&row[4])? == listing.nominal
                && exact_number(&row[5])? == initial,
            "invalid indexed repayment identity"
        );
        let date = row[3]
            .as_str()
            .context("missing indexed repayment date")?
            .parse::<Date>()?;
        let amount = exact_number(&row[8])?;
        let percent = exact_number(&row[7])?;
        anyhow::ensure!(
            date > previous
                && row[3] == date.to_string()
                && amount > Decimal::ZERO
                && amount.scale() <= 9
                && amount <= Decimal::from(1_000_000_000_000_u64)
                && exact_number(&row[9])? == amount
                && percent > Decimal::ZERO
                && percent.scale() <= 6
                && percent <= Decimal::from(1_000_000_u64)
                && matches_percentage(initial, amount, percent),
            "unverified indexed payment through settlement"
        );

        if row[10] == "maturity" {
            anyhow::ensure!(
                table.data.len() == 1 && amount == listing.nominal,
                "invalid indexed maturity"
            );
            // The projected maturity amount moves with the index.
            remaining = Decimal::ZERO;
        } else {
            anyhow::ensure!(
                row[10] == "amortization" && table.data.len() > 1 && amount <= remaining,
                "invalid indexed installment"
            );
            remaining -= amount;
            payments.push((date.to_string(), amount.normalize().to_string()));
        }
        previous = date;
    }
    anyhow::ensure!(remaining.is_zero(), "incomplete indexed repayment schedule");
    Ok(IndexedSchedule {
        initial,
        maturity: previous,
        received,
        payments_sha256: digest(&serde_json::to_vec(&(
            initial.normalize().to_string(),
            previous.to_string(),
            payments,
        ))?),
    })
}

// ISS can publish the percentage to two decimal places even when the
// RUB payment is exact to the kopeck. Compare by cross multiplication.
// Either adjacent hundredth is valid at an exact midpoint.
fn matches_percentage(mut initial: Decimal, mut amount: Decimal, mut percent: Decimal) -> bool {
    let rounded = initial.normalize().scale() <= 2
        && amount.normalize().scale() <= 2
        && percent.normalize().scale() <= 2;
    // The validated bounds give at most 10^21 nanorubles and 10^12
    // millionths of a percent. Their product fits in i128.
    initial.rescale(9);
    amount.rescale(9);
    percent.rescale(6);
    let stated = initial.mantissa() * percent.mantissa();
    let paid = amount.mantissa() * 100_000_000;
    stated == paid || (rounded && (stated - paid).abs() <= initial.mantissa() * 5_000)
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
        let schedule = self.indexed_schedules.get(&id);
        let received = schedule.map_or(self.received_at(), |entry| entry.received);
        let boundary = midnight(row.settlement)?;
        let end = midnight(row.settlement.tomorrow()?)?;
        anyhow::ensure!(received < end, "expired indexed settlement date");
        let hash = if let Some(entry) = schedule {
            digest(&serde_json::to_vec(&(
                self.source_sha256(),
                self.received_at(),
                received,
                &entry.payments_sha256,
            ))?)
        } else {
            digest(&serde_json::to_vec(&(self.source_sha256(), received))?)
        };
        let mut terms = Vec::new();
        if received < boundary {
            terms.push(row.publication(&hash, received, row.nominal, received, Some(boundary)));
        }
        terms.push(row.publication(&hash, received, nominal, received.max(boundary), Some(end)));
        TermsBook::new(terms.clone())?;
        Ok(terms)
    }

    /// Attach a complete RUB amortization schedule from an authenticated ISS response.
    /// Verify outstanding principal through settlement and any partial repayment due that day.
    /// Indexed bonds require all payments strictly after settlement and retain
    /// only bounded indexation terms, never a projected cash entitlement.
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
            !self.indexed_schedules.contains_key(&id)
                && !self.schedules.contains_key(&id)
                && bytes.len() <= MAX_PAGE_BYTES
                && received >= self.received_at()
                && today == date(self.received_at())?
                && today <= row.settlement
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

        if row.indexed == Some(true) {
            let schedule = indexed_schedule(row, &table, initial, received)?;
            self.indexed_schedules.insert(id, schedule);
            self.indexed_terms(id)?;
            return Ok(self);
        }
        let (ticker, board) = id
            .symbol
            .as_str()
            .rsplit_once('-')
            .context("missing board")?;
        let mut payments = Vec::with_capacity(table.data.len());
        let mut repayments = Vec::new();
        let mut trailing_dates = None;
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
                    && amount <= outstanding,
                "inconsistent ISS amortization schedule"
            );

            if amount.is_zero() {
                // An unspecified future installment limits coverage just like
                // a payment. Never infer a zero cash flow through that date.
                anyhow::ensure!(
                    day > row.settlement && percent.is_zero() && r[9].is_null(),
                    "unresolved ISS repayment at or before settlement or invalid placeholder"
                );

                if outstanding.is_zero() {
                    let dates = trailing_dates.get_or_insert((day, day));
                    dates.1 = day;
                }
            } else {
                anyhow::ensure!(
                    amount > Decimal::ZERO
                        && percent > Decimal::ZERO
                        && percent <= Decimal::ONE_HUNDRED
                        && exact_number(&r[9])? == amount
                        && matches_percentage(initial, amount, percent),
                    "inconsistent ISS amortization schedule"
                );
                repayments.push((day, amount));
            }
            payments.push((day.to_string(), amount.normalize().to_string()));
            prior = Some(day);
            if today < day && day < row.settlement {
                // Some boards already quote the remaining face before the
                // scheduled date. Require explicit settlement evidence. The
                // first payment at or after settlement checks the net balance.
                anyhow::ensure!(
                    row.indexed == Some(false) && row.settlement_nominal == Some(row.nominal),
                    "unverified principal before settlement"
                );
            } else if day > today && next.is_none() {
                if after.is_none() {
                    anyhow::ensure!(
                        outstanding == row.nominal,
                        "unverified principal before settlement"
                    );
                }

                if day == row.settlement {
                    anyhow::ensure!(amount < outstanding, "final repayment at settlement");
                    after = Some(outstanding - amount);
                } else {
                    next = Some(midnight(day)?);
                }
            }
            outstanding -= amount;
        }
        anyhow::ensure!(
            repayments.len() >= 2 && outstanding.is_zero() && next.is_some(),
            "incomplete ISS principal schedule"
        );
        let hash = digest(&serde_json::to_vec(&(
            self.source_sha256(),
            self.received_at(),
            digest(bytes),
            received,
        ))?);
        let settlement_nominal = after.unwrap_or(row.nominal);
        anyhow::ensure!(
            row.settlement_nominal
                .is_none_or(|value| value == settlement_nominal),
            "ISS settlement principal conflicts with amortization"
        );
        let terms = if let Some(after) = after {
            let boundary = midnight(row.settlement)?;
            let previous = row.publication(&hash, received, row.nominal, received, Some(boundary));
            let mut successor = row.publication(&hash, received, after, boundary, next);
            successor.supersedes = Some(previous.id.clone());
            vec![previous, successor]
        } else {
            vec![row.publication(&hash, received, row.nominal, received, next)]
        };
        TermsBook::new(terms.clone())?;
        self.schedules.insert(
            id,
            Schedule {
                initial,
                repayments,
                trailing_dates,
                payments_sha256: digest(&serde_json::to_vec(&payments)?),
                terms,
            },
        );
        Ok(self)
    }

    /// One interval through settlement, or two if principal changes at settlement.
    /// Both forms expire at the next payment after settlement.
    #[must_use]
    pub fn amortization_terms(&self, id: InstrumentId) -> Option<&[DatedTerms]> {
        self.schedules.get(&id).map(|s| s.terms.as_slice())
    }

    // Compare economic revisions independently of receipt times and unrelated ISS fields.
    pub(crate) fn payment_digest(&self, id: InstrumentId) -> Option<&str> {
        self.schedules.get(&id).map(|s| s.payments_sha256.as_str())
    }

    pub(crate) fn indexed_schedule(
        &self,
        id: InstrumentId,
    ) -> Option<(Decimal, Date, UnixNanos, &str)> {
        let entry = self.indexed_schedules.get(&id)?;
        Some((
            entry.initial,
            entry.maturity,
            entry.received,
            &entry.payments_sha256,
        ))
    }

    pub(crate) fn amortization_identity(
        &self,
        id: InstrumentId,
    ) -> Option<(Decimal, Date, Decimal)> {
        let schedule = self.schedules.get(&id)?;
        let &(maturity, amount) = schedule.repayments.last()?;
        Some((schedule.initial, maturity, amount))
    }

    // Some projected schedules retain empty dates up to contractual maturity
    // after the last positive installment. They are never additional payments.
    pub(crate) fn trailing_dates(&self, id: InstrumentId) -> Option<(Date, Date)> {
        self.schedules.get(&id)?.trailing_dates
    }

    // A trade timestamp alone cannot resolve the principal on a repayment
    // date. Do not select either side of the transition without evidence.
    pub(crate) fn historical_principal(
        &self,
        id: InstrumentId,
        trade_seconds: u64,
    ) -> anyhow::Result<Decimal> {
        let date = Timestamp::from_second(i64::try_from(trade_seconds)?)?
            .to_zoned(TimeZone::get("Europe/Moscow")?)
            .date();
        let schedule = self
            .schedules
            .get(&id)
            .context("missing historical repayments")?;
        anyhow::ensure!(
            trade_seconds <= self.received_at().as_u64() / 1_000_000_000,
            "execution postdates principal evidence"
        );
        let mut face = schedule.initial;

        for &(payment, amount) in &schedule.repayments {
            anyhow::ensure!(payment != date, "ambiguous principal on repayment date");

            if payment > date {
                break;
            }
            face = face
                .checked_sub(amount)
                .context("historical principal overflow")?;
        }
        anyhow::ensure!(face > Decimal::ZERO, "execution after final repayment");
        Ok(face)
    }

    pub(crate) fn repayments(&self, id: InstrumentId) -> anyhow::Result<&[(Date, Decimal)]> {
        self.schedules
            .get(&id)
            .map(|s| s.repayments.as_slice())
            .context("missing verified ISS repayments")
    }
}

// ISS indexes bondization by SECID. In particular, OFZ tickers differ
// from their ISINs, which can return a successful but empty response.
fn amortization_url(listing: &BondListing) -> anyhow::Result<Url> {
    let (ticker, _) = listing
        .id
        .symbol
        .as_str()
        .rsplit_once('-')
        .context("missing board")?;
    segment(ticker)?;
    Ok(Url::parse(&format!(
        "{BASE}securities/{ticker}/bondization.json?iss.meta=off&limit=unlimited"
    ))?)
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
        let url = amortization_url(board.listing(id)?)?;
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
    #[case("SU46012RMFS9", "RU0002868001", "TQOB")]
    #[case("SU46020RMFS2", "RU000A0GN9A7", "TQOB")]
    #[case("RU000A105RF6", "RU000A105RF6", "TQCB")]
    fn schedule_request_uses_exchange_security_code(
        #[case] ticker: &str,
        #[case] isin: &str,
        #[case] board: &str,
    ) {
        let response = json!({"securities":{
            "columns":["SECID","BOARDID","ISIN","SECTYPE","LOTSIZE","MINSTEP","STATUS","FACEVALUE","FACEUNIT","ACCRUEDINT","SETTLEDATE","CURRENCYID"],
            "data":[[ticker,board,isin,"3",1,0.001,"A",1000,"SUR",0,"1970-01-04","SUR"]]
        }});
        let source = IssBondBoard::from_response(
            &serde_json::to_vec(&response).unwrap(),
            UnixNanos::from(100_000_000_000_000_u64),
            board,
        )
        .unwrap();
        let listing = &source.listings()[0];
        let url = amortization_url(listing).unwrap();
        assert_eq!(
            url.path(),
            format!("/iss/securities/{ticker}/bondization.json")
        );
        assert_eq!(url.query(), Some("iss.meta=off&limit=unlimited"));
        assert_eq!(listing.isin, isin);
    }

    #[rstest::rstest]
    #[case("6.65", "0.66", true)]
    #[case("6.65", "0.67", true)]
    #[case("6.65", "0.665", true)]
    #[case("6.65", "0.664", false)]
    #[case("6.65", "0.68", false)]
    #[case("6.651", "0.67", false)]
    #[case("6.651", "0.6651", true)]
    fn repayment_percentage_precision(
        #[case] amount: Decimal,
        #[case] percent: Decimal,
        #[case] expected: bool,
    ) {
        assert_eq!(
            matches_percentage(Decimal::from(1000), amount, percent),
            expected
        );
    }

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
        // Midnight in Moscow follows the first payment day.
        assert!(verified.historical_principal(id, 75_599).is_err());
        assert_eq!(
            verified.historical_principal(id, 75_600).unwrap(),
            Decimal::from(600)
        );
        assert!(verified.historical_principal(id, 100_001).is_err());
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

        let mut unknown = payment("1970-01-20", 0);
        unknown[9] = Value::Null;
        let pending = json!([previous, current, unknown, final_payment]);
        let limited = attach(pending.clone()).unwrap();
        assert_ne!(limited.payment_digest(id), verified.payment_digest(id));
        assert_eq!(
            limited.amortization_terms(id).unwrap()[1].effective_to,
            Some(midnight("1970-01-20".parse().unwrap()).unwrap())
        );

        for (index, value) in [
            (3, json!("1970-02-05")),
            (7, json!(1)),
            (8, json!(1)),
            (9, json!(1)),
        ] {
            let mut bad = pending.clone();
            bad[2][index] = value;
            assert!(attach(bad).is_err());
        }
        let mut due = unknown.clone();
        due[3] = json!("1970-01-04");
        assert!(attach(json!([previous, due, payment("1970-02-04", 60)])).is_err());
        assert!(
            attach(json!([
                previous,
                current,
                final_payment,
                payment("1970-03-04", 0)
            ]))
            .is_err()
        );

        let mut tail = payment("1970-03-04", 0);
        tail[9] = Value::Null;
        let projected = attach(json!([previous, current, final_payment, tail])).unwrap();
        let end = "1970-03-04".parse::<Date>().unwrap();
        assert_eq!(projected.trailing_dates(id), Some((end, end)));
        assert_eq!(
            projected.repayments(id).unwrap(),
            verified.repayments(id).unwrap()
        );
        assert_ne!(projected.payment_digest(id), verified.payment_digest(id));
        assert_eq!(
            projected.amortization_terms(id).unwrap()[1].effective_to,
            terms[1].effective_to
        );
        assert!(
            attach(json!([
                previous,
                current,
                final_payment,
                tail,
                payment("1970-04-04", 1)
            ]))
            .is_err()
        );

        let later = |date: &str, face: u64, payments: Value| {
            let mut board = board.clone();
            board["securities"]["data"][0][7] = json!(face);
            board["securities"]["data"][0][10] = json!(date);
            let mut data = payments;
            for r in data.as_array_mut().unwrap() {
                r[4] = json!(face);
            }
            let response = json!({"amortizations":{
                "columns":["isin","name","issuevalue","amortdate","facevalue","initialfacevalue","faceunit","valueprc","value","value_rub","data_source","secid","primary_boardid"],
                "data":data
            }});
            IssBondBoard::from_response(&serde_json::to_vec(&board).unwrap(), boundary, "TQCB")?
                .with_amortization(id, &serde_json::to_vec(&response).unwrap(), boundary)
        };

        for date in ["1970-01-04", "1970-01-05"] {
            let updated = later(date, 500, rows.clone()).unwrap();
            assert_eq!(updated.payment_digest(id), verified.payment_digest(id));
            let active = updated.amortization_terms(id).unwrap();
            assert_eq!(active.len(), 1);
            let active = &active[0];
            assert_eq!(active.effective_from, boundary);
            assert_eq!(active.effective_to, terms[1].effective_to);
            assert_eq!(active.money, terms[1].money);
            assert!(active.supersedes.is_none());
            let book = TermsBook::new(vec![active.clone()]).unwrap();
            let expiry = active.effective_to.unwrap();
            assert!(book.resolve(id, expiry, boundary).is_err());
            assert!(book.resolve(id, boundary, at).is_err());
        }
        assert!(later("1970-01-05", 600, rows.clone()).is_err());
        assert!(later("1970-02-04", 500, rows.clone()).is_err());
        assert!(later("1970-01-05", 1000, json!([payment("1970-02-04", 100)])).is_err());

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

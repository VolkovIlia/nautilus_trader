//! Reconcile one day's broker accrual with the independently denominated bond reference.

mod sandbox;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Display,
    sync::Arc,
};

use anyhow::Context;
use jiff::{Timestamp, civil::Date, tz::TimeZone};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{InstrumentClose, QuoteTick, order::BookOrder},
    enums::{BookType, InstrumentCloseType, OrderSide},
    financial::{
        BondConsideration, DatedTerms, ExactMoney, PublishedBondQuote, QuantityUnit,
        QuoteConvention, TermsBook,
    },
    identifiers::InstrumentId,
    instruments::{Bond, Instrument, InstrumentAny, bond::BondOrderEconomics},
    orderbook::OrderBook,
    types::{Currency, Price, Quantity},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    InstrumentFamily, InstrumentManifest, TBankInstrumentUniverse, VerifiedInstrument,
    ticker_and_board,
};
use crate::{
    live_instruments,
    moex::{BondListing, IssBondBoard},
    tbank::{Environment, Quotation, TBankClient, evidence_digest},
};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum RubPrincipal {
    Unchanged,
    Indexed,
    IndexedSchedule { payments_sha256: String },
    Amortization { payments_sha256: String },
}

impl RubPrincipal {
    fn from_board(board: &IssBondBoard, listing: &BondListing) -> Self {
        if let Some(hash) = board.payment_digest(listing.id) {
            Self::Amortization {
                payments_sha256: hash.to_owned(),
            }
        } else if let Some((_, _, _, hash)) = board.indexed_schedule(listing.id) {
            Self::IndexedSchedule {
                payments_sha256: hash.to_owned(),
            }
        } else if listing.indexed == Some(true) {
            Self::Indexed
        } else {
            Self::Unchanged
        }
    }
}

/// Retain the broker responses together. Authenticate archived inputs before replay.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BondAccrualSnapshot {
    environment: Environment,
    uid: String,
    started_at: UnixNanos,
    reference_at: UnixNanos,
    available_at: UnixNanos,
    reference: Value,
    calendar: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    redemption: Option<Value>,
}

/// Read-only RUB accrual observations. The undated broker reference cannot
/// identify a settlement day or authorize a trading route.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BondAccrualComparison {
    pub instrument_id: InstrumentId,
    pub uid: String,
    pub lot: u64,
    pub tick: Decimal,
    pub settlement: Date,
    pub reference_rub: Decimal,
    pub calendar_rub: Decimal,
    pub iss_rub: Decimal,
    pub available_at: UnixNanos,
}

/// Settlement screening results for a requested ISS bond selection.
/// Only the provider is filtered. The board retains the original ISS evidence.
#[derive(Debug)]
pub struct BondBoardScreen {
    /// Verified listings, or none when every requested bond conflicts.
    pub provider: Option<TBankInstrumentUniverse>,
    /// Original board including any schedules loaded during the check.
    pub board: IssBondBoard,
    /// Per-instrument nominal or accrued interest discrepancies.
    pub rejected: BTreeMap<InstrumentId, String>,
}

pub(super) struct BoardAssessment {
    board: IssBondBoard,
    rejected: BTreeMap<InstrumentId, String>,
}

impl BoardAssessment {
    fn require_all(
        self,
        mut provider: TBankInstrumentUniverse,
    ) -> anyhow::Result<(TBankInstrumentUniverse, IssBondBoard)> {
        anyhow::ensure!(
            self.rejected.is_empty(),
            "{}",
            self.rejected.into_values().collect::<Vec<_>>().join("; ")
        );
        provider.publish_principals(&self.board)?;
        Ok((provider, self.board))
    }

    fn screen(self, provider: TBankInstrumentUniverse) -> anyhow::Result<BondBoardScreen> {
        let ids: Vec<_> = provider
            .mappings()
            .map(|m| m.instrument)
            .filter(|id| !self.rejected.contains_key(id))
            .collect();
        let provider = if ids.is_empty() {
            None
        } else {
            let mut selected = if self.rejected.is_empty() {
                provider
            } else {
                TBankInstrumentUniverse::from_catalogs(&[(&provider, Some(&ids))])?
            };
            selected.publish_principals(&self.board)?;
            Some(selected)
        };
        Ok(BondBoardScreen {
            provider,
            board: self.board,
            rejected: self.rejected,
        })
    }
}

#[derive(Debug)]
struct NominalConflict {
    id: InstrumentId,
    settlement: Date,
    expected: Decimal,
    broker: Decimal,
    currency: Currency,
}

impl Display for NominalConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "broker terms conflict with ISS bond {} for settlement {}: expected nominal {} {}, broker nominal {} {}",
            self.id,
            self.settlement,
            self.expected.normalize(),
            self.currency,
            self.broker.normalize(),
            self.currency
        )
    }
}

impl std::error::Error for NominalConflict {}

#[derive(Debug)]
struct AccrualConflict {
    id: InstrumentId,
    settlement: Date,
    broker: Decimal,
    iss: Decimal,
    currency: Currency,
    fx: Option<(Currency, Decimal)>,
}

impl Display for AccrualConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "broker accrual conflicts with ISS bond {} on {}: broker {} {}, ISS {} {}",
            self.id,
            self.settlement,
            self.broker.normalize(),
            self.currency,
            self.iss.normalize(),
            self.currency,
        )?;

        if let Some((nominal, rate)) = self.fx {
            write!(f, " at {} {}/{nominal}", rate.normalize(), self.currency)?;
        }
        Ok(())
    }
}

impl std::error::Error for AccrualConflict {}

#[derive(Clone, Copy)]
struct BoardCalendars<T> {
    accrual: Option<T>,
    redemption: Option<T>,
}

impl BoardCalendars<Value> {
    fn as_ref(&self) -> BoardCalendars<&Value> {
        BoardCalendars {
            accrual: self.accrual.as_ref(),
            redemption: self.redemption.as_ref(),
        }
    }
}

fn broker_date(value: &Value) -> anyhow::Result<Date> {
    let date = value
        .as_str()
        .and_then(|s| s.strip_suffix("T00:00:00Z"))
        .context("missing broker payment date")?
        .parse::<Date>()?;
    anyhow::ensure!(
        *value == format!("{date}T00:00:00Z"),
        "invalid broker payment date"
    );
    Ok(date)
}

fn payment_date(source: &Value, maturity: Date) -> anyhow::Result<Date> {
    let date = broker_date(&source["maturityDate"])?;
    anyhow::ensure!(
        date >= maturity,
        "broker principal schedule identity mismatch"
    );
    Ok(date)
}

fn verify_payment(
    uid: &str,
    date: Date,
    amount: Decimal,
    event: &Value,
    last: bool,
) -> anyhow::Result<Date> {
    let operation = event["operationType"].as_str();
    let expected = if last {
        matches!(operation, Some("OM" | "CM"))
    } else {
        matches!(operation, Some("OA" | "CA"))
    };
    anyhow::ensure!(
        expected
            && event["instrumentId"] == uid
            && event["eventType"] == "EVENT_TYPE_MTY"
            && event["execution"] == "E"
            && event["defaultDate"].is_null()
            && event["realPayDate"].is_null()
            && event["eventDate"] == format!("{date}T00:00:00Z")
            && live_instruments::money(&event["payOneBond"], Currency::RUB())? == amount,
        "broker redemption event conflicts with ISS schedule"
    );
    let payment = broker_date(&event["payDate"])?;
    anyhow::ensure!(payment >= date, "broker payment predates principal event");
    Ok(payment)
}

// A reference may use the event day even when cash is scheduled later.
// Bound both the event query and archived evidence to the same window.
fn repayment_window_end(payment: Date) -> anyhow::Result<Date> {
    Ok(payment.checked_add(jiff::Span::new().days(31))?)
}

// GetBondEvents can return the same schedule in either direction.
// Canonicalize only fresh responses, then verify every archived row in order.
fn order_repayments(response: &mut Value) {
    if let Some(events) = response.get_mut("events").and_then(Value::as_array_mut) {
        // Broker event numbers identify revisions and can be nonchronological.
        events.sort_unstable_by(|a, b| a["eventDate"].as_str().cmp(&b["eventDate"].as_str()));
    }
}

fn check_repayments(
    uid: &str,
    repayments: &[(Date, Decimal)],
    trailing_dates: Option<(Date, Date)>,
    payment: Date,
    response: Option<&Value>,
) -> anyhow::Result<()> {
    let events = response
        .and_then(|r| r["events"].as_array())
        .context("missing repayment events")?;
    anyhow::ensure!(
        repayments.len() >= 2 && events.len() == repayments.len(),
        "incomplete broker repayment schedule"
    );
    let end = repayment_window_end(payment)?;
    let mut previous = None;
    let mut numbers = HashSet::new();

    for (index, (&(date, amount), event)) in repayments.iter().zip(events).enumerate() {
        let last = index + 1 == repayments.len();
        let pay_date = verify_payment(uid, date, amount, event, last)?;
        let number = event["eventNumber"]
            .as_u64()
            .context("missing repayment number")?;
        anyhow::ensure!(
            number > 0
                && numbers.insert(number)
                && pay_date <= end
                && previous.is_none_or(|prior| prior < date)
                && (!last
                    || match trailing_dates {
                        Some((first, end)) => payment == end && pay_date < first,
                        None => payment == date || payment == pay_date,
                    }),
            "inconsistent broker repayment dates"
        );
        previous = Some(pay_date);
    }
    Ok(())
}

fn check_redemption(
    uid: &str,
    maturity: Date,
    payment: Date,
    amount: Decimal,
    response: Option<&Value>,
) -> anyhow::Result<()> {
    if payment == maturity {
        anyhow::ensure!(response.is_none(), "unexpected redemption evidence");
        return Ok(());
    }

    let events = response
        .and_then(|r| r["events"].as_array())
        .context("missing redemption evidence")?;
    let [event] = events.as_slice() else {
        anyhow::bail!("expected a single redemption event");
    };
    anyhow::ensure!(
        payment > maturity && verify_payment(uid, maturity, amount, event, true)? == payment,
        "broker redemption event conflicts with ISS schedule"
    );
    Ok(())
}

struct ReconciledBond {
    bond: Bond,
    book: Arc<TermsBook>,
    quote: PublishedBondQuote,
}

fn matches_currency(value: &Value, currency: Currency) -> bool {
    value.get("currency").is_none_or(|tag| {
        tag.as_str()
            .is_some_and(|code| code.eq_ignore_ascii_case(currency.code.as_str()))
    })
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

pub(super) fn blank_zero(value: &Value) -> bool {
    value["currency"] == "" && value["units"] == "0" && value["nano"] == 0
}

fn needs_zero_calendar(listing: &BondListing, source: &Value) -> bool {
    listing.nominal_currency != listing.currency && blank_zero(&source["aciValue"])
}

fn accrual_day(
    calendar: &Value,
    date: Date,
    nominal_currency: Currency,
    nominal: Decimal,
) -> anyhow::Result<&Value> {
    let rows = calendar["accruedInterests"]
        .as_array()
        .context("missing accrual calendar")?;
    let [row] = rows.as_slice() else {
        anyhow::bail!("expected a single accrual day");
    };
    anyhow::ensure!(
        row["date"] == format!("{date}T00:00:00Z")
            && matches_currency(&row["nominal"], nominal_currency)
            && explicit_amount(&row["nominal"])? == nominal,
        "accrual date or nominal mismatch"
    );
    Ok(row)
}

fn check_accrual_value(
    row: &Value,
    reference: &Value,
    nominal_currency: Currency,
    settlement_currency: Currency,
    accrued_per_bond: Decimal,
    verified_board: bool,
) -> anyhow::Result<()> {
    let value = &row["value"];
    let calendar = explicit_amount(value)?;
    // Some calendars quote nominal currency. Accept that interpretation only
    // after independently confirming the exact converted amount with ISS.
    let in_nominal = verified_board
        && nominal_currency != settlement_currency
        && matches_currency(value, nominal_currency)
        && calendar == explicit_amount(reference)?;
    anyhow::ensure!(
        in_nominal
            || (matches_currency(value, settlement_currency) && calendar == accrued_per_bond),
        "calendar and converted bond accrual disagree"
    );
    Ok(())
}

fn check_publication_calendar(
    listing: &BondListing,
    source: &Value,
    calendar: &Value,
) -> anyhow::Result<()> {
    let nominal = if listing.indexed == Some(true) {
        listing
            .settlement_nominal
            .context("missing indexed settlement principal")?
    } else {
        listing.nominal
    };
    let row = accrual_day(
        calendar,
        listing.settlement,
        listing.nominal_currency,
        nominal,
    )?;
    check_accrual_value(
        row,
        &source["aciValue"],
        listing.nominal_currency,
        listing.currency,
        listing.accrued,
        true,
    )
}

fn confirm_zero_calendar(listing: &BondListing, calendar: &Value) -> anyhow::Result<()> {
    let rows = calendar["accruedInterests"]
        .as_array()
        .context("missing zero accrual calendar")?;
    let [row] = rows.as_slice() else {
        anyhow::bail!("expected a single zero accrual day");
    };
    anyhow::ensure!(
        listing.accrued.is_zero()
            && row["date"] == format!("{}T00:00:00Z", listing.settlement)
            && matches_currency(&row["nominal"], listing.nominal_currency)
            && explicit_amount(&row["nominal"])? == listing.nominal
            && matches_currency(&row["value"], listing.nominal_currency)
            && row["valuePercent"].get("currency").is_none()
            && ["value", "valuePercent"]
                .iter()
                .all(|&key| row[key]["units"] == "0" && row[key]["nano"] == 0),
        "unconfirmed foreign zero accrual"
    );
    Ok(())
}

fn reference_accrual(
    reference_amount: &Value,
    nominal_currency: Currency,
    settlement_currency: Currency,
    nominal_fx: Option<Decimal>,
    iss_accrued: Option<Decimal>,
) -> anyhow::Result<ExactMoney> {
    let amount = explicit_amount(reference_amount)?;
    // Some RUB listings carry an explicit zero with an empty MoneyValue
    // currency. Require independent ISS confirmation. The settlement mark
    // must also match the dated broker calendar below.
    let confirmed_zero = nominal_currency == Currency::RUB()
        && settlement_currency == nominal_currency
        && iss_accrued == Some(Decimal::ZERO)
        && blank_zero(reference_amount)
        && amount.is_zero();
    anyhow::ensure!(
        confirmed_zero
            || amount >= Decimal::ZERO
                && live_instruments::money(reference_amount, nominal_currency)? == amount,
        "invalid nominal currency accrual"
    );
    // Quotation::decimal always has scale nine. The calendar lacks a currency
    // tag, so require exact agreement with a separately converted MoneyValue.
    let mut expected = ExactMoney {
        currency: nominal_currency,
        amount_nanos: amount.mantissa(),
    };

    if nominal_currency != settlement_currency {
        expected = expected.convert_at_rate(
            settlement_currency,
            nominal_fx.context("missing nominal FX")?,
        )?;
    }
    Ok(expected)
}

impl TBankClient {
    /// Discover a selected ISS bond portfolio and check each current listing against the broker.
    /// Foreign nominal currencies require independently dated conversion terms.
    ///
    /// # Errors
    /// Returns an error if the selection, identity, grid, nominal or accrued amount disagrees.
    pub async fn moex_board_bonds(
        &self,
        board: &IssBondBoard,
        ids: &[InstrumentId],
        terms: Vec<DatedTerms>,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        let (provider, _) = self.discover_bond_board(board.clone(), ids, terms).await?;
        Ok(provider)
    }

    /// Discover a bond selection and return the board with verified RUB repayment schedules.
    /// Use the returned board for settlement snapshots and marks. Existing schedules are
    /// verified against the broker without downloading them again.
    ///
    /// # Errors
    /// Returns an error if a required schedule is unavailable or conflicts with the listing,
    /// broker reference, settlement calendar or supplied terms.
    pub async fn discover_bond_board(
        &self,
        board: IssBondBoard,
        ids: &[InstrumentId],
        terms: Vec<DatedTerms>,
    ) -> anyhow::Result<(TBankInstrumentUniverse, IssBondBoard)> {
        let (provider, assessment) = self.assess_bond_board(board, ids, terms).await?;
        assessment.require_all(provider)
    }

    /// Screen a watchlist in one discovery window. Only nominal and accrued
    /// interest discrepancies are isolated by instrument. For required account
    /// inventory use strict discovery instead.
    ///
    /// # Errors
    /// Returns an error if the selection, identity, grid, calendar or schedule
    /// is invalid or evidence is stale or incomplete.
    pub async fn screen_bond_board(
        &self,
        board: IssBondBoard,
        ids: &[InstrumentId],
        terms: Vec<DatedTerms>,
    ) -> anyhow::Result<BondBoardScreen> {
        let (provider, assessment) = self.assess_bond_board(board, ids, terms).await?;
        assessment.screen(provider)
    }

    /// Compare a RUB bond reference with ISS and the broker calendar on the
    /// ISS settlement date. This diagnostic never publishes a provider or mark.
    ///
    /// # Errors
    /// Returns an error if identity, dates, currency, nominal or evidence are invalid.
    pub async fn compare_bond_accrual(
        &self,
        board: IssBondBoard,
        id: InstrumentId,
    ) -> anyhow::Result<BondAccrualComparison> {
        let (comparison, _) = self.read_bond_accrual(board, id, false).await?;
        Ok(comparison)
    }

    /// Also read the next calendar day after ISS settlement at the same principal.
    /// A matching amount cannot establish the date of the undated broker reference.
    ///
    /// # Errors
    /// Returns an error if either observation is invalid or the principal changes.
    pub async fn compare_bond_accrual_with_next_day(
        &self,
        board: IssBondBoard,
        id: InstrumentId,
    ) -> anyhow::Result<(BondAccrualComparison, Date, Decimal)> {
        let (comparison, next) = self.read_bond_accrual(board, id, true).await?;
        let (date, amount) = next.context("missing next accrual day")?;
        Ok((comparison, date, amount))
    }

    async fn read_bond_accrual(
        &self,
        mut board: IssBondBoard,
        id: InstrumentId,
        include_next_day: bool,
    ) -> anyhow::Result<(BondAccrualComparison, Option<(Date, Decimal)>)> {
        let clock = get_atomic_clock_realtime();
        let start = clock.get_time_ns();
        board.check_refresh_time(start)?;
        let selection = board.bond_selection(&[id], start)?;
        let rows = self.moex_listings(&selection, true).await?;
        let [(InstrumentFamily::Bond, source)] = rows.as_slice() else {
            anyhow::bail!("expected a single bond reference");
        };
        let observed = clock.get_time_ns();
        anyhow::ensure!(observed >= start, "bond discovery clock regression");
        let provider = TBankInstrumentUniverse::from_listings(&rows, observed)?;
        let uid = &provider.manifest(&id)?.mapping.uid;
        if board.needs_schedule(id, source)? {
            board = self
                .iss_client()
                .await?
                .bond_amortization(board, id)
                .await?;
        }
        let mut calendars = self.board_calendars(uid, &board, id, source).await?;
        if calendars.accrual.is_none() {
            calendars.accrual = Some(
                self.accrual_calendar(uid, board.listing(id)?.settlement)
                    .await?,
            );
        }
        let next = if include_next_day {
            let date = board.listing(id)?.settlement.tomorrow()?;
            Some(self.accrual_calendar(uid, date).await?)
        } else {
            None
        };
        let at = clock.get_time_ns();
        anyhow::ensure!(at >= observed, "bond calendar clock regression");
        let comparison =
            provider.compare_rub_accrual(&board, id, source, calendars.as_ref(), at)?;
        let following = next
            .as_ref()
            .map(|calendar| {
                let date = comparison.settlement.tomorrow()?;
                let amount = provider.rub_calendar_amount(id, at, date, calendar)?;
                anyhow::Ok((date, amount))
            })
            .transpose()?;
        Ok((comparison, following))
    }

    async fn assess_bond_board(
        &self,
        board: IssBondBoard,
        ids: &[InstrumentId],
        terms: Vec<DatedTerms>,
    ) -> anyhow::Result<(TBankInstrumentUniverse, BoardAssessment)> {
        let start = get_atomic_clock_realtime().get_time_ns();
        let selections = board.bond_selection(ids, start)?;
        let rows = self.moex_listings(&selections, true).await?;
        let at = get_atomic_clock_realtime().get_time_ns();
        anyhow::ensure!(at >= start, "bond discovery clock regression");
        let provider = TBankInstrumentUniverse::from_listings_with_bond_terms(&rows, at, terms)?;
        let board = self
            .check_board_rows(&provider, board, &selections, &rows, start)
            .await?;
        Ok((provider, board))
    }

    /// Discover a checked ISS bond selection using bounded read-only broker FX estimates.
    ///
    /// # Errors
    /// Returns an error if any reference, price estimate, board or validity window disagrees.
    pub async fn moex_board_bonds_with_broker_fx(
        &self,
        board: &IssBondBoard,
        ids: &[InstrumentId],
        account: &str,
        max_age_ns: u64,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        let (provider, _) = self
            .discover_bond_board_with_broker_fx(board.clone(), ids, account, max_age_ns)
            .await?;
        Ok(provider)
    }

    /// Return the verified board and provider under one broker FX observation budget.
    ///
    /// # Errors
    /// Returns an error if reference data, schedules, rates or the age budget fail validation.
    pub async fn discover_bond_board_with_broker_fx(
        &self,
        board: IssBondBoard,
        ids: &[InstrumentId],
        account: &str,
        max_age_ns: u64,
    ) -> anyhow::Result<(TBankInstrumentUniverse, IssBondBoard)> {
        self.assess_board_with_fx(
            board,
            ids,
            account,
            max_age_ns,
            BoardAssessment::require_all,
        )
        .await
    }

    /// Screen a watchlist with read-only FX estimates under one observation budget.
    ///
    /// # Errors
    /// Returns an error if FX evidence or the age budget is invalid or if
    /// discovery fails beyond a nominal or accrued interest discrepancy.
    pub async fn screen_bond_board_with_broker_fx(
        &self,
        board: IssBondBoard,
        ids: &[InstrumentId],
        account: &str,
        max_age_ns: u64,
    ) -> anyhow::Result<BondBoardScreen> {
        self.assess_board_with_fx(board, ids, account, max_age_ns, BoardAssessment::screen)
            .await
    }

    async fn assess_board_with_fx<T>(
        &self,
        board: IssBondBoard,
        ids: &[InstrumentId],
        account: &str,
        max_age_ns: u64,
        finish: impl FnOnce(BoardAssessment, TBankInstrumentUniverse) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let clock = get_atomic_clock_realtime();
        let start = clock.get_time_ns();
        let selections = board.bond_selection(ids, start)?;
        let (provider, assessment) = self
            .bounded_bond_fx(&selections, account, max_age_ns, Some(board))
            .await?;
        let result = finish(assessment.context("missing verified ISS board")?, provider)?;
        let end = clock.get_time_ns();
        anyhow::ensure!(
            end >= start && end.as_u64() - start.as_u64() < max_age_ns && day(start)? == day(end)?,
            "bond FX selection expired"
        );
        Ok(result)
    }

    pub(super) async fn check_board_rows(
        &self,
        provider: &TBankInstrumentUniverse,
        mut board: IssBondBoard,
        selections: &[(InstrumentFamily, InstrumentId)],
        rows: &[(InstrumentFamily, Value)],
        start: UnixNanos,
    ) -> anyhow::Result<BoardAssessment> {
        anyhow::ensure!(selections.len() == rows.len(), "incomplete bond selection");
        let mut calendars = Vec::with_capacity(rows.len());
        for ((_, id), (_, row)) in selections.iter().zip(rows) {
            if board.needs_schedule(*id, row)? {
                board = self
                    .iss_client()
                    .await?
                    .bond_amortization(board, *id)
                    .await?;
            }
            let uid = &provider.manifest(id)?.mapping.uid;
            calendars.push(self.board_calendars(uid, &board, *id, row).await?);
        }
        let at = get_atomic_clock_realtime().get_time_ns();
        anyhow::ensure!(
            at >= start
                && day(at)? == day(start)?
                && (calendars.iter().all(|c| c.accrual.is_none())
                    || at.as_u64() - start.as_u64() <= 120_000_000_000),
            "invalid board discovery chronology"
        );

        provider.assess_board_selection(board, selections, rows, &calendars, at)
    }

    async fn board_calendars(
        &self,
        uid: &str,
        board: &IssBondBoard,
        id: InstrumentId,
        source: &Value,
    ) -> anyhow::Result<BoardCalendars<Value>> {
        let listing = board.listing(id)?;
        let accrual = if board.needs_calendar(listing, source) {
            Some(self.accrual_calendar(uid, listing.settlement).await?)
        } else {
            None
        };
        let mut redemption = None;

        if let Some((_, maturity, _)) = board.amortization_identity(id) {
            let payment = payment_date(source, maturity)?;
            let full = source["amortizationFlag"] == false || board.trailing_dates(id).is_some();
            if full || payment > maturity {
                let (from, to) = if full {
                    let &(first, _) = board
                        .repayments(id)?
                        .first()
                        .context("missing first repayment")?;
                    // GetBondEvents filters by payment day. Include a later cash
                    // payment even when the reference gives the event date.
                    (first, repayment_window_end(payment)?)
                } else {
                    (maturity, payment)
                };
                let mut response = self
                    .post(
                        "InstrumentsService",
                        "GetBondEvents",
                        json!({
                            "instrumentId":uid,
                            "type":"EVENT_TYPE_MTY",
                            "from":format!("{from}T00:00:00Z"),
                            "to":format!("{to}T23:59:59Z"),
                        }),
                    )
                    .await?;

                if full {
                    order_repayments(&mut response);
                }
                redemption = Some(response);
            }
        }
        Ok(BoardCalendars {
            accrual,
            redemption,
        })
    }

    async fn accrual_calendar(&self, uid: &str, date: Date) -> anyhow::Result<Value> {
        self.post(
            "InstrumentsService",
            "GetAccruedInterests",
            json!({
                "instrumentId":uid,
                "from":format!("{date}T00:00:00Z"),
                "to":format!("{date}T23:59:59Z"),
            }),
        )
        .await
    }

    /// Request broker accrual for the ISS settlement date, checking the listing before use.
    ///
    /// # Errors
    /// Returns an error if identity, settlement terms or the broker read is invalid.
    pub async fn bond_settlement_snapshot(
        &self,
        provider: &TBankInstrumentUniverse,
        instrument: InstrumentId,
        board: &IssBondBoard,
    ) -> anyhow::Result<BondAccrualSnapshot> {
        self.capture_accrual(provider, instrument, Some(board))
            .await
    }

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
        self.capture_accrual(provider, instrument, None).await
    }

    async fn capture_accrual(
        &self,
        provider: &TBankInstrumentUniverse,
        instrument: InstrumentId,
        board: Option<&IssBondBoard>,
    ) -> anyhow::Result<BondAccrualSnapshot> {
        provider.check_fx_environment(self)?;
        let manifest = provider.manifest(&instrument)?;
        anyhow::ensure!(manifest.family == InstrumentFamily::Bond, "bond required");
        let clock = get_atomic_clock_realtime();
        let started_at = clock.get_time_ns();
        if let Some(board) = board {
            board.check_date(instrument, started_at)?;
        }
        let book = provider.current_book();
        let verified = self.verify_instrument(manifest, &book).await?;
        provider.check_listing(&verified)?;
        let source = &verified.source["instrument"];
        let uid = manifest.mapping.uid.clone();
        let (calendar, redemption) = if let Some(board) = board {
            let calendars = self
                .board_calendars(&uid, board, instrument, source)
                .await?;
            provider.check_board_bond(
                board,
                instrument,
                source,
                verified.observed_at,
                &book,
                calendars.as_ref(),
            )?;
            let calendar = match calendars.accrual {
                Some(calendar) => calendar,
                None => {
                    self.accrual_calendar(&uid, board.listing(instrument)?.settlement)
                        .await?
                }
            };
            (calendar, calendars.redemption)
        } else {
            (
                self.accrual_calendar(&uid, day(verified.observed_at)?)
                    .await?,
                None,
            )
        };
        provider.retain_live_details([&verified])?;
        Ok(BondAccrualSnapshot {
            environment: self.environment(),
            uid,
            started_at,
            reference_at: verified.observed_at,
            available_at: clock.get_time_ns(),
            reference: verified.source,
            calendar,
            redemption,
        })
    }
}

impl IssBondBoard {
    fn needs_schedule(&self, id: InstrumentId, source: &Value) -> anyhow::Result<bool> {
        let listing = self.listing(id)?;
        if listing.currency != Currency::RUB() || listing.nominal_currency != listing.currency {
            return Ok(false);
        }
        let amortizing = match source.get("amortizationFlag") {
            Some(Value::Bool(flag)) => *flag,
            None => false,
            _ => anyhow::bail!("invalid amortization flag for {id}"),
        };

        let mut reduced = false;

        if !amortizing && listing.indexed == Some(false) && !source["initialNominal"].is_null() {
            let initial = live_instruments::money(&source["initialNominal"], listing.currency)?;
            reduced = initial > listing.nominal;
            anyhow::ensure!(
                initial == listing.nominal
                    || (reduced
                        && source["amortizationFlag"] == false
                        && source["indexedNominalFlag"] == false),
                "broker principal schedule identity mismatch for {id}"
            );
        }

        if listing.indexed == Some(true) {
            return Ok(amortizing && self.indexed_schedule(id).is_none());
        }
        Ok((amortizing || reduced) && self.amortization_terms(id).is_none())
    }

    fn needs_calendar(&self, listing: &BondListing, source: &Value) -> bool {
        self.amortization_terms(listing.id).is_some() || needs_zero_calendar(listing, source)
    }

    pub(super) fn settlement_cash_nominal(
        &self,
        item: &VerifiedInstrument,
        at: UnixNanos,
    ) -> anyhow::Result<Decimal> {
        let id = item.manifest.mapping.instrument;
        let source = &item.source["instrument"];
        self.check_refresh_time(at)?;
        self.check_date(id, at)?;
        let listing = self.listing(id)?;
        let rub = Currency::RUB();
        let face = live_instruments::money(&source["nominal"], rub)?;
        anyhow::ensure!(
            listing.nominal_currency == rub
                && listing.currency == rub
                && listing.lot == 1
                && item.manifest.mapping.lot_size == 1
                && source["floatingCouponFlag"].is_boolean()
                && listing.settlement < broker_date(&source["maturityDate"])?
                && face > Decimal::ZERO
                && listing.accrued == item.bond_accrued()?,
            "unverified bond settlement terms"
        );

        if let Some((initial, maturity, _)) = self.amortization_identity(id) {
            let scheduled = self
                .amortization_terms(id)
                .and_then(|terms| terms.last())
                .context("missing amortization terms")?;
            anyhow::ensure!(
                listing.indexed != Some(true)
                    && source["indexedNominalFlag"] == false
                    && source["amortizationFlag"].is_boolean()
                    && live_instruments::money(&source["initialNominal"], rub)? == initial
                    && listing.settlement < maturity
                    && scheduled.money.quotation
                        == (QuoteConvention::CleanPercent {
                            nominal: face,
                            nominal_currency: rub,
                            nominal_fx: None,
                        }),
                "unverified amortizing bond settlement terms"
            );
        } else {
            anyhow::ensure!(
                listing.indexed == Some(true)
                    && source["indexedNominalFlag"] == true
                    && source["amortizationFlag"] == false
                    && listing.settlement_nominal == Some(face),
                "unverified indexed bond settlement terms"
            );
        }
        Ok(face)
    }

    pub(crate) fn check_refresh_time(&self, now: UnixNanos) -> anyhow::Result<()> {
        let at = self.received_at();
        anyhow::ensure!(
            now >= at && now.as_u64() - at.as_u64() <= 120_000_000_000 && day(now)? == day(at)?,
            "stale ISS bond board during refresh"
        );
        Ok(())
    }

    fn bond_selection(
        &self,
        ids: &[InstrumentId],
        at: UnixNanos,
    ) -> anyhow::Result<Vec<(InstrumentFamily, InstrumentId)>> {
        ids.iter()
            .map(|&id| {
                self.check_date(id, at)?;
                Ok((InstrumentFamily::Bond, id))
            })
            .collect()
    }

    fn check_date(&self, id: InstrumentId, at: UnixNanos) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.received_at() <= at
                && self.listing(id)?.settlement >= day(at)?
                && self
                    .indexed_schedule(id)
                    .is_none_or(|(_, _, received, _)| received <= at)
                && self
                    .amortization_terms(id)
                    .is_none_or(|terms| terms.first().is_some_and(|first| {
                        first.available_at <= at && first.effective_to.is_some_and(|end| at < end)
                    })),
            "unavailable or expired ISS settlement date"
        );
        Ok(())
    }
}

// A current FX observation values the position today. It cannot price
// a future cash settlement after its validity window.
fn fx_valuation(
    bond: &Bond,
    book: &TermsBook,
    quote: &PublishedBondQuote,
    quantity: Decimal,
) -> anyhow::Result<BondConsideration> {
    bond.validate_definition(book)?;
    anyhow::ensure!(
        bond.nominal_currency() != bond.currency()
            && quote.trade_at <= quote.settlement_at
            && bond
                .maturity_at()
                .is_none_or(|end| quote.settlement_at < end)
            && quote.clean_percent > Decimal::ZERO
            && quantity > Decimal::ZERO,
        "active foreign nominal bond and positive price and quantity required"
    );
    let terms = book.resolve(bond.id(), quote.trade_at, quote.trade_at)?;
    terms.money.bond_consideration(
        quote.clean_percent,
        quantity,
        QuantityUnit::Native,
        quote.accrued_per_bond,
    )
}

fn settlement_time(settlement: Date, at: UnixNanos) -> anyhow::Result<UnixNanos> {
    let today = day(at)?;
    anyhow::ensure!(settlement >= today, "expired ISS settlement date");
    if settlement == today {
        return Ok(at);
    }
    let midnight = settlement
        .at(0, 0, 0, 0)
        .to_zoned(TimeZone::get("Europe/Moscow")?)?
        .timestamp();
    Ok(UnixNanos::from(u64::try_from(midnight.as_nanosecond())?))
}

/// A fully marketable L1 limit at the current ISS settlement date.
/// No title, cash or displayed liquidity has been reserved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BondLimitPreview {
    pub price: Price,
    pub settlement_at: UnixNanos,
    /// Consideration at the displayed price, before commission.
    pub consideration: BondConsideration,
    /// Cash and title required at the submitted limit including the fee bound.
    pub reservation: BondOrderEconomics,
}

// Keep only the selected definition and its verified economics, never the full
// board, broker credentials or a synthetic market price. Not part of snapshots.
#[derive(Debug)]
pub(super) struct BondPublication {
    // Separate loads can finish on the same clock tick.
    load: Arc<()>,
    bond: Bond,
    book: Arc<TermsBook>,
    received: UnixNanos,
    settlement: Date,
    accrued: Decimal,
    digest: String,
}

impl BondPublication {
    pub(super) fn supersedes(&self, prior: &Self) -> bool {
        self.bond.ts_init() > prior.bond.ts_init() && self.received >= prior.received
    }

    pub(super) fn new(
        bond: &Bond,
        board: &IssBondBoard,
        book: &Arc<TermsBook>,
        reference: &Value,
        load: Arc<()>,
    ) -> anyhow::Result<Self> {
        let id = bond.id();
        let row = board.listing(id)?;
        let at = bond.ts_init();
        board.check_date(id, at)?;
        let settlement_at = settlement_time(row.settlement, at)?;
        let dated = board.settlement_book(id, book, at, settlement_at)?;
        bond.validate_definition(&dated)?;
        let digest = evidence_digest(&serde_json::to_vec(&(
            board.source_sha256(),
            board.received_at(),
            board.payment_digest(id),
            reference,
            at,
        ))?);
        Ok(Self {
            load,
            bond: bond.clone(),
            book: dated,
            received: board.received_at(),
            settlement: row.settlement,
            accrued: row.accrued,
            digest,
        })
    }

    fn basket_valuation(
        publications: &HashMap<InstrumentId, Self>,
        positions: &[(Bond, Decimal, Decimal)],
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<BondConsideration> {
        anyhow::ensure!(!positions.is_empty(), "empty bond basket");
        let mut seen = HashSet::with_capacity(positions.len());
        let mut load = None;
        let zero = ExactMoney {
            currency: Currency::RUB(),
            amount_nanos: 0,
        };
        let mut total = BondConsideration {
            clean: zero,
            accrued: zero,
        };

        for (bond, price, quantity) in positions {
            let id = bond.id();
            anyhow::ensure!(seen.insert(id), "duplicate bond in basket: {id}");
            let publication = publications
                .get(&id)
                .with_context(|| format!("missing live RUB bond publication for {id}"))?;
            let first = load.get_or_insert(&publication.load);
            anyhow::ensure!(
                Arc::ptr_eq(first, &publication.load),
                "mixed bond provider loads for {id}"
            );
            let value = publication.valuation(bond, *price, *quantity, at, max_age_ns)?;
            total.clean = total.clean.checked_add(value.clean)?;
            total.accrued = total.accrued.checked_add(value.accrued)?;
        }
        total.dirty()?;
        Ok(total)
    }

    fn valuation(
        &self,
        bond: &Bond,
        clean_percent: Decimal,
        quantity: Decimal,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<BondConsideration> {
        let quote = self.published_quote(bond, clean_percent, at, max_age_ns)?;
        let value = if bond.nominal_currency() == bond.currency() {
            bond.consideration(&self.book, &quote, quantity, QuantityUnit::Native)?
        } else {
            fx_valuation(bond, &self.book, &quote, quantity)?
        };
        value.dirty()?;
        Ok(value)
    }

    fn is_fresh(&self, at: UnixNanos, max_age_ns: u64) -> anyhow::Result<bool> {
        Ok(max_age_ns > 0
            && at >= self.bond.ts_init()
            && at >= self.received
            && at.as_u64() - self.received.as_u64() <= max_age_ns.min(120_000_000_000)
            && day(at)? == day(self.received)?)
    }

    fn published_quote(
        &self,
        bond: &Bond,
        clean_percent: Decimal,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<PublishedBondQuote> {
        anyhow::ensure!(
            &self.bond == bond && self.is_fresh(at, max_age_ns)?,
            "stale or mismatched bond publication"
        );
        let settlement_at = settlement_time(self.settlement, at)?;
        let foreign = bond.nominal_currency() != bond.currency();
        let terms = self
            .book
            .resolve(bond.id(), if foreign { at } else { settlement_at }, at)?;
        if foreign {
            anyhow::ensure!(
                terms
                    == self
                        .book
                        .resolve(bond.id(), bond.ts_init(), bond.ts_init())?
                    && terms.effective_to.is_some()
                    && terms.available_at <= at
                    && at.as_u64() - terms.available_at.as_u64() <= max_age_ns.min(120_000_000_000),
                "stale or superseded bond FX observation"
            );
        }
        let quote = PublishedBondQuote {
            instrument: bond.id(),
            terms_id: terms.id.clone(),
            trade_at: at,
            settlement_at,
            available_at: bond.ts_init(),
            accrual_source_sha256: self.digest.clone(),
            clean_percent,
            accrued_per_bond: self.accrued,
        };
        Ok(quote)
    }

    #[expect(clippy::too_many_arguments)]
    fn preview_limit(
        &self,
        bond: &Bond,
        tick: &QuoteTick,
        side: OrderSide,
        quantity: Quantity,
        limit: Price,
        fee_bound: ExactMoney,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<BondLimitPreview>> {
        bond.validate_quote(tick)?;
        bond.validate_observation_size(quantity)?;
        bond.validate_observation_price(limit)?;
        anyhow::ensure!(
            bond.nominal_currency() == Currency::RUB()
                && bond.currency() == Currency::RUB()
                && tick.ts_init <= at
                && day(tick.ts_event)? == day(at)?
                && at.as_u64() - tick.ts_event.as_u64() <= max_age_ns.min(120_000_000_000),
            "expected a current RUB bond quote"
        );
        let mut quote = self.published_quote(bond, limit.as_decimal(), at, max_age_ns)?;
        let units = quantity.as_decimal();
        let reservation = bond.order_economics(&self.book, &quote, side, units, fee_bound)?;
        let mut book = OrderBook::new(bond.id(), BookType::L1_MBP);
        book.update_quote_tick(tick)?;
        let fills = book.simulate_fills(&BookOrder::new(side, limit, quantity, 1));
        let [(price, size)] = fills.as_slice() else {
            return Ok(None);
        };

        if *size != quantity {
            return Ok(None);
        }
        quote.clean_percent = price.as_decimal();
        let consideration = bond.consideration(&self.book, &quote, units, QuantityUnit::Native)?;
        consideration.dirty()?;
        Ok(Some(BondLimitPreview {
            price: *price,
            settlement_at: quote.settlement_at,
            consideration,
            reservation,
        }))
    }
}

impl IssBondBoard {
    fn settlement_book(
        &self,
        id: InstrumentId,
        book: &Arc<TermsBook>,
        at: UnixNanos,
        settlement_at: UnixNanos,
    ) -> anyhow::Result<Arc<TermsBook>> {
        let schedule = if self.listing(id)?.indexed == Some(true) {
            Some(self.indexed_terms(id)?)
        } else {
            self.amortization_terms(id).map(<[_]>::to_vec)
        };
        let Some(schedule) = schedule else {
            return Ok(Arc::clone(book));
        };
        let dated = TermsBook::new(schedule)?;
        let current = dated.resolve(id, at, at)?;
        let successor = dated.resolve(id, settlement_at, at)?;
        anyhow::ensure!(
            successor.money == book.resolve(id, at, at)?.money
                && (current.id == successor.id || successor.effective_from == settlement_at),
            "broker settlement principal mismatch"
        );
        Ok(Arc::new(dated))
    }
}

impl TBankInstrumentUniverse {
    /// Sum clean value and accrued interest for RUB-settled bonds from one provider load.
    /// Each entry supplies the cached bond, clean percent and positive quantity in securities.
    /// All entries share one valuation time. Foreign principal uses indicative current FX.
    ///
    /// # Errors
    /// Returns an error if the basket is empty, repeats an issue, mixes loads, contains an
    /// invalid or expired valuation, or exceeds the supported monetary range.
    pub fn published_bond_basket_valuation(
        &self,
        positions: &[(Bond, Decimal, Decimal)],
        max_age_ns: u64,
    ) -> anyhow::Result<BondConsideration> {
        let publications = self
            .bond_publications
            .lock()
            .map_err(|_| anyhow::anyhow!("bond publication lock poisoned"))?;
        BondPublication::basket_valuation(
            &publications,
            positions,
            get_atomic_clock_realtime().get_time_ns(),
            max_age_ns,
        )
    }

    /// Preview a limit against a live two-sided quote for a RUB principal bond.
    /// Uses the latest ISS-backed provider load and quantities in securities.
    /// Returns `None` if the displayed level cannot fill the whole limit.
    ///
    /// # Errors
    /// Returns an error if observations are stale or inconsistent, if the limit,
    /// quantity or fee is invalid, or if settlement terms are unavailable.
    #[expect(clippy::too_many_arguments)]
    pub fn preview_bond_limit(
        &self,
        bond: &Bond,
        tick: &QuoteTick,
        side: OrderSide,
        quantity: Quantity,
        limit: Price,
        fee_bound: ExactMoney,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<BondLimitPreview>> {
        let publications = self
            .bond_publications
            .lock()
            .map_err(|_| anyhow::anyhow!("bond publication lock poisoned"))?;
        let publication = publications
            .get(&bond.id())
            .context("missing live RUB bond publication")?;
        publication.preview_limit(
            bond,
            tick,
            side,
            quantity,
            limit,
            fee_bound,
            get_atomic_clock_realtime().get_time_ns(),
            max_age_ns,
        )
    }

    /// Value a RUB-settled bond from the latest successful ISS-backed provider load.
    /// Foreign principal uses current FX for indicative valuation only. Both the
    /// board and the independently dated rate must meet the maximum age.
    /// Uses the exact cached definition and individual securities. Age starts at
    /// board receipt and is capped at two minutes and the Moscow day boundary.
    ///
    /// # Errors
    /// Returns an error if the publication is absent, stale or superseded, or if
    /// price, quantity or settlement falls outside the verified terms.
    pub fn published_bond_valuation(
        &self,
        bond: &Bond,
        clean_percent: Decimal,
        quantity: Decimal,
        max_age_ns: u64,
    ) -> anyhow::Result<BondConsideration> {
        let publications = self
            .bond_publications
            .lock()
            .map_err(|_| anyhow::anyhow!("bond publication lock poisoned"))?;
        let publication = publications
            .get(&bond.id())
            .context("missing live RUB bond publication")?;
        publication.valuation(
            bond,
            clean_percent,
            quantity,
            get_atomic_clock_realtime().get_time_ns(),
            max_age_ns,
        )
    }
}

impl TBankInstrumentUniverse {
    // One fresh public response per selected board. Never send broker credentials to ISS.
    pub(super) async fn refresh_boards(
        &self,
        client: &TBankClient,
        manifests: &[&InstrumentManifest],
    ) -> anyhow::Result<HashMap<String, IssBondBoard>> {
        let mut codes = BTreeMap::<&str, Vec<InstrumentId>>::new();

        for manifest in manifests {
            let id = &manifest.mapping.instrument;
            let principal = self.iss_rub_bonds.get(id);
            if self.iss_fx_bonds.contains(id) || principal.is_some() {
                codes.entry(ticker_and_board(id)?.1).or_default().push(*id);
            }
        }
        let mut boards = HashMap::new();

        if !codes.is_empty() {
            let iss = client.iss_client().await?;
            for (code, ids) in codes {
                let mut board = iss.bond_board_for(code, &ids).await?;
                for id in ids {
                    if matches!(
                        self.iss_rub_bonds.get(&id),
                        Some(
                            RubPrincipal::Amortization { .. }
                                | RubPrincipal::IndexedSchedule { .. }
                        )
                    ) {
                        board = iss.bond_amortization(board, id).await?;
                    }
                }
                boards.insert(code.to_owned(), board);
            }
        }
        Ok(boards)
    }

    pub(super) async fn check_publication_accrual(
        &self,
        client: &TBankClient,
        boards: &HashMap<String, IssBondBoard>,
        verified: &VerifiedInstrument,
        book: &TermsBook,
    ) -> anyhow::Result<()> {
        self.check_refresh_accrual(client, boards, verified, book)
            .await?;
        let mapping = &verified.manifest.mapping;
        let id = mapping.instrument;
        if !self.iss_fx_bonds.contains(&id) && !self.iss_rub_bonds.contains_key(&id) {
            return Ok(());
        }
        let board = boards
            .get(ticker_and_board(&id)?.1)
            .context("missing ISS board during bond publication")?;
        let listing = board.listing(id)?;
        let source = &verified.source["instrument"];
        // Amortization and blank foreign zeroes already required the dated
        // calendar during refresh. Never combine two reads for the same issue.
        if !board.needs_calendar(listing, source) {
            let calendar = client
                .accrual_calendar(&mapping.uid, listing.settlement)
                .await?;
            check_publication_calendar(listing, source, &calendar)
                .with_context(|| format!("invalid settlement calendar for {id}"))?;
        }
        Ok(())
    }

    pub(super) async fn check_refresh_accrual(
        &self,
        client: &TBankClient,
        boards: &HashMap<String, IssBondBoard>,
        verified: &VerifiedInstrument,
        book: &TermsBook,
    ) -> anyhow::Result<()> {
        let mapping = &verified.manifest.mapping;
        let id = mapping.instrument;
        if !self.iss_fx_bonds.contains(&id) && !self.iss_rub_bonds.contains_key(&id) {
            return Ok(());
        }
        let (_, code) = ticker_and_board(&id)?;
        let board = boards
            .get(code)
            .context("missing ISS board during bond refresh")?;
        let source = &verified.source["instrument"];
        let calendar = client
            .board_calendars(&mapping.uid, board, id, source)
            .await?;
        self.check_board_bond(
            board,
            id,
            source,
            verified.observed_at,
            book,
            calendar.as_ref(),
        )?;
        Ok(())
    }

    fn assess_board_selection(
        &self,
        board: IssBondBoard,
        selections: &[(InstrumentFamily, InstrumentId)],
        rows: &[(InstrumentFamily, Value)],
        calendars: &[BoardCalendars<Value>],
        at: UnixNanos,
    ) -> anyhow::Result<BoardAssessment> {
        anyhow::ensure!(
            selections.len() == rows.len()
                && rows.len() == calendars.len()
                && self
                    .mappings()
                    .map(|m| m.instrument)
                    .eq(selections.iter().map(|(_, id)| *id)),
            "incomplete bond selection"
        );
        let book = self.current_book();
        let mut rejected = BTreeMap::new();

        for (((_, id), (_, row)), calendar) in selections.iter().zip(rows).zip(calendars) {
            if let Err(e) = self.check_board_bond(&board, *id, row, at, &book, calendar.as_ref()) {
                if !e.is::<AccrualConflict>() && !e.is::<NominalConflict>() {
                    return Err(e);
                }
                rejected.insert(*id, e.to_string());
            }
        }
        Ok(BoardAssessment { board, rejected })
    }

    fn publish_principals(&mut self, board: &IssBondBoard) -> anyhow::Result<()> {
        for manifest in &self.manifests {
            let listing = board.listing(manifest.mapping.instrument)?;
            if listing.nominal_currency == listing.currency {
                self.iss_rub_bonds
                    .insert(listing.id, RubPrincipal::from_board(board, listing));
            } else {
                self.iss_fx_bonds.insert(listing.id);
            }
        }
        Ok(())
    }

    fn compare_rub_accrual(
        &self,
        board: &IssBondBoard,
        id: InstrumentId,
        source: &Value,
        calendars: BoardCalendars<&Value>,
        at: UnixNanos,
    ) -> anyhow::Result<BondAccrualComparison> {
        board.check_refresh_time(at)?;
        let listing = board.listing(id)?;
        let rub = Currency::RUB();
        anyhow::ensure!(
            listing.currency == rub && listing.nominal_currency == rub,
            "accrual comparison requires RUB settlement and nominal"
        );
        let book = self.current_book();
        let reference_rub = match self.check_board_bond(board, id, source, at, &book, calendars) {
            Ok(value) => Decimal::try_from_i128_with_scale(value.amount_nanos, 9)?,
            Err(e) => e.downcast::<AccrualConflict>()?.broker,
        };
        let calendar_rub = self.rub_calendar_amount(
            id,
            at,
            listing.settlement,
            calendars.accrual.context("missing settlement calendar")?,
        )?;
        Ok(BondAccrualComparison {
            instrument_id: id,
            uid: self.manifest(&id)?.mapping.uid.clone(),
            lot: listing.lot,
            tick: listing.tick,
            settlement: listing.settlement,
            reference_rub,
            calendar_rub,
            iss_rub: listing.accrued,
            available_at: at,
        })
    }

    fn rub_calendar_amount(
        &self,
        id: InstrumentId,
        at: UnixNanos,
        date: Date,
        calendar: &Value,
    ) -> anyhow::Result<Decimal> {
        let rub = Currency::RUB();
        // Use the verified settlement principal, including indexed or amortizing issues.
        let QuoteConvention::CleanPercent { nominal, .. } =
            self.current_book().resolve(id, at, at)?.money.quotation
        else {
            anyhow::bail!("bond terms required");
        };
        let row = accrual_day(calendar, date, rub, nominal)?;
        let calendar_rub = explicit_amount(&row["value"])?;
        anyhow::ensure!(
            matches_currency(&row["value"], rub) && calendar_rub >= Decimal::ZERO,
            "invalid RUB calendar accrual"
        );
        Ok(calendar_rub)
    }

    fn check_board_bond(
        &self,
        board: &IssBondBoard,
        id: InstrumentId,
        source: &Value,
        at: UnixNanos,
        book: &TermsBook,
        calendars: BoardCalendars<&Value>,
    ) -> anyhow::Result<ExactMoney> {
        let calendar = calendars.accrual;
        anyhow::ensure!(
            calendars.redemption.is_none() || board.amortization_identity(id).is_some(),
            "unexpected redemption evidence"
        );
        board.check_date(id, at)?;
        let row = board.listing(id)?;
        if let Some(principal) = self.iss_rub_bonds.get(&id) {
            anyhow::ensure!(
                *principal == RubPrincipal::from_board(board, row),
                "ISS principal schedule changed for {id}"
            );
        }
        anyhow::ensure!(
            !board.needs_schedule(id, source)?,
            "broker terms conflict with ISS bond {id}: missing amortization schedule"
        );
        let terms = book.resolve(id, at, at)?;
        let QuoteConvention::CleanPercent {
            nominal,
            nominal_currency,
            nominal_fx,
        } = terms.money.quotation
        else {
            anyhow::bail!("bond terms required");
        };
        let expected_nominal = if row.indexed == Some(true) {
            if let Some((initial, maturity, _, _)) = board.indexed_schedule(id) {
                anyhow::ensure!(
                    source["amortizationFlag"] == true
                        && live_instruments::money(&source["initialNominal"], Currency::RUB())?
                            == initial
                        && broker_date(&source["maturityDate"])? == maturity,
                    "indexed payment identity mismatch for {id}"
                );
            }
            anyhow::ensure!(
                source["indexedNominalFlag"] == true
                    && row.nominal_currency == Currency::RUB()
                    && row.currency == row.nominal_currency,
                "broker indexed principal mismatch"
            );
            row.settlement_nominal
                .filter(|v| *v > Decimal::ZERO)
                .context("missing indexed settlement principal")?
        } else if let Some((initial, maturity, final_amount)) = board.amortization_identity(id) {
            let full = source["amortizationFlag"] == false
                && row.indexed == Some(false)
                && source["indexedNominalFlag"] == false
                && initial > row.nominal;
            anyhow::ensure!(
                (source["amortizationFlag"] == true || full)
                    && live_instruments::money(&source["initialNominal"], Currency::RUB())?
                        == initial,
                "broker principal schedule identity mismatch"
            );
            let uid = &self.manifest(&id)?.mapping.uid;
            let payment = payment_date(source, maturity)?;
            let trailing = board.trailing_dates(id);
            if full || trailing.is_some() {
                check_repayments(
                    uid,
                    board.repayments(id)?,
                    trailing,
                    payment,
                    calendars.redemption,
                )?;
            } else {
                check_redemption(uid, maturity, payment, final_amount, calendars.redemption)?;
            }
            let scheduled = board
                .amortization_terms(id)
                .and_then(|terms| terms.last())
                .context("missing amortization terms")?;
            let QuoteConvention::CleanPercent { nominal, .. } = scheduled.money.quotation else {
                anyhow::bail!("missing principal quotation");
            };
            let day = accrual_day(
                calendar.context("missing amortization calendar")?,
                row.settlement,
                nominal_currency,
                nominal,
            )?;
            anyhow::ensure!(
                matches_currency(&day["value"], row.currency)
                    && explicit_amount(&day["value"])? == row.accrued,
                "calendar and converted bond accrual disagree"
            );
            nominal
        } else {
            anyhow::ensure!(
                row.settlement_nominal
                    .is_none_or(|value| value == row.nominal),
                "broker terms conflict with ISS bond {id}: unverified principal change"
            );
            row.nominal
        };
        anyhow::ensure!(
            row.indexed != Some(false) || source["indexedNominalFlag"] != true,
            "broker indexed principal mismatch"
        );
        anyhow::ensure!(
            self.isin(id)? == Some(row.isin.as_str())
                && terms.money.currency == row.currency
                && row.nominal_currency == nominal_currency
                && row.tick == terms.money.price_increment
                && Decimal::from(row.lot) == terms.money.lot_size,
            "broker terms conflict with ISS bond {id}"
        );
        anyhow::ensure!(
            expected_nominal == nominal,
            NominalConflict {
                id,
                settlement: row.settlement,
                expected: expected_nominal,
                broker: nominal,
                currency: nominal_currency,
            }
        );
        let accrued = if needs_zero_calendar(row, source) {
            confirm_zero_calendar(row, calendar.context("missing foreign zero evidence")?)?;
            ExactMoney {
                currency: nominal_currency,
                amount_nanos: 0,
            }
            .convert_at_rate(row.currency, nominal_fx.context("missing nominal FX")?)?
        } else {
            reference_accrual(
                &source["aciValue"],
                nominal_currency,
                row.currency,
                nominal_fx,
                Some(row.accrued),
            )?
        };
        let broker = Decimal::try_from_i128_with_scale(accrued.amount_nanos, 9)?;
        anyhow::ensure!(
            broker == row.accrued,
            AccrualConflict {
                id,
                settlement: row.settlement,
                broker,
                iss: row.accrued,
                currency: row.currency,
                fx: nominal_fx.map(|rate| (nominal_currency, rate)),
            }
        );
        Ok(accrued)
    }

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
        book.unchanged_terms(id, close.ts_event, at, at)?;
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
        self.bond_mark_at(instrument, snapshot, clean_percent, None)
    }

    /// Value a clean percentage with the ISS settlement day and verified per-bond accrual.
    /// Settlement uses the start of the Moscow civil day or the capture time if later.
    ///
    /// # Errors
    /// Returns an error if broker and ISS evidence disagree or terms do not cover settlement.
    pub fn bond_settlement_mark(
        &self,
        instrument: InstrumentId,
        snapshot: &BondAccrualSnapshot,
        clean_percent: Decimal,
        board: &IssBondBoard,
    ) -> anyhow::Result<(Bond, PublishedBondQuote)> {
        self.bond_mark_at(instrument, snapshot, clean_percent, Some(board))
    }

    fn bond_mark_at(
        &self,
        instrument: InstrumentId,
        snapshot: &BondAccrualSnapshot,
        clean_percent: Decimal,
        board: Option<&IssBondBoard>,
    ) -> anyhow::Result<(Bond, PublishedBondQuote)> {
        let ReconciledBond { bond, book, quote } =
            self.reconcile_accrual(instrument, snapshot, clean_percent, board)?;
        bond.consideration(&book, &quote, bond.lot_size(), QuantityUnit::Native)?;
        Ok((bond, quote))
    }

    /// Value a foreign nominal position at capture FX with the ISS settlement day's accrual.
    /// This indicative value cannot establish a future settlement amount.
    ///
    /// # Errors
    /// Returns an error if FX is unavailable at capture, sources disagree, settlement
    /// falls outside the lifecycle or the price or quantity is invalid.
    pub fn bond_fx_valuation(
        &self,
        instrument: InstrumentId,
        snapshot: &BondAccrualSnapshot,
        clean_percent: Decimal,
        quantity: Decimal,
        board: &IssBondBoard,
    ) -> anyhow::Result<BondConsideration> {
        let ReconciledBond { bond, book, quote } =
            self.reconcile_accrual(instrument, snapshot, clean_percent, Some(board))?;
        fx_valuation(&bond, &book, &quote, quantity)
    }

    fn reconcile_accrual(
        &self,
        instrument: InstrumentId,
        snapshot: &BondAccrualSnapshot,
        clean_percent: Decimal,
        board: Option<&IssBondBoard>,
    ) -> anyhow::Result<ReconciledBond> {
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
        let (date, settlement_at, evidence, expected) = if let Some(board) = board {
            board.check_date(instrument, snapshot.started_at)?;
            let expected = self.check_board_bond(
                board,
                instrument,
                &snapshot.reference["instrument"],
                at,
                &book,
                BoardCalendars {
                    accrual: Some(&snapshot.calendar),
                    redemption: snapshot.redemption.as_ref(),
                },
            )?;
            let settlement = board.listing(instrument)?.settlement;
            let settlement_at = settlement_time(settlement, at)?;
            (
                settlement,
                settlement_at,
                serde_json::to_vec(&(
                    snapshot,
                    &terms.source_sha256,
                    board.source_sha256(),
                    board.received_at(),
                ))?,
                expected,
            )
        } else {
            (
                date,
                at,
                serde_json::to_vec(&(snapshot, &terms.source_sha256))?,
                reference_accrual(
                    &snapshot.reference["instrument"]["aciValue"],
                    nominal_currency,
                    terms.money.currency,
                    nominal_fx,
                    None,
                )?,
            )
        };
        let row = accrual_day(&snapshot.calendar, date, nominal_currency, nominal)?;
        let accrued_per_bond = Decimal::try_from_i128_with_scale(expected.amount_nanos, 9)?;
        check_accrual_value(
            row,
            &snapshot.reference["instrument"]["aciValue"],
            nominal_currency,
            terms.money.currency,
            accrued_per_bond,
            board.is_some(),
        )?;
        let dated = match board {
            Some(board) => board.settlement_book(instrument, &book, at, settlement_at)?,
            None => Arc::clone(&book),
        };
        let (book, terms_id, evidence) = if Arc::ptr_eq(&dated, &book) {
            (book, verified.terms_id, evidence)
        } else {
            let successor = dated.resolve(instrument, settlement_at, at)?;
            let evidence = serde_json::to_vec(&(evidence, &successor.source_sha256))?;
            let terms_id = successor.id.clone();
            (dated, terms_id, evidence)
        };
        let quote = PublishedBondQuote {
            instrument,
            terms_id,
            trade_at: at,
            settlement_at,
            available_at: at,
            accrual_source_sha256: evidence_digest(&evidence),
            clean_percent,
            accrued_per_bond,
        };
        Ok(ReconciledBond { bond, book, quote })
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
            redemption: None,
            calendar: json!({"accruedInterests":[{
                "date":"1970-01-02T00:00:00Z",
                "nominal":{"units":"1000"},
                "value":{"nano":0}
            }]}),
        };
        (universe, id, snapshot)
    }

    fn board(row: &Value, received: UnixNanos) -> IssBondBoard {
        board_rows(std::slice::from_ref(row), received)
    }

    fn board_rows(rows: &[Value], received: UnixNanos) -> IssBondBoard {
        let data = json!({"securities":{
            "columns":["SECID","BOARDID","ISIN","SECTYPE","LOTSIZE","MINSTEP","STATUS","FACEVALUE","FACEUNIT","ACCRUEDINT","SETTLEDATE","CURRENCYID"],
            "data":rows
        }});
        IssBondBoard::from_response(&serde_json::to_vec(&data).unwrap(), received, "TQBR").unwrap()
    }

    #[rstest::rstest]
    fn following_accrual_requires_exact_day_currency_and_unchanged_principal() {
        let (provider, id, snapshot) = bond_snapshot();
        let at = snapshot.available_at;
        let next = Date::new(1970, 1, 3).unwrap();
        let read = |calendar: &Value| provider.rub_calendar_amount(id, at, next, calendar);
        assert!(read(&snapshot.calendar).is_err());
        let mut calendar = snapshot.calendar;
        calendar["accruedInterests"][0]["date"] = json!("1970-01-03T00:00:00Z");
        calendar["accruedInterests"][0]["value"]["nano"] = json!(1);
        assert_eq!(read(&calendar).unwrap(), Decimal::new(1, 9));

        for (field, key, wrong) in [
            ("value", "nano", json!(-1)),
            ("value", "currency", json!("usd")),
            ("nominal", "units", json!("999")),
            ("nominal", "currency", json!("usd")),
        ] {
            let mut changed = calendar.clone();
            changed["accruedInterests"][0][field][key] = wrong;
            assert!(read(&changed).is_err());
        }
        let row = calendar["accruedInterests"][0].clone();
        assert!(read(&json!({"accruedInterests":[row, row]})).is_err());
    }

    #[rstest::rstest]
    fn compare_rub_accrual_keeps_three_sources_separate_without_publication() {
        let (provider, id, mut snapshot) = bond_snapshot();
        let at = snapshot.available_at;
        let data = json!([
            "SBER",
            "TQBR",
            "RU0009029540",
            "3",
            10,
            0.01,
            "A",
            1000,
            "SUR",
            0,
            "1970-01-02",
            "SUR"
        ]);
        let original = board(&data, at);
        let source = &mut snapshot.reference["instrument"];
        source["aciValue"]["nano"] = json!(1);
        let compare = |board: &IssBondBoard, calendar: &Value, now| {
            provider.compare_rub_accrual(
                board,
                id,
                source,
                BoardCalendars {
                    accrual: Some(calendar),
                    redemption: None,
                },
                now,
            )
        };
        let observed = compare(&original, &snapshot.calendar, at).unwrap();
        assert_eq!(observed.reference_rub, Decimal::new(1, 9));
        assert_eq!(observed.calendar_rub, Decimal::ZERO);
        assert_eq!(observed.iss_rub, Decimal::ZERO);
        assert_eq!(observed.settlement.to_string(), "1970-01-02");
        assert!(provider.iss_rub_bonds.is_empty());
        assert!(
            provider
                .check_board_bond(
                    &original,
                    id,
                    source,
                    at,
                    &provider.current_book(),
                    BoardCalendars {
                        accrual: None,
                        redemption: None
                    },
                )
                .unwrap_err()
                .is::<AccrualConflict>()
        );

        let mut changed = snapshot.calendar.clone();
        changed["accruedInterests"][0]["value"]["nano"] = json!(2);
        let observed = compare(&original, &changed, at).unwrap();
        assert_eq!(observed.calendar_rub, Decimal::new(2, 9));
        assert_eq!(observed.reference_rub, Decimal::new(1, 9));
        assert_eq!(observed.iss_rub, Decimal::ZERO);

        for (key, value) in [
            ("date", json!("1970-01-03T00:00:00Z")),
            ("nominal", json!({"units":"999"})),
            ("value", json!({"nano":-1})),
            ("value", json!({"currency":"usd","nano":1})),
            ("value", json!({})),
        ] {
            let mut invalid = snapshot.calendar.clone();
            invalid["accruedInterests"][0][key] = value;
            assert!(compare(&original, &invalid, at).is_err());
        }
        let mut invalid = data;
        invalid[7] = json!(999);
        assert!(
            compare(&board(&invalid, at), &snapshot.calendar, at)
                .unwrap_err()
                .is::<NominalConflict>()
        );
        assert!(
            compare(
                &original,
                &snapshot.calendar,
                (at.as_u64() + 120_000_000_001).into()
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    fn board_selection_reports_all_accrual_conflicts_before_publication() {
        let (_, _, snapshot) = bond_snapshot();
        let at = snapshot.available_at;
        let mut rows = Vec::new();
        let mut selections = Vec::new();
        let mut listings = Vec::new();

        for (ticker, isin, nano) in [
            ("SBER", "RU0009029540", 0),
            ("GAZP", "RU0007661625", 1),
            ("LKOH", "RU0009024277", 123_456_789),
        ] {
            let mut source = snapshot.reference["instrument"].clone();
            source["ticker"] = json!(ticker);
            source["uid"] = json!(ticker);
            source["positionUid"] = json!(format!("position-{ticker}"));
            source["isin"] = json!(isin);
            source["aciValue"]["nano"] = json!(nano);
            rows.push((InstrumentFamily::Bond, source));
            let id = InstrumentId::from(format!("{ticker}-TQBR.MOEX").as_str());
            selections.push((InstrumentFamily::Bond, id));
            listings.push(json!([
                ticker,
                "TQBR",
                isin,
                "3",
                10,
                0.01,
                "A",
                1000,
                "SUR",
                0,
                "1970-01-03",
                "SUR"
            ]));
        }
        let provider = TBankInstrumentUniverse::from_listings(&rows, 10_u64.into()).unwrap();
        let calendars = vec![
            BoardCalendars {
                accrual: None,
                redemption: None
            };
            rows.len()
        ];
        let board = board_rows(&listings, at);
        let err = provider
            .assess_board_selection(board.clone(), &selections, &rows, &calendars, at)
            .unwrap()
            .require_all(provider.clone())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("GAZP-TQBR.MOEX on 1970-01-03: broker 0.000000001 RUB, ISS 0 RUB"),
            "{err}"
        );
        assert!(
            err.contains("LKOH-TQBR.MOEX on 1970-01-03: broker 0.123456789 RUB, ISS 0 RUB"),
            "{err}"
        );
        assert!(provider.iss_rub_bonds.is_empty());
        let screened = provider
            .assess_board_selection(board, &selections, &rows, &calendars, at)
            .unwrap()
            .screen(provider.clone())
            .unwrap();
        assert_eq!(screened.rejected.len(), 2);
        let selected = screened.provider.unwrap();
        assert_eq!(selected.mappings().count(), 1);
        assert!(selected.iss_rub_bonds.contains_key(&selections[0].1));
        assert!(selected.manifest(&selections[1].1).is_err());
        let restored =
            TBankInstrumentUniverse::from_snapshot_json(&selected.snapshot_json().unwrap())
                .unwrap();
        assert_eq!(restored.iss_rub_bonds, selected.iss_rub_bonds);
        assert!(restored.manifest(&selections[2].1).is_err());

        listings[0][7] = json!(999.25);
        let all = provider
            .assess_board_selection(
                board_rows(&listings, at),
                &selections,
                &rows,
                &calendars,
                at,
            )
            .unwrap()
            .screen(provider.clone())
            .unwrap();
        assert!(all.provider.is_none());
        assert_eq!(all.rejected.len(), 3);
        assert!(all.rejected[&selections[0].1].contains("expected nominal 999.25 RUB"));
        listings[2][5] = json!(0.02);
        assert!(
            provider
                .assess_board_selection(
                    board_rows(&listings, at),
                    &selections,
                    &rows,
                    &calendars,
                    at
                )
                .is_err()
        );
        listings[2][5] = json!(0.01);
        listings[0][7] = json!(1000);
        listings[1][9] = json!(0.000000001);
        listings[2][9] = json!(0.123456789);
        let corrected = board_rows(&listings, at);
        let complete = provider
            .assess_board_selection(corrected.clone(), &selections, &rows, &calendars, at)
            .unwrap()
            .screen(provider.clone())
            .unwrap();
        assert!(complete.rejected.is_empty());
        let (provider, _) = provider
            .assess_board_selection(corrected, &selections, &rows, &calendars, at)
            .unwrap()
            .require_all(provider)
            .unwrap();
        assert_eq!(provider.iss_rub_bonds.len(), 3);
        assert_eq!(
            complete.provider.unwrap().snapshot_json().unwrap(),
            provider.snapshot_json().unwrap()
        );
    }

    #[rstest::rstest]
    fn bond_basket_requires_one_load_and_sums_exact_interest() {
        let (_, _, mut snapshot) = bond_snapshot();
        let at = snapshot.available_at;
        snapshot.started_at = at;
        snapshot.reference_at = at;
        let load = Arc::new(());
        let mut publications = HashMap::new();
        let mut positions = Vec::new();

        for (ticker, isin, nano, quantity) in [
            ("SBER", "RU0009029540", 1, 10),
            ("GAZP", "RU0007661625", 2, 20),
        ] {
            let mut row = json!([
                ticker,
                "TQBR",
                isin,
                "3",
                10,
                0.01,
                "A",
                1000,
                "SUR",
                0,
                "1970-01-02",
                "SUR"
            ]);
            row[9] = serde_json::from_str(&format!("0.00000000{nano}")).unwrap();
            let board = board(&row, at);
            let source = &mut snapshot.reference["instrument"];
            source["ticker"] = json!(ticker);
            source["isin"] = json!(isin);
            source["aciValue"]["nano"] = json!(nano);
            snapshot.calendar["accruedInterests"][0]["value"]["nano"] = json!(nano);
            let universe = TBankInstrumentUniverse::from_listings(
                &[(InstrumentFamily::Bond, source.clone())],
                10_u64.into(),
            )
            .unwrap();
            let id = InstrumentId::from(format!("{ticker}-TQBR.MOEX").as_str());
            let price = Decimal::from(99);
            let (bond, _) = universe
                .bond_settlement_mark(id, &snapshot, price, &board)
                .unwrap();
            let publication = BondPublication::new(
                &bond,
                &board,
                &universe.current_book(),
                &snapshot.reference,
                Arc::clone(&load),
            )
            .unwrap();
            publications.insert(id, publication);
            positions.push((bond, price, Decimal::from(quantity)));
        }
        let value = |published: &HashMap<_, _>, entries: &[(Bond, Decimal, Decimal)], now| {
            BondPublication::basket_valuation(published, entries, now, 10)
        };
        let total = value(&publications, &positions, at).unwrap();
        assert_eq!(total.clean.amount_nanos, 29_700_000_000_000);
        assert_eq!(total.accrued.amount_nanos, 50);
        assert_eq!(total.dirty().unwrap().amount_nanos, 29_700_000_000_050);
        assert!(value(&publications, &[], at).is_err());
        assert!(
            value(
                &publications,
                &[positions[0].clone(), positions[0].clone()],
                at
            )
            .is_err()
        );
        assert!(value(&publications, &positions, (at.as_u64() + 11).into()).is_err());
        publications.get_mut(&positions[1].0.id()).unwrap().load = Arc::new(());
        assert!(
            value(&publications, &positions, at)
                .unwrap_err()
                .to_string()
                .contains("mixed bond provider loads")
        );
    }

    #[rstest::rstest]
    fn broker_repayment_events_must_match_every_positive_installment() {
        let first = "2026-11-28".parse::<Date>().unwrap();
        let maturity = "2057-07-28".parse::<Date>().unwrap();
        let payments = [
            (first, Decimal::new(381, 2)),
            (maturity, Decimal::new(99_619, 2)),
        ];
        let partial = json!({
            "instrumentId":"uid","eventType":"EVENT_TYPE_MTY","operationType":"CA",
            "eventNumber":1,"execution":"E","eventDate":"2026-11-28T00:00:00Z",
            "payDate":"2026-11-30T00:00:00Z",
            "payOneBond":{"currency":"rub","units":"3","nano":810_000_000}
        });
        let final_event = json!({
            "instrumentId":"uid","eventType":"EVENT_TYPE_MTY","operationType":"CM",
            "eventNumber":3,"execution":"E","eventDate":"2057-07-28T00:00:00Z",
            "payDate":"2057-07-30T00:00:00Z",
            "payOneBond":{"currency":"rub","units":"996","nano":190_000_000}
        });
        let verified = json!({"events":[partial, final_event]});
        let check = |data: &Value| check_repayments("uid", &payments, None, maturity, Some(data));
        check(&verified).unwrap();
        let mut reversed = json!({"events":[final_event, partial]});
        order_repayments(&mut reversed);
        assert_eq!(reversed, verified);
        let mut revised = json!({"events":[final_event, partial]});
        revised["events"][1]["eventNumber"] = json!(7);
        order_repayments(&mut revised);
        check(&revised).unwrap();
        let end = "2060-07-28".parse::<Date>().unwrap();
        let projected = |first, payment| {
            check_repayments(
                "uid",
                &payments,
                Some((first, end)),
                payment,
                Some(&revised),
            )
        };
        let next = "2057-08-28".parse::<Date>().unwrap();
        projected(next, end).unwrap();
        assert!(projected(next, maturity).is_err());
        assert!(projected("2057-07-30".parse().unwrap(), end).is_err());
        check(&reversed).unwrap();
        assert!(check_repayments("uid", &payments, None, maturity, None).is_err());
        assert!(
            check_repayments(
                "uid",
                &payments,
                None,
                maturity.tomorrow().unwrap(),
                Some(&verified)
            )
            .is_err()
        );

        for events in [
            json!([partial]),
            json!([final_event]),
            json!([partial, partial]),
            json!([final_event, partial]),
            json!([partial, partial, final_event]),
        ] {
            assert!(check(&json!({"events":events})).is_err());
        }

        for (index, field, value) in [
            (0, "eventNumber", json!(3)),
            (0, "instrumentId", json!("other")),
            (0, "operationType", json!("CM")),
            (1, "operationType", json!("CA")),
            (0, "payDate", json!("2026-11-27T00:00:00Z")),
            (1, "payDate", json!("2057-09-10T00:00:00Z")),
            (0, "eventDate", json!("2026-11-29T00:00:00Z")),
            (
                0,
                "payOneBond",
                json!({"currency":"rub","units":"3","nano":810_000_001}),
            ),
        ] {
            let mut bad = verified.clone();
            bad["events"][index][field] = value;
            assert!(check(&bad).is_err());
        }
    }

    #[rstest::rstest]
    fn delayed_redemption_requires_the_exact_final_event() {
        let maturity = "2028-11-12".parse::<Date>().unwrap();
        let payment = maturity.tomorrow().unwrap();
        let amount = Decimal::from(340);
        let event = json!({
            "instrumentId":"uid","eventType":"EVENT_TYPE_MTY","operationType":"OM",
            "execution":"E","eventDate":"2028-11-12T00:00:00Z","payDate":"2028-11-13T00:00:00Z",
            "payOneBond":{"currency":"rub","units":"340"}
        });
        let response = json!({"events":[event]});
        let verify = |data: &Value| check_redemption("uid", maturity, payment, amount, Some(data));
        verify(&response).unwrap();
        check_redemption("uid", maturity, maturity, amount, None).unwrap();
        assert!(check_redemption("uid", maturity, maturity, amount, Some(&response)).is_err());
        assert!(check_redemption("uid", maturity, payment, amount, None).is_err());
        assert!(payment_date(&json!({"maturityDate":"2028-11-11T00:00:00Z"}), maturity).is_err());
        assert!(verify(&json!({"events":[]})).is_err());
        assert!(verify(&json!({"events":[event,event]})).is_err());

        for (key, wrong) in [
            ("instrumentId", json!("other")),
            ("eventType", json!("EVENT_TYPE_CPN")),
            ("operationType", json!("OA")),
            ("execution", json!("cancelled")),
            ("defaultDate", json!("2028-10-12T00:00:00Z")),
            ("realPayDate", json!("2028-11-13T00:00:00Z")),
            ("eventDate", event["payDate"].clone()),
            ("payDate", event["eventDate"].clone()),
            ("payOneBond", json!({"currency":"usd","units":"340"})),
            (
                "payOneBond",
                json!({"currency":"rub","units":"340","nano":1}),
            ),
        ] {
            let mut bad = response.clone();
            bad["events"][0][key] = wrong;
            assert!(verify(&bad).is_err());
        }
    }

    #[rstest::rstest]
    fn rub_amortization_cannot_be_loaded_as_unchanged_principal() {
        let (mut universe, id, snapshot) = bond_snapshot();
        let at = snapshot.available_at;
        let mut row = json!([
            "SBER",
            "TQBR",
            "RU0009029540",
            "3",
            10,
            0.01,
            "A",
            1000,
            "SUR",
            0,
            "1970-01-03",
            "SUR"
        ]);
        let original = board(&row, at);
        let mut reference = snapshot.reference["instrument"].clone();
        reference["amortizationFlag"] = json!(false);
        assert!(!original.needs_schedule(id, &reference).unwrap());
        reference["amortizationFlag"] = json!("true");
        assert!(original.needs_schedule(id, &reference).is_err());
        reference["amortizationFlag"] = json!(true);
        assert!(original.needs_schedule(id, &reference).unwrap());
        universe.iss_rub_bonds.insert(id, RubPrincipal::Unchanged);
        let saved = universe.snapshot_json().unwrap();
        let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        let err = restored
            .check_board_bond(
                &original,
                id,
                &reference,
                at,
                &restored.current_book(),
                BoardCalendars {
                    accrual: Some(&snapshot.calendar),
                    redemption: snapshot.redemption.as_ref(),
                },
            )
            .unwrap_err();
        assert!(err.to_string().contains("missing amortization schedule"));
        assert_eq!(restored.snapshot_json().unwrap(), saved);

        row[8] = json!("USD");
        assert!(!board(&row, at).needs_schedule(id, &reference).unwrap());
    }

    #[rstest::rstest]
    fn publication_calendar_uses_settlement_principal_and_exact_accrual() {
        let (_, id, snapshot) = bond_snapshot();
        let data = json!([
            "SBER",
            "TQBR",
            "RU0009029540",
            "3",
            10,
            0.01,
            "A",
            1000,
            "SUR",
            0,
            "1970-01-02",
            "SUR"
        ]);
        let board = board(&data, snapshot.available_at);
        let mut listing = board.listing(id).unwrap().clone();
        let source = &snapshot.reference["instrument"];
        let check = |listing: &BondListing, calendar: &Value| {
            check_publication_calendar(listing, source, calendar)
        };
        check(&listing, &snapshot.calendar).unwrap();
        for (field, invalid) in [
            ("date", json!("1970-01-03T00:00:00Z")),
            ("nominal", json!({"units":"999"})),
            ("nominal", json!({"currency":"usd","units":"1000"})),
            ("value", json!({"nano":1})),
            ("value", json!({"currency":"usd","nano":0})),
            ("value", json!({})),
        ] {
            let mut changed = snapshot.calendar.clone();
            changed["accruedInterests"][0][field] = invalid;
            assert!(check(&listing, &changed).is_err());
        }
        listing.indexed = Some(true);
        assert!(check(&listing, &snapshot.calendar).is_err());
        listing.settlement_nominal = Some(Decimal::new(100_025, 2));
        assert!(check(&listing, &snapshot.calendar).is_err());
        let mut dated = snapshot.calendar;
        dated["accruedInterests"][0]["nominal"]["nano"] = json!(250_000_000);
        check(&listing, &dated).unwrap();
    }

    fn settlement_fixture() -> (
        TBankInstrumentUniverse,
        InstrumentId,
        BondAccrualSnapshot,
        Value,
    ) {
        let (universe, id, mut snapshot) = bond_snapshot();
        let at = snapshot.available_at;
        snapshot.started_at = at;
        snapshot.reference_at = at;
        snapshot.reference["instrument"]["aciValue"]["nano"] = json!(250_000_000);
        snapshot.calendar["accruedInterests"][0]["value"] = json!({"nano":250_000_000});
        snapshot.calendar["accruedInterests"][0]["date"] = json!("1970-01-04T00:00:00Z");
        let row = json!([
            "SBER",
            "TQBR",
            "RU0009029540",
            "3",
            10,
            0.01,
            "A",
            1000,
            "SUR",
            0.25,
            "1970-01-04",
            "SUR"
        ]);
        (universe, id, snapshot, row)
    }

    #[rstest::rstest]
    fn published_routes_reserve_execute_and_settle_exact_cash() {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_common::messages::execution::{
            CancelOrder, SubmitOrder,
            bond::{BondCommandClock, BondCommandLane, BondDaySession, BondExecutionCandidate},
        };
        use nautilus_core::UUID4;
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            events::OrderInitialized,
            financial::{CashAuthority, FinancialProjection, FinancialScope},
            identifiers::{AccountId, ClientId, ClientOrderId, PositionId, StrategyId, TraderId},
        };

        let (universe, id, snapshot, row) = settlement_fixture();
        let at = snapshot.available_at;
        let board = board(&row, at);
        let (bond, _) = universe
            .bond_settlement_mark(id, &snapshot, Decimal::from(99), &board)
            .unwrap();
        let publication = BondPublication::new(
            &bond,
            &board,
            &universe.current_book(),
            &snapshot.reference,
            Arc::new(()),
        )
        .unwrap();
        let account = AccountId::from("MOEX-001");
        let lane = BondCommandLane {
            scope: FinancialScope {
                dataset: "session".into(),
                environment: "sandbox".into(),
                account: account.to_string(),
            },
            trader_id: TraderId::from("TRADER-001"),
            strategy_id: StrategyId::from("BOND-001"),
            client_id: Some(ClientId::from("MOEX")),
        };
        let rub = Currency::RUB();
        let fee = ExactMoney {
            currency: rub,
            amount_nanos: 5,
        };
        let cash = ExactMoney {
            currency: rub,
            amount_nanos: 11_000_000_000_000,
        };
        let ledger = Rc::new(RefCell::new(
            FinancialProjection::new(lane.scope.clone(), CashAuthority::Calculated, vec![cash])
                .unwrap(),
        ));
        let routes = |ids: &[InstrumentId], fee| {
            universe.sandbox_bond_routes(ids, account, &ledger, &lane, fee, 10)
        };
        assert!(routes(&[id], fee).is_err());
        universe
            .bond_publications
            .lock()
            .unwrap()
            .insert(id, publication);
        assert!(routes(&[id, id], fee).is_err());
        assert!(
            routes(
                &[id],
                ExactMoney {
                    amount_nanos: -1,
                    ..fee
                }
            )
            .is_err()
        );
        let route = routes(&[id], fee).unwrap().pop().unwrap();
        assert!(route.evidence.day_schedule().is_none());
        let scheduled = |sessions| {
            universe.sandbox_bond_routes_with_sessions(
                &[id],
                account,
                &ledger,
                &lane,
                fee,
                10,
                sessions,
            )
        };
        let row = BondDaySession {
            instrument: id,
            opens_at: at,
            closes_at: (at.as_u64() + 10).into(),
            available_at: at,
            source_sha256: "a".repeat(64),
        };
        let dated = scheduled(vec![row.clone()]).unwrap();
        let schedule = dated[0].evidence.day_schedule().unwrap();
        assert_eq!(schedule.session(id, at).unwrap().closes_at, row.closes_at);
        assert!(schedule.session(id, row.closes_at).is_err());
        assert!(scheduled(vec![row.clone(), row.clone()]).is_err());
        assert!(
            scheduled(vec![BondDaySession {
                instrument: InstrumentId::from("OTHER.MOEX"),
                ..row
            }])
            .is_err()
        );
        let client_order_id = ClientOrderId::from("O-001");
        let init = OrderInitialized {
            trader_id: lane.trader_id,
            strategy_id: lane.strategy_id,
            instrument_id: id,
            client_order_id,
            order_side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: Quantity::from(10),
            price: Some(Price::from("100.00")),
            time_in_force: TimeInForce::Gtd,
            expire_time: Some((at.as_u64() + 100).into()),
            ts_event: at,
            ts_init: at,
            ..Default::default()
        };
        let submit = SubmitOrder::new(
            lane.trader_id,
            lane.client_id,
            lane.strategy_id,
            id,
            client_order_id,
            init,
            None,
            Some(PositionId::from("P-001")),
            None,
            UUID4::new(),
            at,
            None,
            None,
        );
        let evidence = &route.evidence;
        assert!(
            evidence
                .submission(&submit, (at.as_u64() - 1).into())
                .is_err()
        );
        let accepted = evidence.submission(&submit, at).unwrap();
        let preview = {
            use nautilus_common::{cache::Cache, clock::VirtualClock};
            use nautilus_model::{data::QuoteTick, enums::PriceType, instruments::InstrumentAny};
            use nautilus_portfolio::Portfolio;
            use nautilus_trading::strategy::PortfolioApi;

            let mut cache = Cache::default();
            cache
                .add_instrument(InstrumentAny::Bond(bond.clone()))
                .unwrap();
            let price = Price::from("100.00");
            let size = Quantity::from(10);
            cache
                .add_quote(QuoteTick::new(
                    id,
                    Price::from("99.00"),
                    price,
                    size,
                    size,
                    at,
                    at,
                ))
                .unwrap();
            let clock = Rc::new(RefCell::new(VirtualClock::new()));
            clock.borrow_mut().set_time(at);
            let portfolio = RefCell::new(Portfolio::new(
                clock.clone(),
                Rc::new(RefCell::new(cache)),
                None,
            ));
            portfolio
                .borrow()
                .bind_bond_order_evidence(account, id, lane.strategy_id, evidence);
            let handler = |operation: &mut dyn FnMut(&RefCell<Portfolio>)| operation(&portfolio);
            let api = PortfolioApi::from_handler(&handler);
            let ask = api.bond_clean_price(&id, PriceType::Ask, 10).unwrap();
            assert_eq!(ask, price);
            let preview = |strategy| {
                api.bond_order_requirements(id, account, strategy, OrderSide::Buy, size, ask)
            };
            assert!(preview(StrategyId::from("OTHER-001")).is_none());
            let expected = preview(lane.strategy_id).unwrap();
            assert_eq!(
                expected.settlement_ns,
                accepted.quote.settlement_at.as_u64()
            );
            assert_eq!(expected.fee_bound_nanos, fee.amount_nanos);
            assert_eq!(ledger.borrow().revision(), 0);
            clock.borrow_mut().set_time((at.as_u64() + 11).into());
            assert!(api.bond_clean_price(&id, PriceType::Ask, 10).is_none());
            assert!(preview(lane.strategy_id).is_none());
            expected
        };
        let mut projection = ledger.borrow_mut();
        let clock = BondCommandClock::next(&projection, at, accepted.source_sha256).unwrap();
        let reserve = lane
            .submit_event(
                &submit,
                &bond,
                &route.book,
                accepted.quote,
                accepted.fee_bound,
                &clock,
            )
            .unwrap();
        projection.apply(&route.book, reserve).unwrap();
        assert_eq!(
            projection.reserved_bond_order_cash(rub).unwrap(),
            10_002_500_000_005
        );
        assert_eq!(
            preview.cash_required_nanos,
            projection.reserved_bond_order_cash(rub).unwrap()
        );
        let key = lane.financial_order_id(id, client_order_id).unwrap();
        let reservation = projection.reserved_bond_order(&key).unwrap();
        let now = UnixNanos::from(at.as_u64() + 1);
        let execute = |now, quantity| {
            evidence.execution(&BondExecutionCandidate {
                instrument: id,
                client_order_id,
                reservation,
                clean_price: Price::from("99.00"),
                quantity,
                now,
            })
        };
        assert!(execute(now, Decimal::ONE).is_err());
        assert!(
            execute((at.as_u64() + 11).into(), Decimal::TEN)
                .unwrap()
                .is_none()
        );
        let fill = execute(now, Decimal::TEN).unwrap().unwrap();
        assert_eq!(
            execute(now, Decimal::TEN).unwrap().unwrap().trade_id,
            fill.trade_id
        );
        // Three equal fills in one clock tick still require distinct trade IDs.
        // The fixed fee belongs to the order, including when its last slice is canceled.
        assert!(evidence.partial_execution_enabled());
        let mut split = FinancialProjection::new(
            lane.scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency: rub,
                amount_nanos: 31_000_000_000_000,
            }],
        )
        .unwrap();
        let mut larger = submit;
        larger.order_init.quantity = Quantity::from(30);
        let admission = evidence.submission(&larger, at).unwrap();
        let clock = BondCommandClock::next(&split, at, admission.source_sha256).unwrap();
        let event = lane
            .submit_event(
                &larger,
                &bond,
                &route.book,
                admission.quote,
                admission.fee_bound,
                &clock,
            )
            .unwrap();
        split.apply(&route.book, event).unwrap();
        let mut trades = std::collections::HashSet::new();

        for slice in 0..3 {
            let reservation = split.reserved_bond_order(&key).unwrap();
            let execution = evidence
                .execution(&BondExecutionCandidate {
                    instrument: id,
                    client_order_id,
                    reservation,
                    clean_price: Price::from("99.00"),
                    quantity: Decimal::TEN,
                    now,
                })
                .unwrap()
                .unwrap();
            assert!(trades.insert(execution.trade_id));
            assert_eq!(
                execution.commission.amount_nanos,
                if slice == 0 { fee.amount_nanos } else { 0 }
            );
            let clock =
                BondCommandClock::next(&split, now, execution.source_sha256.clone()).unwrap();
            let event = lane
                .execution_slice_event(execution, (slice < 2).then_some(Decimal::TEN), &clock)
                .unwrap();
            split.apply(&route.book, event).unwrap();
        }
        assert!(split.reserved_bond_order(&key).is_none());
        assert_eq!(split.pending_bond_fills().count(), 3);
        split
            .advance_bond_deadline(&route.book, fill.quote.settlement_at)
            .unwrap();
        assert_eq!(split.balance(rub), Some(1_292_499_999_995));

        let mut publication = universe
            .bond_publications
            .lock()
            .unwrap()
            .remove(&id)
            .unwrap();
        let cancel = CancelOrder::new(
            lane.trader_id,
            lane.client_id,
            lane.strategy_id,
            id,
            client_order_id,
            None,
            UUID4::new(),
            now,
            None,
            None,
            None,
        );
        assert!(evidence.cancellation(&cancel).is_ok());
        assert!(execute(now, Decimal::TEN).is_err());
        publication.accrued = Decimal::ONE;
        universe
            .bond_publications
            .lock()
            .unwrap()
            .insert(id, publication);
        assert!(execute(now, Decimal::TEN).is_err());
        let settlement = fill.quote.settlement_at;
        let clock = BondCommandClock::next(&projection, now, fill.source_sha256).unwrap();
        let event = lane
            .execution_event(
                fill.command_id,
                id,
                client_order_id,
                fill.trade_id,
                fill.quote,
                fill.commission,
                &clock,
            )
            .unwrap();
        projection.apply(&route.book, event).unwrap();
        projection
            .advance_bond_deadline(&route.book, settlement)
            .unwrap();
        assert_eq!(projection.balance(rub), Some(1_097_499_999_995));
    }

    #[rstest::rstest]
    fn settlement_accrual_matches_all_three_sources_without_relabeling_today() {
        let (universe, id, snapshot, row) = settlement_fixture();
        let at = snapshot.available_at;
        let price = Decimal::from(99);
        let mark =
            |listing: &IssBondBoard| universe.bond_settlement_mark(id, &snapshot, price, listing);
        let (bond, quote) = mark(&board(&row, at)).unwrap();
        assert_eq!(
            quote.settlement_at.as_u64(),
            at.as_u64() + 2 * 86_400_000_000_000
        );
        assert_eq!(quote.trade_at, at);
        let amount = bond
            .consideration(
                &universe.current_book(),
                &quote,
                Decimal::TEN,
                QuantityUnit::Native,
            )
            .unwrap();
        assert_eq!(amount.dirty().unwrap().amount_nanos, 9_902_500_000_000);
        let publication = BondPublication::new(
            &bond,
            &board(&row, at),
            &universe.current_book(),
            &snapshot.reference,
            Arc::new(()),
        )
        .unwrap();
        let tick = QuoteTick::new(
            id,
            Price::from("98.00"),
            Price::from("99.00"),
            Quantity::from(20),
            Quantity::from(10),
            at,
            at,
        );
        let preview = |tick: &QuoteTick, side, size: i64, limit, fee, now| {
            publication.preview_limit(
                &bond,
                tick,
                side,
                Quantity::from(size),
                Price::from(limit),
                ExactMoney {
                    currency: Currency::RUB(),
                    amount_nanos: fee,
                },
                now,
                10,
            )
        };
        let buy = preview(&tick, OrderSide::Buy, 10, "100.00", 5, at)
            .unwrap()
            .unwrap();
        assert_eq!(buy.settlement_at, quote.settlement_at);
        assert_eq!(buy.price, tick.ask_price);
        assert_eq!(buy.consideration, amount);
        assert_eq!(
            buy.reservation.cash_required.amount_nanos,
            10_002_500_000_005
        );
        let sell = preview(&tick, OrderSide::Sell, 20, "97.00", 5, at)
            .unwrap()
            .unwrap();
        assert_eq!(sell.price, tick.bid_price);
        assert_eq!(sell.reservation.title_required, Decimal::from(20));
        assert_eq!(sell.reservation.cash_required.amount_nanos, 5);
        assert_eq!(
            sell.consideration.dirty().unwrap().amount_nanos,
            19_605_000_000_000
        );
        assert!(
            preview(&tick, OrderSide::Buy, 20, "100.00", 5, at)
                .unwrap()
                .is_none()
        );
        assert!(
            preview(&tick, OrderSide::Sell, 10, "99.00", 5, at)
                .unwrap()
                .is_none()
        );
        assert!(preview(&tick, OrderSide::Buy, 1, "99.00", 5, at).is_err());
        assert!(preview(&tick, OrderSide::Buy, 10, "99.00", -1, at).is_err());
        let mut stale = tick;
        stale.ts_event = (at.as_u64() - 11).into();
        assert!(preview(&stale, OrderSide::Buy, 10, "99.00", 5, at).is_err());
        stale.ts_event = at;
        stale.ts_init = (at.as_u64() + 1).into();
        assert!(preview(&stale, OrderSide::Buy, 10, "99.00", 5, at).is_err());
        let value = |now: u64, budget| {
            publication.valuation(&bond, price, Decimal::TEN, now.into(), budget)
        };
        assert_eq!(value(at.as_u64() + 1, 1).unwrap(), amount);
        assert!(value(at.as_u64(), 0).is_err());
        assert!(value(at.as_u64() - 1, 1).is_err());
        assert!(value(at.as_u64() + 2, 1).is_err());
        assert!(value(at.as_u64() + 120_000_000_001, u64::MAX).is_err());
        assert!(!publication.supersedes(&publication));
        let mut later = snapshot.clone();
        let next = UnixNanos::from(at.as_u64() + 1);
        later.started_at = next;
        later.reference_at = next;
        later.available_at = next;
        let (replacement, _) = universe
            .bond_settlement_mark(id, &later, price, &board(&row, next))
            .unwrap();
        assert!(
            publication
                .valuation(&replacement, price, Decimal::TEN, next, 10)
                .is_err()
        );
        let newer = BondPublication::new(
            &replacement,
            &board(&row, next),
            &universe.current_book(),
            &later.reference,
            Arc::new(()),
        )
        .unwrap();
        assert!(newer.supersedes(&publication));
        assert!(!publication.supersedes(&newer));
        assert!(universe.bond_mark(id, &snapshot, price).is_err());
        assert!(mark(&board(&row, (at.as_u64() + 1).into())).is_err());
        for (column, replacement) in [
            (0, json!("OTHER")),
            (2, json!("RU0009029557")),
            (4, json!(20)),
            (5, json!(0.02)),
            (7, json!(999)),
            (8, json!("USD")),
            (9, json!(0.24)),
            (10, json!("1970-01-03")),
            (10, json!("1970-01-01")),
            (11, json!("USD")),
        ] {
            let mut changed = row.clone();
            changed[column] = replacement;
            assert!(mark(&board(&changed, at)).is_err());
        }
    }

    #[rstest::rstest]
    fn foreign_bond_calendar_requires_exact_iss_conversion_and_bounded_fx() {
        let (base, id, mut snapshot) = bond_snapshot();
        let at = snapshot.available_at;
        snapshot.started_at = at;
        snapshot.reference_at = at;
        let reference = &mut snapshot.reference["instrument"];
        reference["nominal"]["currency"] = json!("usd");
        // Moscow midnight on the settlement date coincides with maturity.
        reference["maturityDate"] = json!("1970-12-31T21:00:00Z");
        reference["aciValue"] = json!({"currency":"usd","units":"2"});
        let mut terms = base.current_book().resolve(id, at, at).unwrap().clone();
        terms.money.quotation = QuoteConvention::CleanPercent {
            nominal: Decimal::from(1000),
            nominal_currency: Currency::USD(),
            nominal_fx: Some(Decimal::new(9025, 2)),
        };
        terms.effective_to = Some((at.as_u64() + 1).into());
        let provider = TBankInstrumentUniverse::from_listings_with_bond_terms(
            &[(InstrumentFamily::Bond, reference.clone())],
            at,
            vec![terms],
        )
        .unwrap();
        let calendar = &mut snapshot.calendar["accruedInterests"][0];
        calendar["date"] = json!("1970-01-03T00:00:00Z");
        calendar["value"] = json!({"units":"2"});
        let mut row = json!([
            "SBER",
            "TQBR",
            "RU0009029540",
            "3",
            10,
            0.01,
            "A",
            1000,
            "USD",
            180.5,
            "1970-01-03",
            "SUR"
        ]);
        let price = Decimal::from(99);
        let value = |s: &BondAccrualSnapshot, row: &Value| {
            provider.bond_fx_valuation(id, s, price, Decimal::TEN, &board(row, at))
        };
        let amounts = value(&snapshot, &row).unwrap();
        assert_eq!(amounts.accrued.amount_nanos, 1_805_000_000_000);
        assert_eq!(amounts.dirty().unwrap().amount_nanos, 895_280_000_000_000);
        let listing = board(&row, at);
        let reconciled = provider
            .reconcile_accrual(id, &snapshot, price, Some(&listing))
            .unwrap();
        let bond = &reconciled.bond;
        let stale = BondPublication::new(
            bond,
            &listing,
            &reconciled.book,
            &snapshot.reference,
            Arc::new(()),
        )
        .unwrap();
        assert!(
            stale
                .valuation(bond, price, Decimal::TEN, at, u64::MAX)
                .is_err()
        );
        let mut current = reconciled.book.resolve(id, at, at).unwrap().clone();
        current.available_at = (at.as_u64() - 2).into();
        let book = Arc::new(TermsBook::new(vec![current]).unwrap());
        let publication =
            BondPublication::new(bond, &listing, &book, &snapshot.reference, Arc::new(())).unwrap();
        assert!(
            publication
                .valuation(bond, price, Decimal::TEN, at, 1)
                .is_err()
        );
        let value_at =
            |time| publication.valuation(bond, price, Decimal::TEN, time, 120_000_000_000);
        assert_eq!(value_at(at).unwrap(), amounts);
        assert!(value_at((at.as_u64() + 1).into()).is_err());
        assert!(
            publication
                .valuation(bond, Decimal::ZERO, Decimal::TEN, at, 120_000_000_000)
                .is_err()
        );
        assert!(
            provider
                .bond_settlement_mark(id, &snapshot, price, &board(&row, at))
                .is_err()
        );
        let mut expired = snapshot.clone();
        expired.available_at = (at.as_u64() + 1).into();
        assert!(value(&expired, &row).is_err());
        row[9] = json!(180.499999999);
        assert!(value(&snapshot, &row).is_err());
        row[9] = json!(180.5);
        row[10] = json!("1971-01-01");
        snapshot.calendar["accruedInterests"][0]["date"] = json!("1971-01-01T00:00:00Z");
        assert!(value(&snapshot, &row).is_err());
    }

    #[tokio::test]
    async fn rub_board_refresh_retains_principal_policy_and_rejects_missing_schedule() {
        let (mut universe, id, snapshot) = bond_snapshot();
        let at = snapshot.available_at;
        let row = json!([
            "SBER",
            "TQBR",
            "RU0009029540",
            "3",
            10,
            0.01,
            "A",
            1000,
            "SUR",
            0,
            "1970-01-03",
            "SUR"
        ]);
        let boards = HashMap::from([("TQBR".to_owned(), board(&row, at))]);
        let verified = universe
            .archived_reference(id, snapshot.reference, at)
            .unwrap();
        let client = TBankClient::new(Environment::Sandbox, "fixture".into(), 1).unwrap();

        for principal in [
            RubPrincipal::Unchanged,
            RubPrincipal::Indexed,
            RubPrincipal::IndexedSchedule {
                payments_sha256: "c".repeat(64),
            },
            RubPrincipal::Amortization {
                payments_sha256: "a".repeat(64),
            },
        ] {
            universe.iss_rub_bonds.insert(id, principal.clone());
            let saved = universe.snapshot_json().unwrap();
            let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
            let combined =
                TBankInstrumentUniverse::from_catalogs(&[(&restored, Some(&[id]))]).unwrap();
            assert_eq!(combined.snapshot_json().unwrap(), saved);
            assert_eq!(combined.iss_rub_bonds[&id], principal);
            let book = combined.current_book();
            assert!(
                combined
                    .check_refresh_accrual(&client, &HashMap::new(), &verified, &book)
                    .await
                    .is_err()
            );
            let result = combined
                .check_refresh_accrual(&client, &boards, &verified, &book)
                .await;

            if principal == RubPrincipal::Unchanged {
                result.unwrap();
            } else {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("principal schedule changed")
                );
            }
            assert_eq!(combined.snapshot_json().unwrap(), saved);
        }
    }

    #[tokio::test]
    async fn board_fx_refresh_rechecks_issuance_after_catalog_restore() {
        let (base, id, mut snapshot) = bond_snapshot();
        let at = snapshot.available_at;
        let reference = &mut snapshot.reference["instrument"];
        reference["nominal"]["currency"] = json!("usd");
        reference["aciValue"] = json!({"currency":"usd","units":"2"});
        let mut terms = base.current_book().resolve(id, at, at).unwrap().clone();
        terms.money.quotation = QuoteConvention::CleanPercent {
            nominal: Decimal::from(1000),
            nominal_currency: Currency::USD(),
            nominal_fx: Some(Decimal::new(9025, 2)),
        };
        terms.effective_to = Some((at.as_u64() + 1).into());
        let mut provider = TBankInstrumentUniverse::from_listings_with_bond_terms(
            &[(InstrumentFamily::Bond, reference.clone())],
            at,
            vec![terms],
        )
        .unwrap();
        let plain = provider.snapshot_json().unwrap();
        assert!(!plain.contains("iss_fx_bonds"));
        let client = TBankClient::new(Environment::Sandbox, "fixture".into(), 1).unwrap();
        let verified = provider
            .archived_reference(id, snapshot.reference.clone(), at)
            .unwrap();
        let empty = HashMap::new();
        provider
            .check_refresh_accrual(&client, &empty, &verified, &provider.current_book())
            .await
            .unwrap();

        provider.iss_fx_bonds.insert(id);
        let combined = TBankInstrumentUniverse::from_catalogs(&[(&provider, Some(&[id]))]).unwrap();
        let saved = combined.snapshot_json().unwrap();
        let restored = TBankInstrumentUniverse::from_snapshot_json(&saved).unwrap();
        assert_eq!(restored.snapshot_json().unwrap(), saved);
        assert!(restored.iss_fx_bonds.contains(&id));
        let book = restored.current_book();
        assert!(
            restored
                .check_refresh_accrual(&client, &empty, &verified, &book)
                .await
                .is_err()
        );
        let row = json!([
            "SBER",
            "TQBR",
            "RU0009029540",
            "3",
            10,
            0.01,
            "A",
            1000,
            "USD",
            180.5,
            "1970-01-03",
            "SUR"
        ]);
        let boards = HashMap::from([("TQBR".to_owned(), board(&row, at))]);
        restored
            .check_refresh_accrual(&client, &boards, &verified, &book)
            .await
            .unwrap();

        for (index, replacement) in [
            (7, json!(999)),
            (8, json!("EUR")),
            (9, json!(180.49)),
            (10, json!("1970-01-01")),
        ] {
            let mut changed = row.clone();
            changed[index] = replacement;
            let bad = HashMap::from([("TQBR".to_owned(), board(&changed, at))]);
            assert!(
                restored
                    .check_refresh_accrual(&client, &bad, &verified, &book)
                    .await
                    .is_err()
            );
        }
        assert_eq!(restored.snapshot_json().unwrap(), saved);
        let source = &boards["TQBR"];
        source
            .check_refresh_time((at.as_u64() + 120_000_000_000).into())
            .unwrap();
        assert!(
            source
                .check_refresh_time((at.as_u64() + 120_000_000_001).into())
                .is_err()
        );
        assert!(source.check_refresh_time((at.as_u64() - 1).into()).is_err());
        assert!(
            board(&row, (at.as_u64() - 1).into())
                .check_refresh_time(at)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn foreign_zero_requires_dated_amount_and_percentage() {
        let row = json!([
            "SBER",
            "TQBR",
            "RU0009029540",
            "3",
            10,
            0.01,
            "A",
            1000,
            "USD",
            0,
            "1970-01-03",
            "SUR"
        ]);
        let source = board(&row, 10_u64.into());
        let listing = &source.listings()[0];
        let calendar = json!({"accruedInterests":[{
            "date":"1970-01-03T00:00:00Z",
            "nominal":{"units":"1000"},
            "value":{"units":"0","nano":0},
            "valuePercent":{"units":"0","nano":0}
        }]});
        confirm_zero_calendar(listing, &calendar).unwrap();
        for (field, invalid) in [
            ("date", json!("1970-01-02T00:00:00Z")),
            ("nominal", json!({"units":"999"})),
            ("nominal", json!({"units":"1000","currency":"rub"})),
            ("value", json!({"units":"0","nano":1})),
            ("value", json!({"units":"0","nano":0,"currency":"eur"})),
            ("valuePercent", json!({"units":"0"})),
            ("valuePercent", json!({"units":"0","nano":1})),
            ("valuePercent", Value::Null),
        ] {
            let mut changed = calendar.clone();
            changed["accruedInterests"][0][field] = invalid;
            assert!(confirm_zero_calendar(listing, &changed).is_err());
        }
        let mut conflict = listing.clone();
        conflict.accrued = Decimal::ONE;
        assert!(confirm_zero_calendar(&conflict, &calendar).is_err());
    }

    #[rstest::rstest]
    fn blank_currency_requires_explicit_zero_and_independent_rub_confirmation() {
        let (universe, id, mut snapshot) = bond_snapshot();
        let at = snapshot.available_at;
        snapshot.started_at = at;
        snapshot.reference_at = at;
        let row = json!([
            "SBER",
            "TQBR",
            "RU0009029540",
            "3",
            10,
            0.01,
            "A",
            1000,
            "SUR",
            0,
            "1970-01-02",
            "SUR"
        ]);
        let source = board(&row, at);
        let price = Decimal::ONE_HUNDRED;
        let zero = json!({"currency":"","units":"0","nano":0});
        snapshot.reference["instrument"]["aciValue"] = zero.clone();
        let mark = |s: &BondAccrualSnapshot| universe.bond_settlement_mark(id, s, price, &source);
        assert!(mark(&snapshot).is_ok());
        assert!(universe.bond_mark(id, &snapshot, price).is_err());
        assert!(
            reference_accrual(
                &zero,
                Currency::USD(),
                Currency::RUB(),
                Some(Decimal::ONE),
                Some(Decimal::ZERO)
            )
            .is_err()
        );

        for v in [
            json!({"currency":"usd","units":"0","nano":0}),
            json!({"currency":"","units":"0","nano":1}),
            json!({"currency":"","units":"0"}),
            json!({"units":"0","nano":0}),
        ] {
            let mut bad = snapshot.clone();
            bad.reference["instrument"]["aciValue"] = v;
            assert!(mark(&bad).is_err());
        }
        let mut changed = row;
        changed[9] = json!(0.01);
        assert!(
            universe
                .bond_settlement_mark(id, &snapshot, price, &board(&changed, at))
                .is_err()
        );
        snapshot.calendar["accruedInterests"][0]["value"]["nano"] = json!(1);
        assert!(mark(&snapshot).is_err());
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

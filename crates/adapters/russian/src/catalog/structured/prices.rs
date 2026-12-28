//! Dated structured note observations. Keep unavailable or expired quotes
//! inspectable without publishing them to the native price cache.

use std::collections::{HashMap, HashSet};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::{UnixNanos, datetime::try_datetime_to_unix_nanos};
use nautilus_model::{
    data::InstrumentClose,
    enums::InstrumentCloseType,
    financial::{
        DatedTerms, ExactMoney, PublishedBondQuote, QuantityUnit, QuoteConvention, TermsBook,
    },
    identifiers::{InstrumentId, Symbol},
    instruments::Bond,
    types::Price,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};

use super::StructuredNote;
use crate::{
    common::{receipt_time, segment},
    market::MarketLastPrice,
    subscriptions::snapshot::MAX_SNAPSHOT_BATCH,
    tbank::{Quotation, TBankClient},
};

/// Broker price method, independent of the listing venue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NotePriceSource {
    Last,
    Close,
}

/// Raw evidence for one UID. Use the checked conversions at decision time.
#[derive(Clone, Debug)]
pub struct StructuredNotePrice {
    note: StructuredNote,
    instrument_id: InstrumentId,
    source: NotePriceSource,
    observation: Option<(Decimal, UnixNanos)>,
    received_at: UnixNanos,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WirePrice {
    instrument_uid: String,
    ticker: String,
    class_code: String,
    figi: String,
    price: Option<Quotation>,
    time: Option<Timestamp>,
    last_price_type: Option<String>,
}

impl StructuredNote {
    /// Local data identifier, independent of exchange aliases or shared ISINs.
    ///
    /// # Errors
    /// Returns an error if the UID is invalid.
    pub fn instrument_id(&self) -> anyhow::Result<InstrumentId> {
        segment(&self.uid)?;
        Ok(format!("{}.TBANK_NOTE", self.uid).parse()?)
    }
}

fn validate_notes(notes: &[StructuredNote]) -> anyhow::Result<()> {
    anyhow::ensure!(!notes.is_empty(), "empty structured note selection");
    let mut ids = HashSet::new();

    for note in notes {
        anyhow::ensure!(
            ids.insert(note.instrument_id()?),
            "duplicate structured note request"
        );
    }
    Ok(())
}

impl StructuredNotePrice {
    /// Replay one captured response in request order at its original receipt time.
    /// The caller must supply the matching, independently retained reference terms.
    ///
    /// # Errors
    /// Returns an error if identities, price sources, row coverage or times conflict.
    pub fn from_response(
        notes: &[StructuredNote],
        source: NotePriceSource,
        response: Value,
        received_at: UnixNanos,
    ) -> anyhow::Result<Vec<Self>> {
        validate_notes(notes)?;
        let rows = Self::decode(notes, source, response)?;
        anyhow::ensure!(
            received_at.as_u64() > 0
                && rows
                    .iter()
                    .all(|row| row.ts_event().is_none_or(|t| t <= received_at)),
            "invalid structured note receipt time"
        );
        Ok(rows
            .into_iter()
            .map(|row| Self { received_at, ..row })
            .collect())
    }

    fn decode(
        notes: &[StructuredNote],
        source: NotePriceSource,
        mut response: Value,
    ) -> anyhow::Result<Vec<Self>> {
        let (key, other) = match source {
            NotePriceSource::Last => ("lastPrices", "closePrices"),
            NotePriceSource::Close => ("closePrices", "lastPrices"),
        };
        anyhow::ensure!(
            response.get(other).is_none(),
            "conflicting structured note price sources"
        );
        let wire: Vec<WirePrice> = serde_json::from_value(
            response
                .get_mut(key)
                .context("missing structured note price rows")?
                .take(),
        )?;
        anyhow::ensure!(
            wire.len() == notes.len(),
            "incomplete structured note prices"
        );
        let mut rows = HashMap::new();

        for row in wire {
            anyhow::ensure!(
                rows.insert(row.instrument_uid.clone(), row).is_none(),
                "duplicate structured note price UID"
            );
        }
        let mut prices = Vec::with_capacity(notes.len());
        for note in notes {
            let row = rows
                .remove(&note.uid)
                .context("missing structured note price UID")?;
            anyhow::ensure!(
                row.figi == note.figi
                    && row.ticker == note.ticker
                    && row.class_code == note.class_code,
                "structured note price identity mismatch"
            );
            let expected = match source {
                NotePriceSource::Last if row.price.is_some() => Some("LAST_PRICE_EXCHANGE"),
                NotePriceSource::Last => Some("LAST_PRICE_UNSPECIFIED"),
                NotePriceSource::Close => None,
            };
            anyhow::ensure!(
                row.last_price_type.as_deref() == expected,
                "invalid structured note price source"
            );
            let observation = match (row.price, row.time) {
                (Some(price), Some(time)) => {
                    let value = price.decimal()?;
                    let at = try_datetime_to_unix_nanos(time)?;
                    anyhow::ensure!(
                        value > Decimal::ZERO && at.as_u64() > 0,
                        "invalid structured note price or time"
                    );
                    Some((value, at))
                }
                (None, None) => None,
                _ => anyhow::bail!("incomplete structured note price and time"),
            };
            prices.push(Self {
                note: note.clone(),
                instrument_id: note.instrument_id()?,
                source,
                observation,
                received_at: UnixNanos::default(),
            });
        }
        Ok(prices)
    }

    #[must_use]
    pub fn uid(&self) -> &str {
        &self.note.uid
    }

    #[must_use]
    pub fn instrument_id(&self) -> InstrumentId {
        self.instrument_id
    }

    #[must_use]
    pub fn source(&self) -> NotePriceSource {
        self.source
    }

    /// Reported quotation in original units, including stale observations.
    #[must_use]
    pub fn reported_price(&self) -> Option<Decimal> {
        self.observation.map(|(price, _)| price)
    }

    #[must_use]
    pub fn ts_event(&self) -> Option<UnixNanos> {
        self.observation.map(|(_, at)| at)
    }

    #[must_use]
    pub fn received_at(&self) -> UnixNanos {
        self.received_at
    }

    fn checked(&self, at: UnixNanos, max_age_ns: u64) -> anyhow::Result<(Price, UnixNanos)> {
        let (value, event) = self
            .observation
            .context("structured note price unavailable")?;
        anyhow::ensure!(
            max_age_ns > 0
                && event <= self.received_at
                && self.received_at <= at
                && at.as_u64() - event.as_u64() <= max_age_ns,
            "stale or unseen structured note price"
        );
        let start = self
            .note
            .placement_ns
            .context("unknown structured note placement")?;
        anyhow::ensure!(
            start <= event && at < self.note.maturity_ns,
            "structured note outside lifetime"
        );
        let tick = self
            .note
            .price_increment
            .context("unknown structured note price increment")?;
        anyhow::ensure!(
            tick > Decimal::ZERO && value.checked_rem(tick) == Some(Decimal::ZERO),
            "invalid structured note price increment"
        );
        let price = Price::from_decimal_dp(value, u8::try_from(tick.normalize().scale())?)?;
        anyhow::ensure!(price.as_decimal() == value, "inexact structured note price");
        Ok((price, event))
    }

    fn valuation_terms<'a>(
        &self,
        book: &'a TermsBook,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<(Decimal, UnixNanos, &'a DatedTerms)> {
        let (price, event) = self.checked(at, max_age_ns)?;
        let terms = book.resolve(self.instrument_id, event, event)?;
        let end = at
            .as_u64()
            .checked_add(1)
            .context("invalid note valuation time")?;
        let visible = book.require_coverage(self.instrument_id, event, end.into(), at)?;
        anyhow::ensure!(
            visible.len() == 1 && visible[0].id == terms.id,
            "structured note terms changed after observation"
        );
        let money = terms.money;
        anyhow::ensure!(
            money.currency.code.as_str() == self.note.currency
                && money.lot_size == Decimal::from(self.note.lot_size)
                && money.quantity_increment == Decimal::ONE
                && Some(money.price_increment) == self.note.price_increment,
            "structured note terms disagree with listing"
        );

        match money.quotation {
            QuoteConvention::CurrencyPerUnit => {}
            QuoteConvention::CleanPercent {
                nominal,
                nominal_currency,
                nominal_fx,
            } => {
                anyhow::ensure!(
                    Some(nominal) == self.note.nominal
                        && nominal > Decimal::ZERO
                        && nominal_currency == money.currency
                        && nominal_fx.is_none(),
                    "structured note nominal mismatch"
                );
            }
            _ => anyhow::bail!("unsupported structured note quotation"),
        }
        Ok((price.as_decimal(), event, terms))
    }

    /// Value a signed number of individual notes using independently published
    /// quotation terms. Excludes accrual, conditional payouts, fees and FX.
    ///
    /// # Errors
    /// Returns an error if price or terms are unavailable, inconsistent, stale
    /// or cannot be converted to exact currency nanounits.
    pub fn valuation(
        &self,
        book: &TermsBook,
        quantity: Decimal,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<ExactMoney> {
        let (price, _, terms) = self.valuation_terms(book, at, max_age_ns)?;
        terms
            .money
            .consideration(price, quantity, QuantityUnit::Native)
    }

    /// Bind a clean-percent debt issue to a native bond and a separately
    /// authenticated accrual quote for the same valuation time. This does
    /// not model conditional payments or confer execution permission.
    ///
    /// # Errors
    /// Returns an error if the quote conflicts with the observed price, terms
    /// change before settlement or the native bond rejects the evidence.
    pub fn bond_mark(
        &self,
        book: &TermsBook,
        quote: &PublishedBondQuote,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Bond> {
        let (price, event, terms) = self.valuation_terms(book, at, max_age_ns)?;
        anyhow::ensure!(
            quote.instrument == self.instrument_id
                && quote.trade_at == at
                && quote.clean_percent == price
                && quote.terms_id == terms.id
                && quote.settlement_at >= at
                && quote.settlement_at < self.note.maturity_ns,
            "structured note settlement quote mismatch"
        );

        if quote.settlement_at > at {
            let end = UnixNanos::from(quote.settlement_at.as_u64() + 1);
            anyhow::ensure!(
                book.require_coverage(self.instrument_id, at, end, at)?
                    .len()
                    == 1,
                "structured note terms changed before settlement"
            );
        }
        let bond = Bond::new(
            self.instrument_id,
            Symbol::new_checked(&self.note.ticker)?,
            self.note
                .placement_ns
                .context("unknown structured note placement")?,
            self.note.maturity_ns,
            event,
            at,
            u8::try_from(terms.money.price_increment.normalize().scale())?,
            book,
        )?
        .with_isin(&self.note.isin)?;
        bond.consideration(book, quote, bond.lot_size(), QuantityUnit::Native)?;
        Ok(bond)
    }

    /// Convert a fresh exchange observation to a native last price.
    ///
    /// # Errors
    /// Returns an error if the source, tick, trading lifetime or age check fails.
    pub fn last_price(&self, at: UnixNanos, max_age_ns: u64) -> anyhow::Result<MarketLastPrice> {
        anyhow::ensure!(
            self.source == NotePriceSource::Last,
            "expected structured note last price"
        );
        let (price, ts_event) = self.checked(at, max_age_ns)?;
        Ok(MarketLastPrice {
            instrument: self.instrument_id,
            price,
            ts_event,
            ts_init: self.received_at,
        })
    }

    /// Convert a fresh closing observation to a native session close.
    ///
    /// # Errors
    /// Returns an error if the source, tick, trading lifetime or age check fails.
    pub fn session_close(&self, at: UnixNanos, max_age_ns: u64) -> anyhow::Result<InstrumentClose> {
        anyhow::ensure!(
            self.source == NotePriceSource::Close,
            "expected structured note close"
        );
        let (price, event) = self.checked(at, max_age_ns)?;
        Ok(InstrumentClose::new(
            self.instrument_id,
            price,
            InstrumentCloseType::EndOfSession,
            event,
            self.received_at,
        ))
    }
}

impl TBankClient {
    /// Read structured note observations in request order with per-batch receipts.
    ///
    /// # Errors
    /// Returns an error if any request fails, a row is missing or identities conflict.
    pub async fn structured_note_prices(
        &self,
        notes: &[StructuredNote],
        source: NotePriceSource,
    ) -> anyhow::Result<Vec<StructuredNotePrice>> {
        validate_notes(notes)?;
        let mut prices = Vec::with_capacity(notes.len());
        for group in notes.chunks(MAX_SNAPSHOT_BATCH) {
            let (method, body) = match source {
                NotePriceSource::Last => (
                    "GetLastPrices",
                    json!({"instrumentId":group.iter().map(|n|&n.uid).collect::<Vec<_>>(),"lastPriceType":"LAST_PRICE_EXCHANGE"}),
                ),
                NotePriceSource::Close => (
                    "GetClosePrices",
                    json!({"instruments":group.iter().map(|n|json!({"instrumentId":n.uid})).collect::<Vec<_>>()}),
                ),
            };
            let response = self.post("MarketDataService", method, body).await?;
            let rows = StructuredNotePrice::decode(group, source, response)?;
            let latest = rows
                .iter()
                .filter_map(StructuredNotePrice::ts_event)
                .max()
                .unwrap_or_default();
            let received_at = receipt_time(latest).await?;
            prices.extend(
                rows.into_iter()
                    .map(|row| StructuredNotePrice { received_at, ..row }),
            );
        }
        Ok(prices)
    }
}

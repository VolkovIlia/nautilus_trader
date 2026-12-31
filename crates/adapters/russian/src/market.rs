//! Direct T-Bank market snapshots and recent anonymized trades.
//!
//! REST snapshots do not establish stream continuity. The venue does not expose
//! stable trade IDs. The data client assigns local historical observation IDs.
//! Prices remain in the instrument's quote units.

mod trades;

use std::{
    collections::{HashMap, HashSet},
    fmt::Display,
    future::Future,
    num::NonZeroU64,
};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::{
    UnixNanos, datetime::try_datetime_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_model::{
    data::{
        BookOrder, InstrumentClose, InstrumentStatus, OrderBookDeltas, OrderBookDepth, QuoteTick,
        TradeTick, status::OrderEntryPermissions,
    },
    enums::{BookType, InstrumentCloseType, MarketStatusAction, OrderSide, RecordFlag},
    financial::TermsBook,
    identifiers::InstrumentId,
    orderbook::OrderBook,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
pub(crate) use trades::validate_window as validate_trade_window;

use crate::{
    BarMapping,
    common::{ReplayAvailability, segment},
    data::HistoricalCachePolicy,
    orders::OrderInstruction,
    subscriptions::snapshot::MAX_SNAPSHOT_BATCH,
    tbank::{Quotation, TBankClient, integer},
};

/// Verified binding of one native instrument to a T-Bank instrument UID.
/// The caller supplies current, sourced precision and lot size.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct MarketMapping {
    pub instrument: InstrumentId,
    pub uid: String,
    pub price_precision: u8,
    pub size_precision: u8,
    pub lot_size: u32,
}

impl MarketMapping {
    /// Builds the same mapping used by the historical client. A FIGI alias
    /// is insufficient: snapshot response identity must match the configured UID.
    pub(crate) fn from_bar(mapping: BarMapping, uid: &str) -> anyhow::Result<Self> {
        let result = Self {
            instrument: mapping.bar_type.instrument_id(),
            uid: uid.to_owned(),
            price_precision: mapping.price_precision,
            size_precision: mapping.size_precision,
            lot_size: mapping
                .volume_multiplier
                .normalize()
                .to_string()
                .parse()
                .context("market lot size must be a positive u32")?,
        };
        result.validate()?;
        Ok(result)
    }

    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        segment(&self.uid)?;
        anyhow::ensure!(self.lot_size > 0, "market lot size must be positive");
        Ok(())
    }

    pub(crate) fn identity(&self, uid: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            uid == self.uid,
            "T-Bank response UID does not match configured instrument"
        );
        Ok(())
    }

    pub(crate) fn trade_values(
        &self,
        price: Decimal,
        lots: i64,
        event: UnixNanos,
        terms: Option<&TermsBook>,
    ) -> anyhow::Result<(Price, Quantity)> {
        let units = self.units_at(event, terms)?;
        anyhow::ensure!(
            units.on_grid(price),
            "trade price is off published tick grid"
        );
        units.convert(price, lots)
    }

    pub(crate) fn units_at(
        &self,
        event: UnixNanos,
        terms: Option<&TermsBook>,
    ) -> anyhow::Result<MarketUnits> {
        let mut units = MarketUnits {
            lot_size: self.lot_size,
            price_precision: self.price_precision,
            size_precision: self.size_precision,
            tick: None,
        };

        if let Some(book) = terms {
            let money = book.resolve(self.instrument, event, event)?.money;
            let lot = money.lot_size.normalize();
            anyhow::ensure!(lot.scale() == 0, "invalid dated trade lot size");
            units.lot_size =
                u32::try_from(lot.mantissa()).context("invalid dated trade lot size")?;
            units.price_precision = self
                .price_precision
                .max(u8::try_from(money.price_increment.normalize().scale())?);
            units.size_precision = self
                .size_precision
                .max(u8::try_from(money.quantity_increment.normalize().scale())?);
            units.tick = Some(money.price_increment);
        }
        Ok(units)
    }

    fn price(&self, value: &Quotation) -> anyhow::Result<Price> {
        self.price_decimal(value.decimal()?)
    }

    fn snapshot_price(
        &self,
        value: &Quotation,
        event: UnixNanos,
        terms: Option<&TermsBook>,
    ) -> anyhow::Result<Price> {
        let units = self.units_at(event, terms)?;
        let price = value.decimal()?;
        anyhow::ensure!(
            units.on_grid(price),
            "snapshot price is off published tick grid"
        );
        Self::checked_price(price, units.price_precision)
    }

    pub(crate) fn price_decimal(&self, decimal: Decimal) -> anyhow::Result<Price> {
        Self::checked_price(decimal, self.price_precision)
    }

    fn checked_price(decimal: Decimal, precision: u8) -> anyhow::Result<Price> {
        let price = Price::from_decimal_dp(decimal, precision)?;
        anyhow::ensure!(
            price.as_decimal() == decimal,
            "price precision would lose information"
        );
        Ok(price)
    }

    fn checked_quantity(lots: i64, lot_size: u32, precision: u8) -> anyhow::Result<Quantity> {
        let lots = u64::try_from(lots).context("negative market quantity")?;
        anyhow::ensure!(lots > 0, "market level or trade has zero quantity");
        let units = lots
            .checked_mul(u64::from(lot_size))
            .context("market quantity overflow")?;
        let value = Decimal::from(units);
        let quantity = Quantity::from_decimal_dp(value, precision)?;
        anyhow::ensure!(
            quantity.as_decimal() == value,
            "quantity precision would lose information"
        );
        Ok(quantity)
    }
}

// Resolve once for the complete image, including an empty book.
#[derive(Clone, Copy, Debug)]
pub(crate) struct MarketUnits {
    lot_size: u32,
    price_precision: u8,
    size_precision: u8,
    tick: Option<Decimal>,
}

impl MarketUnits {
    fn on_grid(self, price: Decimal) -> bool {
        self.tick
            .is_none_or(|tick| price.checked_rem(tick) == Some(Decimal::ZERO))
    }

    fn convert(self, price: Decimal, lots: i64) -> anyhow::Result<(Price, Quantity)> {
        Ok((
            MarketMapping::checked_price(price, self.price_precision)?,
            MarketMapping::checked_quantity(lots, self.lot_size, self.size_precision)?,
        ))
    }

    pub(crate) fn level(
        self,
        side: OrderSide,
        price: Decimal,
        lots: i64,
    ) -> anyhow::Result<BookOrder> {
        anyhow::ensure!(self.on_grid(price), "book price is off published tick grid");
        let (price, size) = self.convert(price, lots)?;
        Ok(BookOrder::new(side, price, size, 0))
    }
}

/// Native depth and optional two-sided quote from the same source snapshot.
#[derive(Clone, Debug)]
pub struct MarketSnapshot {
    pub depth: OrderBookDepth,
    pub quote: Option<QuoteTick>,
}

impl MarketSnapshot {
    pub(crate) fn check_age(&self, limit: Option<NonZeroU64>) -> anyhow::Result<()> {
        if let Some(limit) = limit {
            let age = self
                .depth
                .ts_init
                .as_u64()
                .checked_sub(self.depth.ts_event.as_u64())
                .context("book event after receipt")?;
            anyhow::ensure!(
                age <= limit.get(),
                "stale T-Bank order book for {}: age={age}ns, limit={limit}ns",
                self.depth.instrument_id
            );
        }
        Ok(())
    }

    /// Converts the complete observed depth into a single native L2 snapshot batch.
    /// No intermediate price changes or exchange sequence numbers are inferred.
    ///
    /// # Errors
    /// Returns an error if the depth cannot be applied to the book.
    pub fn to_deltas(&self) -> anyhow::Result<OrderBookDeltas> {
        let mut book = OrderBook::new(self.depth.instrument_id, BookType::L2_MBP);
        book.apply_depth(&self.depth)?;
        Ok(book.to_deltas(self.depth.ts_event, self.depth.ts_init))
    }
}

/// Explicit exchange last price, not a fabricated trade.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MarketLastPrice {
    pub instrument: InstrumentId,
    pub price: Price,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

/// Provider direction, without inferring an aggressor where it is unavailable.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, serde::Serialize)]
pub enum TradeDirection {
    #[serde(rename = "TRADE_DIRECTION_BUY")]
    Buy,
    #[serde(rename = "TRADE_DIRECTION_SELL")]
    Sell,
    #[serde(rename = "TRADE_DIRECTION_UNSPECIFIED")]
    Unspecified,
}

/// An anonymous source trade, preserving order and multiplicity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AnonymousTrade {
    pub instrument: InstrumentId,
    pub price: Price,
    pub quantity: Quantity,
    pub direction: Option<TradeDirection>,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

/// Source trading permissions. Unknown flag values are not inferred as true.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct TradingStatus {
    pub instrument: InstrumentId,
    pub source_status: String,
    /// Ordinary limit orders after applying the best-price-only restriction.
    pub limit_orders: bool,
    /// Ordinary market orders after applying the best-price-only restriction.
    pub market_orders: bool,
    pub api_trading: bool,
    pub observed_at: UnixNanos,
}

impl TradingStatus {
    pub(crate) fn order_entry_permissions(&self) -> OrderEntryPermissions {
        OrderEntryPermissions {
            limit: self.limit_orders,
            market: self.market_orders,
        }
    }

    /// Converts the observation to a native event for replay.
    ///
    /// The order type flags are independent of account access and API availability.
    #[must_use]
    pub fn to_instrument_status(&self) -> InstrumentStatus {
        crate::subscriptions::status_event(
            self.instrument,
            &self.source_status,
            self.observed_at,
            Some(self.order_entry_permissions()),
        )
    }

    // API permissions can remain true in a dealer session. An exchange
    // trigger must not cross that boundary on its way to the broker.
    pub(crate) fn require_exchange_order(
        &self,
        instruction: OrderInstruction,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            crate::subscriptions::exchange_action(&self.source_status)
                == MarketStatusAction::Trading,
            "exchange trading unavailable for {} ({})",
            self.instrument,
            self.source_status
        );
        let permitted = match instruction {
            OrderInstruction::Market => self.market_orders,
            OrderInstruction::LimitDay
            | OrderInstruction::LimitIoc
            | OrderInstruction::LimitFok => self.limit_orders,
        };
        anyhow::ensure!(
            self.api_trading && permitted,
            "broker order permission unavailable for {}",
            self.instrument
        );
        Ok(())
    }
}

#[derive(Deserialize)]
struct Level {
    price: Quotation,
    quantity: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireBook {
    instrument_uid: String,
    depth: usize,
    #[serde(default)]
    bids: Vec<Level>,
    #[serde(default)]
    asks: Vec<Level>,
    #[serde(alias = "orderBookTs")]
    orderbook_ts: Timestamp,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireLastPrice {
    price: Quotation,
    time: Timestamp,
    last_price_type: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LastPrices {
    #[serde(default)]
    last_prices: Vec<Value>,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct WireTrade {
    instrument_uid: String,
    price: Quotation,
    quantity: Value,
    time: Timestamp,
    direction: Option<TradeDirection>,
    trade_source: Option<String>,
}

#[derive(Deserialize)]
struct Trades {
    #[serde(default)]
    trades: Vec<WireTrade>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireStatus {
    instrument_uid: String,
    trading_status: String,
    #[serde(default)]
    limit_order_available_flag: bool,
    #[serde(default)]
    market_order_available_flag: bool,
    #[serde(default)]
    api_trade_available_flag: bool,
    #[serde(default)]
    only_best_price: bool,
}

impl WireStatus {
    fn decode(
        self,
        mapping: &MarketMapping,
        observed_at: UnixNanos,
    ) -> anyhow::Result<TradingStatus> {
        mapping.identity(&self.instrument_uid)?;
        anyhow::ensure!(
            !self.trading_status.trim().is_empty(),
            "missing trading status"
        );
        Ok(TradingStatus {
            instrument: mapping.instrument,
            source_status: self.trading_status,
            limit_orders: self.limit_order_available_flag && !self.only_best_price,
            market_orders: self.market_order_available_flag && !self.only_best_price,
            api_trading: self.api_trade_available_flag,
            observed_at,
        })
    }
}

pub(crate) fn validate_snapshot_batch(mappings: &[MarketMapping]) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..=MAX_SNAPSHOT_BATCH).contains(&mappings.len()),
        "expected 1 to 16 snapshot instruments"
    );
    validate_snapshot_selection(mappings)
}

pub(crate) fn validate_snapshot_selection(mappings: &[MarketMapping]) -> anyhow::Result<()> {
    anyhow::ensure!(!mappings.is_empty(), "empty snapshot selection");
    let mut instruments = HashSet::new();
    let mut uids = HashSet::new();

    for mapping in mappings {
        mapping.validate()?;
        anyhow::ensure!(
            instruments.insert(mapping.instrument) && uids.insert(&mapping.uid),
            "duplicate snapshot instrument or UID"
        );
    }
    Ok(())
}

async fn collect_snapshot_batches<'a, T, F>(
    mappings: &'a [MarketMapping],
    mut read: impl FnMut(&'a [MarketMapping]) -> F,
) -> anyhow::Result<Vec<T>>
where
    F: Future<Output = anyhow::Result<Vec<T>>>,
{
    validate_snapshot_selection(mappings)?;
    let mut rows = Vec::with_capacity(mappings.len());

    for batch in mappings.chunks(MAX_SNAPSHOT_BATCH) {
        let group = read(batch).await?;
        anyhow::ensure!(group.len() == batch.len(), "incomplete snapshot batch");
        rows.extend(group);
    }
    Ok(rows)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatusResponse {
    trading_statuses: Vec<Value>,
}

fn decode_status(
    mapping: &MarketMapping,
    row: Value,
    at: UnixNanos,
) -> anyhow::Result<TradingStatus> {
    let wire: WireStatus = serde_json::from_value(row).context("invalid trading status")?;
    wire.decode(mapping, at)
}

fn decode_statuses(
    mappings: &[MarketMapping],
    response: Value,
    at: UnixNanos,
) -> anyhow::Result<Vec<TradingStatus>> {
    let response: StatusResponse = serde_json::from_value(response)?;
    decode_snapshot_rows(mappings, response.trading_statuses, |mapping, row| {
        decode_status(mapping, row, at)
    })
}

fn decode_status_snapshot(
    mappings: &[MarketMapping],
    response: Value,
    at: UnixNanos,
) -> anyhow::Result<Vec<Option<TradingStatus>>> {
    let response: StatusResponse = serde_json::from_value(response)?;
    let mut rows = bind_snapshot_rows(mappings, response.trading_statuses)?;
    mappings
        .iter()
        .map(|mapping| {
            rows.remove(&mapping.instrument)
                .map(|row| {
                    decode_status(mapping, row, at).with_context(|| {
                        format!("invalid trading status for {}", mapping.instrument)
                    })
                })
                .transpose()
        })
        .collect()
}

// Bind rows before parsing their payloads. The broker can return a UID
// without a price even when the listing has a trading status.
fn bind_snapshot_rows(
    mappings: &[MarketMapping],
    rows: Vec<Value>,
) -> anyhow::Result<HashMap<InstrumentId, Value>> {
    let mut by_uid = HashMap::new();

    for row in rows {
        let uid = row["instrumentUid"]
            .as_str()
            .context("missing snapshot response UID")?;
        let mapping = mappings
            .iter()
            .find(|item| item.uid == uid)
            .context("unexpected snapshot response UID")?;
        anyhow::ensure!(
            by_uid.insert(mapping.instrument, row).is_none(),
            "duplicate snapshot response for {}",
            mapping.instrument
        );
    }
    Ok(by_uid)
}

fn decode_snapshot_rows<T>(
    mappings: &[MarketMapping],
    rows: Vec<Value>,
    decode: impl Fn(&MarketMapping, Value) -> anyhow::Result<T>,
) -> anyhow::Result<Vec<T>> {
    let mut by_uid = bind_snapshot_rows(mappings, rows)?;
    let mut result = Vec::with_capacity(mappings.len());
    let mut failures = Vec::new();

    for mapping in mappings {
        let id = mapping.instrument;
        let row = by_uid.remove(&id).context("missing snapshot row");
        match row.and_then(|row| decode(mapping, row)) {
            Ok(value) => result.push(value),
            Err(e) => failures.push(format!("{id}: {e}")),
        }
    }
    anyhow::ensure!(
        failures.is_empty(),
        "invalid snapshot for {}",
        failures.join(", ")
    );
    Ok(result)
}

fn timestamp(time: Timestamp, received: UnixNanos) -> anyhow::Result<UnixNanos> {
    let event = try_datetime_to_unix_nanos(time)?;
    anyhow::ensure!(
        event.as_u64() > 0 && event <= received,
        "invalid exchange timestamp"
    );
    Ok(event)
}

fn levels(units: MarketUnits, rows: Vec<Level>, side: OrderSide) -> anyhow::Result<Vec<BookOrder>> {
    let mut result: Vec<BookOrder> = Vec::with_capacity(rows.len());
    for row in rows {
        let level = units.level(side, row.price.decimal()?, integer(&row.quantity)?)?;
        let price = level.price;

        if let Some(previous) = result.last() {
            anyhow::ensure!(
                if side == OrderSide::Buy {
                    previous.price > price
                } else {
                    previous.price < price
                },
                "duplicate or unsorted market level"
            );
        }
        result.push(level);
    }
    Ok(result)
}

pub(crate) enum FuturesMark {
    Bid(Price, UnixNanos),
    Close(Price, UnixNanos),
}

fn empty_book(value: &Value) -> bool {
    value["bids"].as_array().is_some_and(Vec::is_empty)
        && value["asks"].as_array().is_some_and(Vec::is_empty)
}

// A closed session can have a dated close and no book timestamp. Never turn
// this price into a quote, or use it to repair a malformed or one-sided book.
fn futures_mark(
    value: Value,
    mapping: &MarketMapping,
    received: UnixNanos,
) -> anyhow::Result<FuturesMark> {
    if empty_book(&value) {
        mapping.identity(
            value["instrumentUid"]
                .as_str()
                .context("missing futures UID")?,
        )?;
        anyhow::ensure!(value["depth"] == 1, "unexpected futures book depth");
        let close_time = value
            .get("closePriceTs")
            .filter(|value| !value.is_null())
            .context("missing futures close timestamp")?;
        let at = timestamp(serde_json::from_value(close_time.clone())?, received)?;
        let price = mapping.price(&serde_json::from_value(value["closePrice"].clone())?)?;
        anyhow::ensure!(!price.is_zero(), "missing futures close");
        return Ok(FuturesMark::Close(price, at));
    }
    let quote = decode_book(value, mapping, 1, received)?
        .quote
        .context("no futures quote for margin")?;
    Ok(FuturesMark::Bid(quote.bid_price, quote.ts_event))
}

async fn book_receipt_time(value: &Value) -> anyhow::Result<UnixNanos> {
    let time = value.get("orderbookTs").unwrap_or(&value["orderBookTs"]);
    if time.is_null() && empty_book(value) {
        anyhow::bail!("T-Bank order book unavailable: empty book without exchange timestamp");
    }
    anyhow::ensure!(
        !time.is_null(),
        "missing T-Bank order book exchange timestamp"
    );
    let event = try_datetime_to_unix_nanos(serde_json::from_value(time.clone())?)?;
    crate::common::receipt_time(event).await
}

fn decode_book(
    value: Value,
    mapping: &MarketMapping,
    depth: usize,
    received: UnixNanos,
) -> anyhow::Result<MarketSnapshot> {
    decode_book_at(value, mapping, depth, received, None)
}

fn decode_book_at(
    value: Value,
    mapping: &MarketMapping,
    depth: usize,
    received: UnixNanos,
    terms: Option<&TermsBook>,
) -> anyhow::Result<MarketSnapshot> {
    let wire: WireBook = serde_json::from_value(value)?;
    mapping.identity(&wire.instrument_uid)?;
    anyhow::ensure!(
        wire.depth == depth && wire.bids.len() <= depth && wire.asks.len() <= depth,
        "book depth does not match request"
    );
    let event = timestamp(wire.orderbook_ts, received)?;
    let units = mapping.units_at(event, terms)?;
    let bids = levels(units, wire.bids, OrderSide::Buy)?;
    let asks = levels(units, wire.asks, OrderSide::Sell)?;
    native_snapshot(mapping, bids, asks, depth, event, received)
}

// A sequential REST batch becomes available only after its last read. A
// previously fresh first book may have aged out while reading the others.
#[derive(Default)]
struct QuoteBatch {
    quotes: Vec<QuoteTick>,
    oldest: Option<(UnixNanos, InstrumentId)>,
}

impl QuoteBatch {
    fn push(&mut self, snapshot: &MarketSnapshot, limit: Option<NonZeroU64>) -> anyhow::Result<()> {
        let quote = snapshot.quote.with_context(|| {
            format!(
                "missing two-sided book for {}",
                snapshot.depth.instrument_id
            )
        })?;
        anyhow::ensure!(
            quote.ts_event <= quote.ts_init
                && self
                    .quotes
                    .last()
                    .is_none_or(|last| last.ts_init <= quote.ts_init),
            "clock moved backwards during quote request"
        );

        if self.oldest.is_none_or(|(at, _)| quote.ts_event < at) {
            self.oldest = Some((quote.ts_event, quote.instrument_id));
        }
        self.check_age(quote.ts_init, limit)?;
        self.quotes.push(quote);
        Ok(())
    }

    fn check_age(&self, now: UnixNanos, limit: Option<NonZeroU64>) -> anyhow::Result<()> {
        if let (Some((at, id)), Some(limit)) = (self.oldest, limit) {
            anyhow::ensure!(
                now.as_u64()
                    .checked_sub(at.as_u64())
                    .is_some_and(|age| age <= limit.get()),
                "stale T-Bank quote for {id} during batch"
            );
        }
        Ok(())
    }

    fn finish(
        mut self,
        now: UnixNanos,
        limit: Option<NonZeroU64>,
    ) -> anyhow::Result<Vec<QuoteTick>> {
        anyhow::ensure!(
            self.quotes.last().is_some_and(|last| last.ts_init <= now),
            "empty batch or clock moved backwards during quote request"
        );
        self.check_age(now, limit)?;

        for quote in &mut self.quotes {
            quote.ts_init = now;
        }
        Ok(self.quotes)
    }
}

#[derive(Debug)]
pub(crate) struct CrossedBook;

impl Display for CrossedBook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("crossed or locked order book")
    }
}

// Shared REST/gRPC snapshot boundary; provider sequence and order counts are absent.
pub(crate) fn native_snapshot(
    mapping: &MarketMapping,
    bids: Vec<BookOrder>,
    asks: Vec<BookOrder>,
    depth: usize,
    event: UnixNanos,
    received: UnixNanos,
) -> anyhow::Result<MarketSnapshot> {
    anyhow::ensure!(
        bids.len() <= depth && asks.len() <= depth,
        "snapshot exceeds configured depth"
    );
    anyhow::ensure!(
        event.as_u64() > 0 && event <= received,
        "invalid exchange timestamp"
    );
    anyhow::ensure!(
        bids.windows(2).all(|pair| pair[0].price > pair[1].price)
            && asks.windows(2).all(|pair| pair[0].price < pair[1].price),
        "duplicate or unsorted market levels"
    );
    let quote = match (bids.first(), asks.first()) {
        (Some(bid), Some(ask)) => {
            anyhow::ensure!(bid.price < ask.price, CrossedBook);
            Some(QuoteTick::new_checked(
                mapping.instrument,
                bid.price,
                ask.price,
                bid.size,
                ask.size,
                event,
                received,
            )?)
        }
        _ => None,
    };
    let bid_counts = vec![0; bids.len()];
    let ask_counts = vec![0; asks.len()];
    let depth = OrderBookDepth::new_checked(
        mapping.instrument,
        bids,
        asks,
        bid_counts,
        ask_counts,
        RecordFlag::F_SNAPSHOT as u8 | RecordFlag::F_LAST as u8,
        0,
        event,
        received,
    )?;
    Ok(MarketSnapshot { depth, quote })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionPrice {
    instrument_uid: String,
    price: Quotation,
    time: Timestamp,
}

async fn decode_close(
    value: Value,
    mapping: &MarketMapping,
    terms: Option<&TermsBook>,
) -> anyhow::Result<InstrumentClose> {
    decode_closes(value, std::slice::from_ref(mapping), terms)
        .await?
        .pop()
        .context("missing session close")
}

async fn decode_closes(
    value: Value,
    mappings: &[MarketMapping],
    terms: Option<&TermsBook>,
) -> anyhow::Result<Vec<InstrumentClose>> {
    let closes = decode_close_snapshot(value, mappings, terms).await?;
    let missing = mappings
        .iter()
        .zip(&closes)
        .filter(|(_, close)| close.is_none())
        .map(|(mapping, _)| format!("{}: missing session close price", mapping.instrument))
        .collect::<Vec<_>>();
    anyhow::ensure!(
        missing.is_empty(),
        "invalid snapshot for {}",
        missing.join(", ")
    );
    Ok(closes.into_iter().flatten().collect())
}

async fn decode_close_snapshot(
    value: Value,
    mappings: &[MarketMapping],
    terms: Option<&TermsBook>,
) -> anyhow::Result<Vec<Option<InstrumentClose>>> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Response {
        close_prices: Vec<Value>,
    }
    let wire: Response = serde_json::from_value(value)?;
    let prices = decode_snapshot_rows(mappings, wire.close_prices, |mapping, row| {
        // A matched UID without either field is a broker observation of
        // unavailability. Nulls, half-populated pairs and absent UIDs are errors.
        if row.get("price").is_none() && row.get("time").is_none() {
            return Ok(None);
        }
        let close: SessionPrice = serde_json::from_value(row)?;
        mapping.identity(&close.instrument_uid)?;
        let event = try_datetime_to_unix_nanos(close.time)?;
        anyhow::ensure!(event.as_u64() > 0, "invalid session close timestamp");
        let price = mapping.snapshot_price(&close.price, event, terms)?;
        anyhow::ensure!(!price.is_zero(), "missing session close price");
        Ok(Some((mapping.instrument, price, event)))
    })?;
    let Some(latest) = prices.iter().flatten().map(|(_, _, at)| *at).max() else {
        return Ok(vec![None; mappings.len()]);
    };
    let received = crate::common::receipt_time(latest).await?;
    Ok(prices
        .into_iter()
        .map(|row| {
            row.map(|(instrument, price, event)| {
                InstrumentClose::new(
                    instrument,
                    price,
                    InstrumentCloseType::EndOfSession,
                    event,
                    received,
                )
            })
        })
        .collect())
}

async fn decode_last(
    value: Value,
    mapping: &MarketMapping,
    terms: Option<&TermsBook>,
) -> anyhow::Result<MarketLastPrice> {
    decode_last_prices(value, std::slice::from_ref(mapping), terms)
        .await?
        .pop()
        .context("last price unavailable")
}

async fn decode_last_prices(
    value: Value,
    mappings: &[MarketMapping],
    terms: Option<&TermsBook>,
) -> anyhow::Result<Vec<MarketLastPrice>> {
    decode_last_snapshot(value, mappings, false, terms)
        .await?
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .context("last price unavailable")
}

async fn decode_last_snapshot(
    value: Value,
    mappings: &[MarketMapping],
    allow_unpriced: bool,
    terms: Option<&TermsBook>,
) -> anyhow::Result<Vec<Option<MarketLastPrice>>> {
    let wire: LastPrices = serde_json::from_value(value)?;
    let prices = decode_snapshot_rows(mappings, wire.last_prices, |mapping, row| {
        // A missing exchange observation has its own broker source tag.
        // Never reinterpret a dealer price or a malformed exchange row as absent.
        if allow_unpriced
            && row["lastPriceType"] == "LAST_PRICE_UNSPECIFIED"
            && row.get("price").is_none()
            && row.get("time").is_none()
        {
            return Ok(None);
        }
        anyhow::ensure!(!row["price"].is_null(), "missing exchange price");
        let row: WireLastPrice = serde_json::from_value(row).context("invalid last price")?;
        anyhow::ensure!(
            row.last_price_type == "LAST_PRICE_EXCHANGE",
            "last price source is not exchange"
        );
        let ts_event = try_datetime_to_unix_nanos(row.time)?;
        anyhow::ensure!(ts_event.as_u64() > 0, "invalid exchange timestamp");
        let price = mapping.snapshot_price(&row.price, ts_event, terms)?;
        anyhow::ensure!(!price.is_zero(), "zero exchange last price");
        Ok(Some((mapping.instrument, price, ts_event)))
    })?;
    let Some(latest) = prices.iter().flatten().map(|(_, _, at)| *at).max() else {
        return Ok(vec![None; mappings.len()]);
    };
    let ts_init = crate::common::receipt_time(latest).await?;
    Ok(prices
        .into_iter()
        .map(|row| {
            row.map(|(instrument, price, ts_event)| MarketLastPrice {
                instrument,
                price,
                ts_event,
                ts_init,
            })
        })
        .collect())
}

// GetLastTrades rounds both bounds down to minutes and excludes the
// upper minute. Request all buckets touching the inclusive event interval.
fn trade_window(
    from: Timestamp,
    to: Timestamp,
    now: Timestamp,
) -> anyhow::Result<(Timestamp, Timestamp)> {
    let first = from.as_second().div_euclid(60);
    let last = to.as_second().div_euclid(60);
    anyhow::ensure!(
        from <= to && to <= now && now.as_second().div_euclid(60) - first < 60,
        "recent trades require a window inside the last 60 minute buckets"
    );
    Ok((
        Timestamp::from_second(first * 60)?,
        Timestamp::from_second((last + 1) * 60)?,
    ))
}

fn decode_trades(
    rows: &[WireTrade],
    mapping: &MarketMapping,
    from: Timestamp,
    to: Timestamp,
    received: UnixNanos,
    terms: Option<&TermsBook>,
    requested: std::ops::RangeInclusive<Timestamp>,
) -> anyhow::Result<Vec<AnonymousTrade>> {
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        let event = row.validate(mapping, from, to, received)?;
        if !requested.contains(&row.time) {
            continue;
        }
        let (price, quantity) =
            mapping.trade_values(row.price.decimal()?, integer(&row.quantity)?, event, terms)?;
        result.push(AnonymousTrade {
            instrument: mapping.instrument,
            price,
            quantity,
            direction: row.direction,
            ts_event: event,
            ts_init: received,
        });
    }
    // Preserve multiplicity, including otherwise identical trades. No fake IDs.
    Ok(result)
}

impl WireTrade {
    fn validate(
        &self,
        mapping: &MarketMapping,
        from: Timestamp,
        to: Timestamp,
        received: UnixNanos,
    ) -> anyhow::Result<UnixNanos> {
        mapping.identity(&self.instrument_uid)?;
        anyhow::ensure!(
            self.time >= from && self.time < to,
            "trade outside requested interval"
        );
        anyhow::ensure!(
            self.trade_source.as_deref() == Some("TRADE_SOURCE_EXCHANGE"),
            "unexpected trade source"
        );
        anyhow::ensure!(integer(&self.quantity)? > 0, "invalid trade quantity");
        self.price.decimal()?;
        timestamp(self.time, received)
    }
}

/// Verified historical exchange trades with their original broker response receipt times.
#[derive(Clone, Debug)]
pub struct TradeHistory {
    ticks: Vec<TradeTick>,
    instruments: Vec<InstrumentId>,
}

impl TradeHistory {
    fn new(mut ticks: Vec<TradeTick>, limit: Option<usize>) -> Self {
        // The input is assembled in request order. Keep that order even if
        // sorting by event or receipt time moves a later instrument first.
        let mut seen = HashSet::new();
        let instruments = ticks
            .iter()
            .map(|tick| tick.instrument_id)
            .filter(|id| seen.insert(*id))
            .collect();
        ticks.sort_by_key(|tick| tick.ts_event);
        if let Some(limit) = limit
            && limit < ticks.len()
        {
            ticks = ticks.split_off(ticks.len() - limit);
        }
        Self { ticks, instruments }
    }

    /// Return the event-ordered prints, retaining their individual receipt clocks.
    #[must_use]
    pub fn event_ticks(&self) -> &[TradeTick] {
        &self.ticks
    }

    /// Identify the ordered exchange observations independently of download time.
    ///
    /// The digest includes native identity, event time, quantities, prices, direction
    /// and local occurrence IDs. It does not certify exchange completeness.
    #[must_use]
    pub fn event_sha256(&self) -> String {
        let mut digest = Sha256::new();
        digest.update(b"nautilus-tbank-exchange-trades-v1");

        for tick in &self.ticks {
            for field in [
                tick.instrument_id.symbol.as_str(),
                tick.instrument_id.venue.as_str(),
                tick.trade_id.as_str(),
            ] {
                digest.update((field.len() as u64).to_be_bytes());
                digest.update(field.as_bytes());
            }
            digest.update(tick.ts_event.as_u64().to_be_bytes());
            digest.update(tick.price.as_decimal().normalize().serialize());
            digest.update(tick.size.as_decimal().normalize().serialize());
            digest.update([tick.aggressor_side as u8]);
        }
        format!("{:x}", digest.finalize())
    }

    /// Prepare one nonempty Parquet partition per instrument in request order.
    /// Each partition is ordered by replay availability. Display precision is
    /// widened within each instrument without changing prices or quantities.
    /// The original observations retain their dated precision and timestamps.
    ///
    /// # Errors
    /// Returns an error if the requested delay overflows the replay clock.
    pub fn catalog_partitions(
        &self,
        availability: ReplayAvailability,
    ) -> anyhow::Result<Vec<Vec<TradeTick>>> {
        let mut groups = HashMap::<InstrumentId, Vec<TradeTick>>::new();

        for tick in &self.ticks {
            let mut item = *tick;
            item.ts_init = availability.timestamp(tick.ts_event, tick.ts_init)?;
            groups.entry(item.instrument_id).or_default().push(item);
        }
        let mut partitions = Vec::with_capacity(groups.len());

        for id in &self.instruments {
            if let Some(mut rows) = groups.remove(id) {
                if matches!(availability, ReplayAvailability::Observed) {
                    rows.sort_by_key(|tick| tick.ts_init);
                }
                crate::data::align_catalog_trades(&mut rows);
                partitions.push(rows);
            }
        }
        Ok(partitions)
    }

    pub(crate) fn into_batch(mut self, init: UnixNanos) -> anyhow::Result<Vec<TradeTick>> {
        for tick in &mut self.ticks {
            anyhow::ensure!(
                tick.ts_init <= init,
                "historical trade receipt time regressed"
            );
            tick.ts_init = init;
        }
        Ok(self.ticks)
    }

    /// Return ticks in availability order. Ties use exchange time, instrument
    /// request order and source order within each instrument.
    ///
    /// # Errors
    ///
    /// Returns an error if adding the assumed delay would overflow the replay clock.
    pub fn replay(&self, availability: ReplayAvailability) -> anyhow::Result<Vec<TradeTick>> {
        let mut ticks = self.ticks.clone();
        for tick in &mut ticks {
            tick.ts_init = availability.timestamp(tick.ts_event, tick.ts_init)?;
        }

        if matches!(availability, ReplayAvailability::Observed) {
            ticks.sort_by_key(|tick| tick.ts_init);
        }
        Ok(ticks)
    }
}

impl TBankClient {
    /// Reads the latest reported session close in native quote units.
    /// The broker's evening trade and the current order book are independent observations.
    ///
    /// # Errors
    ///
    /// Returns an error if the response is ambiguous or its identity, price or time is invalid.
    pub async fn session_close(&self, mapping: &MarketMapping) -> anyhow::Result<InstrumentClose> {
        mapping.validate()?;
        let value = self
            .post(
                "MarketDataService",
                "GetClosePrices",
                json!({"instruments": [{"instrumentId": mapping.uid}]}),
            )
            .await?;
        decode_close(value, mapping, self.snapshot_terms.as_deref()).await
    }

    /// Reads a group of session closes in request order with one receipt timestamp.
    ///
    /// # Errors
    ///
    /// Returns an error if the selection is invalid or a close is missing, extra or malformed.
    pub async fn session_closes(
        &self,
        mappings: &[MarketMapping],
    ) -> anyhow::Result<Vec<InstrumentClose>> {
        decode_closes(
            self.close_response(mappings).await?,
            mappings,
            self.snapshot_terms.as_deref(),
        )
        .await
    }

    /// Reads session closes in request order across sequential groups of up to 16.
    /// Each group keeps its own receipt time. Check freshness after the entire read.
    ///
    /// # Errors
    ///
    /// Returns an error if the selection is empty, invalid or ambiguous, or any
    /// group fails. No partial result is returned.
    pub async fn batched_session_close_snapshot(
        &self,
        mappings: &[MarketMapping],
    ) -> anyhow::Result<Vec<Option<InstrumentClose>>> {
        collect_snapshot_batches(mappings, |batch| self.session_close_snapshot(batch)).await
    }

    /// Return one slot per requested UID in order, with a shared receipt time.
    /// A matched row lacking both price and time yields `None`. No trade or
    /// evening price is substituted.
    ///
    /// # Errors
    /// Returns an error if the request or response has ambiguous membership,
    /// or if a reported price or timestamp is incomplete or invalid.
    pub async fn session_close_snapshot(
        &self,
        mappings: &[MarketMapping],
    ) -> anyhow::Result<Vec<Option<InstrumentClose>>> {
        decode_close_snapshot(
            self.close_response(mappings).await?,
            mappings,
            self.snapshot_terms.as_deref(),
        )
        .await
    }

    async fn close_response(&self, mappings: &[MarketMapping]) -> anyhow::Result<Value> {
        validate_snapshot_batch(mappings)?;
        let instruments = mappings
            .iter()
            .map(|m| json!({"instrumentId":m.uid}))
            .collect::<Vec<_>>();
        self.post(
            "MarketDataService",
            "GetClosePrices",
            json!({"instruments":instruments}),
        )
        .await
    }

    /// Read one current native L2 snapshot. Counts and sequence are unavailable
    /// from this endpoint; zero encodes unavailable metadata, not a live sequence.
    ///
    /// # Errors
    /// Returns an error if it encounters missing timestamps, wrong identity, malformed or crossed
    /// books, or an event older than the configured maximum age.
    pub async fn order_book(
        &self,
        mapping: &MarketMapping,
        depth: usize,
    ) -> anyhow::Result<MarketSnapshot> {
        let snapshot = self.current_book_image(mapping, depth).await?;
        snapshot.check_age(self.max_book_age_ns)?;
        Ok(snapshot)
    }

    /// Read level one in selection order with a shared final receipt time.
    /// Books are sampled sequentially. The optional book age limit applies
    /// at each receipt and again when the last book is available.
    ///
    /// # Errors
    /// Returns an error if the selection is invalid, an observation is missing
    /// or stale, or the receipt clock regresses during the request.
    pub async fn current_quotes(
        &self,
        mappings: &[MarketMapping],
    ) -> anyhow::Result<(UnixNanos, Vec<QuoteTick>)> {
        validate_snapshot_selection(mappings)?;
        let mut batch = QuoteBatch::default();

        for mapping in mappings {
            batch.push(&self.order_book(mapping, 1).await?, self.max_book_age_ns)?;
        }
        let now = get_atomic_clock_realtime().get_time_ns();
        Ok((now, batch.finish(now, self.max_book_age_ns)?))
    }

    // Idle comparison checks identity, levels and timestamps even if no price
    // has changed for a long time. Always use order_book for publication.
    pub(crate) async fn current_book_image(
        &self,
        mapping: &MarketMapping,
        depth: usize,
    ) -> anyhow::Result<MarketSnapshot> {
        let value = self.book_response(mapping, depth).await?;
        let received = book_receipt_time(&value).await?;
        decode_book_at(
            value,
            mapping,
            depth,
            received,
            self.snapshot_terms.as_deref(),
        )
    }

    pub(crate) async fn futures_mark(
        &self,
        mapping: &MarketMapping,
    ) -> anyhow::Result<FuturesMark> {
        let value = self.book_response(mapping, 1).await?;
        let received = if empty_book(&value) {
            get_atomic_clock_realtime().get_time_ns()
        } else {
            book_receipt_time(&value).await?
        };
        futures_mark(value, mapping, received)
    }

    async fn book_response(&self, mapping: &MarketMapping, depth: usize) -> anyhow::Result<Value> {
        mapping.validate()?;
        anyhow::ensure!((1..=50).contains(&depth), "snapshot depth must be 1..=50");
        self.post(
            "MarketDataService",
            "GetOrderBook",
            json!({"instrumentId": mapping.uid, "depth": depth}),
        )
        .await
    }

    /// Read the latest explicitly exchange-sourced price.
    ///
    /// # Errors
    /// Returns an error if it encounters missing price, identity mismatch and unsupported source.
    pub async fn last_price(&self, mapping: &MarketMapping) -> anyhow::Result<MarketLastPrice> {
        mapping.validate()?;
        let value = self
            .post(
                "MarketDataService",
                "GetLastPrices",
                json!({"instrumentId": [mapping.uid], "lastPriceType": "LAST_PRICE_EXCHANGE"}),
            )
            .await?;
        decode_last(value, mapping, self.snapshot_terms.as_deref()).await
    }

    /// Read exchange last prices for up to 16 instruments in request order.
    /// Prices retain individual event times and share a local receipt time.
    ///
    /// # Errors
    /// Returns an error if the selection is ambiguous or the response contains missing,
    /// foreign or non-exchange rows, invalid times or prices outside configured precision.
    pub async fn last_prices(
        &self,
        mappings: &[MarketMapping],
    ) -> anyhow::Result<Vec<MarketLastPrice>> {
        decode_last_prices(
            self.last_price_response(mappings).await?,
            mappings,
            self.snapshot_terms.as_deref(),
        )
        .await
    }

    /// Reads exchange last prices in request order across sequential groups of up to 16.
    /// Each group keeps its own receipt time. Check freshness after the entire read.
    ///
    /// # Errors
    ///
    /// Returns an error if the selection is empty, invalid or ambiguous, or any
    /// group fails. No partial result is returned.
    pub async fn batched_last_price_snapshot(
        &self,
        mappings: &[MarketMapping],
    ) -> anyhow::Result<Vec<Option<MarketLastPrice>>> {
        collect_snapshot_batches(mappings, |batch| self.last_price_snapshot(batch)).await
    }

    /// Return exchange observations in request order with one receipt time.
    /// A matched UID with unspecified source and neither price nor time yields
    /// `None`. This read does not infer a trade or determine freshness.
    ///
    /// # Errors
    /// Returns an error if membership is ambiguous, a price lacks a confirmed
    /// exchange source, or a reported time or price is invalid.
    pub async fn last_price_snapshot(
        &self,
        mappings: &[MarketMapping],
    ) -> anyhow::Result<Vec<Option<MarketLastPrice>>> {
        decode_last_snapshot(
            self.last_price_response(mappings).await?,
            mappings,
            true,
            self.snapshot_terms.as_deref(),
        )
        .await
    }

    async fn last_price_response(&self, mappings: &[MarketMapping]) -> anyhow::Result<Value> {
        validate_snapshot_batch(mappings)?;
        let ids: Vec<_> = mappings.iter().map(|m| m.uid.as_str()).collect();
        self.post(
            "MarketDataService",
            "GetLastPrices",
            json!({"instrumentId": ids, "lastPriceType":"LAST_PRICE_EXCHANGE"}),
        )
        .await
    }

    /// Read anonymous exchange trades in a bounded recent interval.
    /// The API only guarantees the last hour; this is not a full historical feed.
    ///
    /// # Errors
    /// Returns an error if it encounters older or future intervals, mismatched identities and
    /// invalid trade values.
    pub async fn recent_trades(
        &self,
        mapping: &MarketMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<Vec<AnonymousTrade>> {
        let page = self.trade_page(mapping, from, to).await?;
        decode_trades(
            &page.wire.trades,
            mapping,
            page.start,
            page.end,
            page.received,
            None,
            from..=to,
        )
    }

    async fn trade_page(
        &self,
        mapping: &MarketMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<trades::Page> {
        mapping.validate()?;
        let now = get_atomic_clock_realtime().get_time_ns().to_datetime_utc();
        let (start, end) = trade_window(from, to, now)?;
        let value = self
            .post(
                "MarketDataService",
                "GetLastTrades",
                json!({"instrumentId": mapping.uid, "from": start.to_string(), "to": end.to_string(),
                "tradeSource": "TRADE_SOURCE_EXCHANGE"}),
            )
            .await?;
        let received = get_atomic_clock_realtime().get_time_ns();
        // Reject an expired first bucket if the request crossed a minute boundary.
        trade_window(from, to, received.to_datetime_utc())?;
        Ok(trades::Page {
            start,
            end,
            received,
            wire: serde_json::from_value(value)?,
        })
    }

    /// Collect observations for replay before applying a common delivery time.
    /// The original receipt time can differ across instruments and cached minutes.
    ///
    /// # Errors
    ///
    /// Returns an error if any requested observations fail validation or exceed the budget.
    pub async fn trade_history(
        &self,
        mappings: &[MarketMapping],
        from: Timestamp,
        to: Timestamp,
        limit: Option<usize>,
        terms: Option<&TermsBook>,
        history: Option<&HistoricalCachePolicy>,
    ) -> anyhow::Result<TradeHistory> {
        let mut budget = trades::Budget::new(mappings, from, to, limit)?;
        let mut ticks = Vec::new();

        for mapping in mappings {
            let trades = budget.read(self, mapping, from, to, terms, history).await?;
            ticks.extend(crate::market_stream::historical_ticks(
                &mapping.uid,
                trades,
            )?);
        }
        Ok(TradeHistory::new(ticks, limit))
    }

    /// Return exchange observations ordered by event time with a common receipt clock.
    /// Cached minutes retain raw lots and are converted using the terms at each trade.
    ///
    /// # Errors
    ///
    /// Returns an error if a requested minute is unavailable, an identity or price
    /// disagrees, or the request exceeds the batch budget.
    pub async fn historical_trades(
        &self,
        mappings: &[MarketMapping],
        from: Timestamp,
        to: Timestamp,
        limit: Option<usize>,
        terms: Option<&TermsBook>,
        history: Option<&HistoricalCachePolicy>,
    ) -> anyhow::Result<(Vec<TradeTick>, UnixNanos)> {
        let observations = self
            .trade_history(mappings, from, to, limit, terms, history)
            .await?;
        let init = get_atomic_clock_realtime().get_time_ns();
        Ok((observations.into_batch(init)?, init))
    }

    /// Read broker trading permissions without inferring availability from a quote.
    ///
    /// # Errors
    /// Returns an error if it encounters malformed responses or wrong instrument identity.
    pub async fn trading_status(&self, mapping: &MarketMapping) -> anyhow::Result<TradingStatus> {
        mapping.validate()?;
        let wire: WireStatus = serde_json::from_value(
            self.post(
                "MarketDataService",
                "GetTradingStatus",
                json!({"instrumentId": mapping.uid}),
            )
            .await?,
        )?;
        wire.decode(mapping, get_atomic_clock_realtime().get_time_ns())
    }

    /// Reads trading statuses in request order across sequential groups of up to 16.
    /// Each group keeps its own receipt time. Check freshness after the entire read.
    ///
    /// # Errors
    ///
    /// Returns an error if the selection is empty, invalid or ambiguous, or any
    /// group fails. No partial result is returned.
    pub async fn batched_trading_statuses(
        &self,
        mappings: &[MarketMapping],
    ) -> anyhow::Result<Vec<TradingStatus>> {
        collect_snapshot_batches(mappings, |batch| self.trading_statuses(batch)).await
    }

    /// Discover trading statuses in request order, including listings omitted by the broker.
    /// Each group of up to 16 has its own receipt time. A missing row yields `None`
    /// and grants no permissions. Use `batched_trading_statuses` for strict checks.
    ///
    /// # Errors
    /// Returns an error if the selection is invalid, a request fails, or a response
    /// lacks a status array or contains malformed, foreign or duplicate rows.
    pub async fn trading_status_snapshot(
        &self,
        mappings: &[MarketMapping],
    ) -> anyhow::Result<Vec<Option<TradingStatus>>> {
        collect_snapshot_batches(mappings, |batch| async move {
            let response = self.status_response(batch).await?;
            decode_status_snapshot(batch, response, get_atomic_clock_realtime().get_time_ns())
        })
        .await
    }

    /// Read current permissions for one group of up to 16 instruments in request order.
    /// The receipt timestamp is shared, but the exchange states need not be simultaneous.
    ///
    /// # Errors
    /// Returns an error if the selection is empty or ambiguous, or the response
    /// has missing, duplicate or foreign rows.
    pub async fn trading_statuses(
        &self,
        mappings: &[MarketMapping],
    ) -> anyhow::Result<Vec<TradingStatus>> {
        validate_snapshot_batch(mappings)?;
        let response = self.status_response(mappings).await?;
        decode_statuses(
            mappings,
            response,
            get_atomic_clock_realtime().get_time_ns(),
        )
    }

    async fn status_response(&self, mappings: &[MarketMapping]) -> anyhow::Result<Value> {
        let ids: Vec<_> = mappings.iter().map(|m| m.uid.as_str()).collect();
        self.post(
            "MarketDataService",
            "GetTradingStatuses",
            json!({"instrumentId": ids}),
        )
        .await
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn mapping() -> MarketMapping {
        MarketMapping {
            instrument: "SBER.MOEX".parse().unwrap(),
            uid: "verified-uid".into(),
            price_precision: 2,
            size_precision: 0,
            lot_size: 10,
        }
    }

    pub(crate) fn share_terms(change: u64, published: u64) -> std::sync::Arc<TermsBook> {
        use nautilus_model::financial::{DatedTerms, MarginRates, MoneyTerms, QuoteConvention};
        let at = |seconds: u64| UnixNanos::from(seconds * 1_000_000_000);
        let old = DatedTerms {
            id: "original".into(),
            instrument: mapping().instrument,
            effective_from: at(1),
            effective_to: Some(at(change)),
            available_at: at(1),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: "RUB".parse().unwrap(),
                lot_size: Decimal::TEN,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        };
        let new = DatedTerms {
            id: "revised".into(),
            effective_from: at(change),
            effective_to: None,
            available_at: at(published),
            money: MoneyTerms {
                lot_size: Decimal::ONE,
                price_increment: Decimal::new(5, 3),
                ..old.money
            },
            ..old.clone()
        };
        std::sync::Arc::new(TermsBook::new(vec![old, new]).unwrap())
    }

    fn received() -> UnixNanos {
        try_datetime_to_unix_nanos("2025-02-03T07:00:01Z".parse().unwrap()).unwrap()
    }

    #[rstest::rstest]
    fn best_price_only_overrides_ordinary_order_flags(#[values(false, true)] only: bool) {
        let row = json!({
            "instrumentUid":"verified-uid",
            "tradingStatus":"SECURITY_TRADING_STATUS_NORMAL_TRADING",
            "apiTradeAvailableFlag":true,
            "limitOrderAvailableFlag":true,
            "marketOrderAvailableFlag":true,
            "bestpriceOrderAvailableFlag":true,
            "onlyBestPrice":only,
        });
        let single = serde_json::from_value::<WireStatus>(row.clone())
            .unwrap()
            .decode(&mapping(), received())
            .unwrap();
        let group =
            decode_statuses(&[mapping()], json!({"tradingStatuses":[row]}), received()).unwrap();
        assert_eq!(group, [single]);
        let status = &group[0];
        assert!(status.api_trading);
        assert_eq!(status.limit_orders, !only);
        assert_eq!(status.market_orders, !only);

        for instruction in [
            OrderInstruction::Market,
            OrderInstruction::LimitDay,
            OrderInstruction::LimitIoc,
            OrderInstruction::LimitFok,
        ] {
            assert_eq!(status.require_exchange_order(instruction).is_ok(), !only);
        }
    }

    fn snapshot_selection() -> Vec<MarketMapping> {
        (0..35)
            .map(|id| MarketMapping {
                instrument: format!("S{id}.MOEX").parse().unwrap(),
                uid: format!("uid-{id}"),
                ..mapping()
            })
            .collect()
    }

    #[tokio::test]
    async fn trading_status_snapshot_preserves_omissions_across_groups() {
        let mappings = snapshot_selection();
        let statuses = collect_snapshot_batches(&mappings, |batch| async move {
            let rows = batch.iter().rev()
                .filter(|m| !matches!(m.uid.as_str(), "uid-0" | "uid-15" | "uid-16" | "uid-34"))
                .map(|m| json!({"instrumentUid":m.uid,"tradingStatus":"SECURITY_TRADING_STATUS_NORMAL_TRADING",
                                "onlyBestPrice":true,"limitOrderAvailableFlag":true}))
                .collect::<Vec<_>>();
            let response = json!({"tradingStatuses":rows});
            assert!(decode_statuses(batch, response.clone(), received()).is_err());
            decode_status_snapshot(batch, response, received())
        }).await.unwrap();
        assert_eq!(statuses.len(), mappings.len());

        for (index, row) in statuses.iter().enumerate() {
            if matches!(index, 0 | 15 | 16 | 34) {
                assert!(row.is_none());
            } else {
                let status = row.as_ref().unwrap();
                assert_eq!(status.instrument, mappings[index].instrument);
                assert_eq!(status.observed_at, received());
                assert!(!status.limit_orders);
            }
        }
        let empty = decode_status_snapshot(&[mapping()], json!({"tradingStatuses":[]}), received())
            .unwrap();
        assert!(matches!(empty.as_slice(), [None]));
    }

    #[rstest::rstest]
    fn trading_status_snapshot_rejects_invalid_evidence() {
        let row = json!({"instrumentUid":"verified-uid","tradingStatus":"SECURITY_TRADING_STATUS_NORMAL_TRADING"});

        for response in [
            json!({}),
            json!({"tradingStatuses":null}),
            json!({"tradingStatuses":[row,row]}),
            json!({"tradingStatuses":[{"instrumentUid":"foreign","tradingStatus":"status"}]}),
            json!({"tradingStatuses":[{"tradingStatus":"status"}]}),
            json!({"tradingStatuses":[{"instrumentUid":"verified-uid","tradingStatus":" "}]}),
            json!({"tradingStatuses":[{"instrumentUid":"verified-uid","tradingStatus":"status","apiTradeAvailableFlag":1}]}),
        ] {
            assert!(decode_status_snapshot(&[mapping()], response, received()).is_err());
        }
    }

    #[tokio::test]
    async fn snapshot_batches_preserve_order_and_unavailable_slots() {
        let mappings = snapshot_selection();
        let mut sizes = Vec::new();
        let result = collect_snapshot_batches(&mappings, |batch| {
            sizes.push(batch.len());
            async move {
                let rows = batch.iter().rev().map(|m| {
                    if m.uid == "uid-16" {
                        json!({"instrumentUid":m.uid,"lastPriceType":"LAST_PRICE_UNSPECIFIED"})
                    } else {
                        json!({"instrumentUid":m.uid,"lastPriceType":"LAST_PRICE_EXCHANGE","price":{"units":"100"},"time":"2025-02-03T07:00:00Z"})
                    }
                }).collect::<Vec<_>>();
                decode_last_snapshot(json!({"lastPrices":rows}), batch, true, None).await
            }
        }).await.unwrap();
        assert_eq!(sizes, [16, 16, 3]);
        assert_eq!(result.len(), mappings.len());

        for (index, row) in result.iter().enumerate() {
            assert_eq!(
                row.as_ref().map(|r| r.instrument),
                (index != 16).then_some(mappings[index].instrument)
            );
        }
    }

    #[tokio::test]
    async fn snapshot_batches_reject_invalid_selection_before_any_read() {
        let mappings = snapshot_selection();
        let mut duplicate_uid = mappings.clone();
        duplicate_uid[34].uid.clone_from(&mappings[0].uid);
        let mut duplicate_id = mappings.clone();
        duplicate_id[34].instrument = mappings[0].instrument;
        let mut invalid = mappings;
        invalid[34].lot_size = 0;

        for selection in [Vec::new(), duplicate_uid, duplicate_id, invalid] {
            let result = collect_snapshot_batches::<(), _>(&selection, |_| async {
                panic!("unexpected broker request")
            })
            .await;
            assert!(result.is_err());
        }
    }

    #[tokio::test]
    async fn snapshot_batches_stop_at_first_invalid_response() {
        let mappings = snapshot_selection();
        let mut calls = 0;
        let result = collect_snapshot_batches(&mappings, |batch| {
            calls += 1;
            let number = calls;
            async move {
                let rows = batch
                    .iter()
                    .map(|m| json!({"instrumentUid":m.uid}))
                    .collect::<Vec<_>>();
                let mut reply = json!({"closePrices":rows});
                if number == 2 {
                    reply["closePrices"][0]["instrumentUid"] = json!("uid-0");
                }
                decode_close_snapshot(reply, batch, None).await
            }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(calls, 2);
    }

    #[rstest::rstest]
    fn status_selection_requires_distinct_instruments_and_uids() {
        let mappings: Vec<_> = (0..17)
            .map(|id| MarketMapping {
                instrument: format!("S{id}.MOEX").parse().unwrap(),
                uid: format!("uid-{id}"),
                ..mapping()
            })
            .collect();
        assert!(validate_snapshot_batch(&[]).is_err());
        assert!(validate_snapshot_batch(&mappings[..16]).is_ok());
        assert!(validate_snapshot_batch(&mappings).is_err());
        let mut duplicate = mappings[1].clone();
        duplicate.uid.clone_from(&mappings[0].uid);
        assert!(validate_snapshot_batch(&[mappings[0].clone(), duplicate]).is_err());
        let mut duplicate = mappings[1].clone();
        duplicate.instrument = mappings[0].instrument;
        assert!(validate_snapshot_batch(&[mappings[0].clone(), duplicate]).is_err());
    }

    #[rstest::rstest]
    #[case("valid")]
    #[case("missing")]
    #[case("extra")]
    #[case("foreign")]
    #[case("duplicate")]
    #[case("empty")]
    #[case("malformed")]
    fn status_response_binds_permissions_by_uid_before_publication(#[case] fault: &str) {
        let mappings = [
            mapping(),
            MarketMapping {
                instrument: "SR280CM7-SPBOPT.MOEX".parse().unwrap(),
                uid: "option".into(),
                ..mapping()
            },
        ];
        let mut rows = vec![
            json!({"instrumentUid":"option","tradingStatus":"SECURITY_TRADING_STATUS_BREAK_IN_TRADING","apiTradeAvailableFlag":true}),
            json!({"instrumentUid":"verified-uid","tradingStatus":"SECURITY_TRADING_STATUS_NORMAL_TRADING","apiTradeAvailableFlag":true,"limitOrderAvailableFlag":true}),
        ];

        match fault {
            "missing" => rows.truncate(1),
            "extra" => rows.push(rows[1].clone()),
            "foreign" => rows[1]["instrumentUid"] = json!("foreign"),
            "duplicate" => rows[1]["instrumentUid"] = json!("option"),
            "empty" => rows[1]["tradingStatus"] = json!("  "),
            "malformed" => rows[1]["apiTradeAvailableFlag"] = json!("true"),
            _ => {}
        }
        let result = decode_statuses(&mappings, json!({"tradingStatuses":rows}), received());
        if fault != "valid" {
            assert!(result.is_err());
            return;
        }
        let statuses = result.unwrap();
        assert_eq!(statuses.len(), 2);
        for (status, mapping) in statuses.iter().zip(mappings) {
            assert_eq!(status.instrument, mapping.instrument);
            assert_eq!(status.observed_at, received());
            assert!(status.api_trading);
            assert!(!status.market_orders);
        }
        assert!(
            statuses[0]
                .require_exchange_order(OrderInstruction::LimitDay)
                .is_ok()
        );
        assert!(!statuses[1].limit_orders);
        assert!(
            statuses[1]
                .require_exchange_order(OrderInstruction::LimitDay)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case("DEALER_NORMAL_TRADING", true, true, true, false, false)]
    #[case("BREAK_IN_TRADING", true, true, true, false, false)]
    #[case("SESSION_CLOSE", true, true, true, false, false)]
    #[case("NOT_AVAILABLE_FOR_TRADING", true, true, true, false, false)]
    #[case("DISCRETE_AUCTION", true, true, true, false, false)]
    #[case("UNKNOWN", true, true, true, false, false)]
    #[case("NORMAL_TRADING", false, true, true, false, false)]
    #[case("NORMAL_TRADING", true, false, true, false, true)]
    #[case("NORMAL_TRADING", true, true, false, true, false)]
    #[case("TRADING_AT_CLOSING_AUCTION_PRICE", true, true, false, true, false)]
    fn exchange_order_requires_confirmed_trading(
        #[case] status: &str,
        #[case] api_trading: bool,
        #[case] limit_orders: bool,
        #[case] market_orders: bool,
        #[case] allow_limit: bool,
        #[case] allow_market: bool,
    ) {
        let observed = TradingStatus {
            instrument: mapping().instrument,
            source_status: format!("SECURITY_TRADING_STATUS_{status}"),
            limit_orders,
            market_orders,
            api_trading,
            observed_at: received(),
        };

        let event = observed.to_instrument_status();
        assert_eq!(event.instrument_id, observed.instrument);
        assert_eq!(event.reason.unwrap().as_str(), observed.source_status);
        assert_eq!(
            event.order_entry_permissions(),
            Some(OrderEntryPermissions {
                limit: limit_orders,
                market: market_orders
            })
        );

        for limit in [
            OrderInstruction::LimitDay,
            OrderInstruction::LimitIoc,
            OrderInstruction::LimitFok,
        ] {
            assert_eq!(observed.require_exchange_order(limit).is_ok(), allow_limit);
        }
        assert_eq!(
            observed
                .require_exchange_order(OrderInstruction::Market)
                .is_ok(),
            allow_market
        );
    }

    fn book() -> Value {
        json!({"instrumentUid": "verified-uid", "depth": 2, "orderbookTs": "2025-02-03T07:00:00Z",
            "bids": [{"price":{"units":"100","nano":250_000_000},"quantity":"3"},
                {"price":{"units":"100"},"quantity":"1"}],
            "asks": [{"price":{"units":"101"},"quantity":"2"}]})
    }

    #[rstest::rstest]
    fn dated_rest_book_checks_all_levels_against_one_publication() {
        let terms = share_terms(10, 10);
        let mut row = book();
        row["bids"][0]["price"]["nano"] = json!(255_000_000);
        let snapshot =
            decode_book_at(row.clone(), &mapping(), 2, received(), Some(&terms)).unwrap();
        let quote = snapshot.quote.unwrap();
        assert_eq!(quote.bid_price.as_decimal(), Decimal::new(100_255, 3));
        assert_eq!(quote.bid_size.as_decimal(), Decimal::from(3));
        assert_eq!(quote.ask_size.as_decimal(), Decimal::from(2));
        row["bids"][1]["price"]["nano"] = json!(1_000_000);
        assert!(decode_book_at(row, &mapping(), 2, received(), Some(&terms)).is_err());
    }

    #[tokio::test]
    async fn snapshot_prices_resolve_the_tick_at_each_exchange_event() {
        let terms = share_terms(10, 12);
        let mapping = mapping();
        let selection = std::slice::from_ref(&mapping);

        for (second, nano, expected) in [
            (9, 250_000_000, Some("100.25")),
            (9, 255_000_000, None),
            (10, 250_000_000, None),
            (11, 250_000_000, None),
            (12, 255_000_000, Some("100.255")),
            (13, 251_000_000, None),
        ] {
            let row = json!({
                "instrumentUid":"verified-uid",
                "price":{"units":"100","nano":nano},
                "time":format!("1970-01-01T00:00:{second:02}Z"),
                "lastPriceType":"LAST_PRICE_EXCHANGE",
            });
            let last = json!({"lastPrices":[row]});
            let close = json!({"closePrices":[row]});
            let trade = decode_last(last.clone(), &mapping, Some(&terms)).await;
            let session = decode_close(close.clone(), &mapping, Some(&terms)).await;
            let prices = decode_last_snapshot(last, selection, true, Some(&terms)).await;
            let closes = decode_close_snapshot(close, selection, Some(&terms)).await;

            if let Some(value) = expected {
                let trade = trade.unwrap();
                let session = session.unwrap();
                assert_eq!(trade.price.to_string(), value);
                assert_eq!(session.close_price.to_string(), value);
                assert_eq!(
                    prices.unwrap()[0].as_ref().unwrap().price.to_string(),
                    value
                );
                assert_eq!(
                    closes.unwrap()[0].as_ref().unwrap().close_price.to_string(),
                    value
                );
            } else {
                assert!(trade.is_err());
                assert!(session.is_err());
                assert!(prices.is_err());
                assert!(closes.is_err());
            }
        }
    }

    #[tokio::test]
    async fn dated_snapshots_distinguish_an_unpriced_slot_from_missing_terms() {
        let terms = share_terms(10, 10);
        let other = MarketMapping {
            instrument: InstrumentId::from("GAZP.MOEX"),
            uid: "other".into(),
            ..mapping()
        };
        let mappings = [mapping(), other];
        let first = json!({
            "instrumentUid":"verified-uid",
            "price":{"units":"100","nano":255_000_000},
            "time":"2025-02-03T07:00:00Z",
            "lastPriceType":"LAST_PRICE_EXCHANGE",
        });
        let absent = json!({"instrumentUid":"other","lastPriceType":"LAST_PRICE_UNSPECIFIED"});
        let rows = decode_last_snapshot(
            json!({"lastPrices":[absent,first]}),
            &mappings,
            true,
            Some(&terms),
        )
        .await
        .unwrap();
        assert_eq!(rows[0].as_ref().unwrap().price.to_string(), "100.255");
        assert!(rows[1].is_none());
        let closes = decode_close_snapshot(
            json!({"closePrices":[{"instrumentUid":"other"},first]}),
            &mappings,
            Some(&terms),
        )
        .await
        .unwrap();
        assert_eq!(
            closes[0].as_ref().unwrap().close_price.to_string(),
            "100.255"
        );
        assert!(closes[1].is_none());
        let mut second = first.clone();
        second["instrumentUid"] = json!("other");
        let last = decode_last_snapshot(
            json!({"lastPrices":[first,second]}),
            &mappings,
            true,
            Some(&terms),
        )
        .await
        .unwrap_err();
        let close = decode_close_snapshot(
            json!({"closePrices":[first,second]}),
            &mappings,
            Some(&terms),
        )
        .await
        .unwrap_err();

        for error in [last, close] {
            assert!(error.to_string().contains("GAZP.MOEX"));
            assert!(
                error
                    .to_string()
                    .contains("missing published terms coverage")
            );
        }
    }

    #[tokio::test]
    async fn batch_last_prices_preserve_event_times_and_validate_all_rows() {
        let mappings = [
            mapping(),
            MarketMapping {
                instrument: "CNYRUB_TOM-CETS.MOEX".parse().unwrap(),
                uid: "currency".into(),
                price_precision: 4,
                ..mapping()
            },
        ];
        let raw = json!({"lastPrices": [
            {"instrumentUid":"currency","price":{"units":"12","nano":345_600_000},"time":"2025-02-03T07:00:01Z","lastPriceType":"LAST_PRICE_EXCHANGE"},
            {"instrumentUid":"verified-uid","price":{"units":"100","nano":250_000_000},"time":"2025-02-03T07:00:00Z","lastPriceType":"LAST_PRICE_EXCHANGE"}
        ]});
        let prices = decode_last_prices(raw.clone(), &mappings, None)
            .await
            .unwrap();
        assert_eq!(prices.len(), 2);
        assert_eq!(prices[0].instrument, mappings[0].instrument);
        assert_eq!(prices[1].instrument, mappings[1].instrument);
        assert_eq!(prices[0].price, Price::from("100.25"));
        assert_eq!(prices[1].price, Price::from("12.3456"));
        assert!(prices[0].ts_event < prices[1].ts_event);
        assert_eq!(prices[1].ts_event, received());
        assert_eq!(prices[0].ts_init, prices[1].ts_init);

        for (path, value) in [
            ("/lastPrices/0/price/nano", json!(345_600_001)),
            ("/lastPrices/0/time", json!("1970-01-01T00:00:00Z")),
            ("/lastPrices/0/lastPriceType", json!("LAST_PRICE_DEALER")),
            ("/lastPrices/0/instrumentUid", json!("foreign")),
            ("/lastPrices/0/instrumentUid", json!("verified-uid")),
            ("/lastPrices", json!([raw["lastPrices"][0]])),
        ] {
            let mut bad = raw.clone();
            *bad.pointer_mut(path).unwrap() = value;
            assert!(decode_last_prices(bad, &mappings, None).await.is_err());
        }
    }

    #[tokio::test]
    async fn last_price_snapshot_distinguishes_unavailable_from_unverified() {
        let mappings = [
            mapping(),
            MarketMapping {
                instrument: "SR220CM7-SPBOPT.MOEX".parse().unwrap(),
                uid: "option".into(),
                ..mapping()
            },
            MarketMapping {
                instrument: "SRH7-SPBFUT.MOEX".parse().unwrap(),
                uid: "future".into(),
                ..mapping()
            },
        ];
        let missing = json!({"instrumentUid":"option","lastPriceType":"LAST_PRICE_UNSPECIFIED"});
        let first = json!({"instrumentUid":"verified-uid","price":{"units":"100","nano":250_000_000},"time":"2025-02-03T07:00:00Z","lastPriceType":"LAST_PRICE_EXCHANGE"});
        let last = json!({"instrumentUid":"future","price":{"units":"200"},"time":"2025-02-03T07:00:01Z","lastPriceType":"LAST_PRICE_EXCHANGE"});
        let raw = json!({"lastPrices":[last,first,missing]});
        let rows = decode_last_snapshot(raw.clone(), &mappings, true, None)
            .await
            .unwrap();
        let [Some(a), None, Some(b)] = rows.as_slice() else {
            panic!("expected an unpriced option in request order");
        };
        assert_eq!(a.instrument, mappings[0].instrument);
        assert_eq!(a.price, Price::from("100.25"));
        assert_eq!(b.instrument, mappings[2].instrument);
        assert_eq!(b.price, Price::from("200.00"));
        assert!(a.ts_event < b.ts_event && b.ts_event <= b.ts_init);
        assert_eq!(a.ts_init, b.ts_init);
        let error = decode_last_prices(raw, &mappings, None).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid snapshot for SR220CM7-SPBOPT.MOEX: missing exchange price"
        );
        let empty = json!({"lastPrices":[missing]});
        assert_eq!(
            decode_last_snapshot(empty.clone(), &mappings[1..2], true, None)
                .await
                .unwrap(),
            vec![None]
        );
        assert!(decode_last(empty, &mappings[1], None).await.is_err());

        for bad in [
            json!({"instrumentUid":"option"}),
            json!({"instrumentUid":"option","lastPriceType":"LAST_PRICE_EXCHANGE"}),
            json!({"instrumentUid":"option","lastPriceType":"LAST_PRICE_DEALER"}),
            json!({"instrumentUid":"option","lastPriceType":"LAST_PRICE_UNSPECIFIED","price":null}),
            json!({"instrumentUid":"option","lastPriceType":"LAST_PRICE_UNSPECIFIED","time":null}),
            json!({"instrumentUid":"option","lastPriceType":"LAST_PRICE_UNSPECIFIED","price":{"units":"1"},"time":"2025-02-03T07:00:00Z"}),
            json!({"instrumentUid":"option","lastPriceType":"LAST_PRICE_EXCHANGE","price":{"units":"0"},"time":"2025-02-03T07:00:00Z"}),
            json!({"instrumentUid":"option","lastPriceType":"LAST_PRICE_DEALER","price":{"units":"1"},"time":"2025-02-03T07:00:00Z"}),
        ] {
            let raw = json!({"lastPrices":[first,bad,last]});
            assert!(
                decode_last_snapshot(raw, &mappings, true, None)
                    .await
                    .is_err(),
                "{bad}"
            );
        }

        for rows in [
            json!([first, last]),
            json!([first, missing, last, missing]),
            json!([first,missing,last,{"instrumentUid":"unknown"}]),
        ] {
            assert!(
                decode_last_snapshot(json!({"lastPrices":rows}), &mappings, true, None)
                    .await
                    .is_err(),
                "{rows}"
            );
        }
    }

    #[tokio::test]
    async fn incomplete_snapshots_identify_all_unavailable_listings_in_request_order() {
        let mappings = [
            mapping(),
            MarketMapping {
                instrument: "SR220CM7-SPBOPT.MOEX".parse().unwrap(),
                uid: "option".into(),
                ..mapping()
            },
            MarketMapping {
                instrument: "SRH7-SPBFUT.MOEX".parse().unwrap(),
                uid: "future".into(),
                ..mapping()
            },
        ];
        let prices = json!({"lastPrices": [
            {"instrumentUid":"future"},
            {"instrumentUid":"option","price":{"units":"1"},"time":"2025-02-03T07:00:00Z","lastPriceType":"LAST_PRICE_EXCHANGE"},
        ]});
        let error = decode_last_prices(prices, &mappings, None)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid snapshot for SBER.MOEX: missing snapshot row, SRH7-SPBFUT.MOEX: missing exchange price"
        );

        let statuses = json!({"tradingStatuses":[
            {"instrumentUid":"future","tradingStatus":"SECURITY_TRADING_STATUS_NORMAL_TRADING"},
            {"instrumentUid":"option","tradingStatus":" "},
        ]});
        let error = decode_statuses(&mappings, statuses, received()).unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid snapshot for SBER.MOEX: missing snapshot row, SR220CM7-SPBOPT.MOEX: missing trading status"
        );

        let duplicate =
            json!({"lastPrices":[{"instrumentUid":"future"},{"instrumentUid":"future"}]});
        let error = decode_last_prices(duplicate, &mappings, None)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("duplicate snapshot response for SRH7-SPBFUT.MOEX")
        );
        let foreign = json!({"tradingStatuses":[{"instrumentUid":"untrusted"}]});
        let error = decode_statuses(&mappings, foreign, received()).unwrap_err();
        assert_eq!(error.to_string(), "unexpected snapshot response UID");
    }

    #[tokio::test]
    async fn last_price_reconciliation_checks_identity_source_and_clock_lead() {
        let now = get_atomic_clock_realtime().get_time_ns();
        let at = UnixNanos::from(now.as_u64() + 5_000_000);
        let mut row = json!({"lastPrices": [{
            "instrumentUid": "verified-uid",
            "price": {"units": "100", "nano": 250_000_000},
            "lastPriceType": "LAST_PRICE_EXCHANGE",
            "time": at.to_datetime_utc().to_string(),
        }]});
        let price = decode_last(row.clone(), &mapping(), None).await.unwrap();
        assert_eq!(price.ts_event, at);
        assert!(price.ts_init >= at);
        let invalid = UnixNanos::from(now.as_u64() + 60_000_000_000);
        row["lastPrices"][0]["time"] = json!(invalid.to_datetime_utc().to_string());
        assert!(decode_last(row.clone(), &mapping(), None).await.is_err());
        row["lastPrices"][0]["time"] = json!("1970-01-01T00:00:00Z");
        assert!(decode_last(row.clone(), &mapping(), None).await.is_err());
        row["lastPrices"][0]["time"] = json!(now.to_datetime_utc().to_string());
        row["lastPrices"][0]["instrumentUid"] = json!("other");
        assert!(decode_last(row.clone(), &mapping(), None).await.is_err());
        row["lastPrices"][0]["instrumentUid"] = json!("verified-uid");
        row["lastPrices"][0]["lastPriceType"] = json!("LAST_PRICE_DEALER");
        assert!(decode_last(row, &mapping(), None).await.is_err());
    }

    #[tokio::test]
    async fn session_close_snapshot_retains_unpriced_slots_and_shares_receipt_time() {
        let other = MarketMapping {
            instrument: InstrumentId::from("GAZP.MOEX"),
            uid: "other".into(),
            ..mapping()
        };
        let empty = MarketMapping {
            instrument: InstrumentId::from("SU52006RMFS2-TQOB.MOEX"),
            uid: "unpriced".into(),
            ..mapping()
        };
        let mappings = [mapping(), empty, other];
        let first = json!({"instrumentUid":"verified-uid","price":{"units":"100","nano":250_000_000},"time":"2025-02-03T07:00:01Z"});
        let second =
            json!({"instrumentUid":"other","price":{"units":"101"},"time":"2025-02-01T07:00:01Z"});
        let absent = json!({"instrumentUid":"unpriced","eveningSessionPrice":{"units":"102"},"eveningSessionPriceTime":"2025-02-03T08:00:00Z"});
        let reply = json!({"closePrices":[second,first,absent]});
        let rows = decode_close_snapshot(reply.clone(), &mappings, None)
            .await
            .unwrap();
        let [Some(a), None, Some(b)] = rows.as_slice() else {
            panic!("expected exactly one unpriced instrument in the middle");
        };
        assert_eq!(a.instrument_id, mappings[0].instrument);
        assert_eq!(a.close_price, Price::from("100.25"));
        assert_eq!(b.instrument_id, mappings[2].instrument);
        assert_eq!(b.close_price, Price::from("101.00"));
        assert_eq!(a.ts_init, b.ts_init);
        assert!(a.ts_init >= a.ts_event && a.ts_event > b.ts_event);
        let error = decode_closes(reply, &mappings, None).await.unwrap_err();
        assert!(error.to_string().contains("SU52006RMFS2-TQOB.MOEX"));
        let none = json!({"closePrices":[absent,{"instrumentUid":"other"},{"instrumentUid":"verified-uid"}]});
        assert_eq!(
            decode_close_snapshot(none, &mappings, None).await.unwrap(),
            vec![None; 3]
        );
    }

    #[tokio::test]
    async fn session_close_snapshot_rejects_malformed_rows_and_ambiguous_membership() {
        let mappings = [
            mapping(),
            MarketMapping {
                instrument: InstrumentId::from("GAZP.MOEX"),
                uid: "other".into(),
                ..mapping()
            },
        ];
        let empty = json!({"instrumentUid":"verified-uid"});
        let valid =
            json!({"instrumentUid":"other","price":{"units":"101"},"time":"2025-02-01T07:00:01Z"});

        for rows in [
            json!([empty]),
            json!([valid]),
            json!([valid, empty, empty]),
            json!([valid,empty,{"instrumentUid":"extra"}]),
            json!([empty,{"instrumentUid":"other","price":null,"time":null}]),
            json!([empty,{"instrumentUid":"other","price":{"units":"101"}}]),
            json!([empty,{"instrumentUid":"other","time":"2025-02-01T07:00:01Z"}]),
            json!([empty,{"instrumentUid":"other","price":{"units":"0"},"time":"2025-02-01T07:00:01Z"}]),
            json!([empty,{"instrumentUid":"other","price":{"units":"101","nano":1},"time":"2025-02-01T07:00:01Z"}]),
            json!([empty,{"instrumentUid":"other","price":{"units":"101"},"time":"2100-01-01T00:00:00Z"}]),
        ] {
            assert!(
                decode_close_snapshot(json!({"closePrices":rows}), &mappings, None)
                    .await
                    .is_err(),
                "{rows}"
            );
        }
    }

    #[tokio::test]
    async fn session_closes_preserve_order_and_distinct_dates_or_fail_together() {
        let other = MarketMapping {
            instrument: InstrumentId::from("GAZP.MOEX"),
            uid: "other".into(),
            ..mapping()
        };
        let mappings = [mapping(), other];
        let first = json!({"instrumentUid":"verified-uid","price":{"units":"100","nano":250_000_000},"time":"2025-02-03T07:00:01Z"});
        let second =
            json!({"instrumentUid":"other","price":{"units":"101"},"time":"2025-02-01T07:00:01Z"});
        let closes = decode_closes(json!({"closePrices":[second,first]}), &mappings, None)
            .await
            .unwrap();
        assert_eq!(closes.len(), 2);
        for (c, m) in closes.iter().zip(&mappings) {
            assert_eq!(c.instrument_id, m.instrument);
            assert_eq!(c.close_type, InstrumentCloseType::EndOfSession);
        }
        assert_eq!(closes[0].close_price, Price::from("100.25"));
        assert_eq!(closes[1].close_price, Price::from("101.00"));
        assert_eq!(closes[0].ts_init, closes[1].ts_init);
        assert!(closes[0].ts_init >= closes[0].ts_event);
        assert!(closes[0].ts_event > closes[1].ts_event);

        for rows in [
            json!([first]),
            json!([first, second, second]),
            json!([first,{"instrumentUid":"other"}]),
            json!([first,second,{"instrumentUid":"foreign"}]),
        ] {
            assert!(
                decode_closes(json!({"closePrices":rows}), &mappings, None)
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn session_close_requires_one_dated_price_for_verified_uid() {
        let row = json!({
            "instrumentUid": "verified-uid",
            "price": {"units":"100","nano":250_000_000},
            "time":"2025-02-03T07:00:01Z",
            "eveningSessionPrice": {"units":"101"},
            "eveningSessionPriceTime":"2025-02-03T08:00:00Z"
        });
        let value = json!({"closePrices":[row]});
        let close = decode_close(value.clone(), &mapping(), None).await.unwrap();
        assert_eq!(close.instrument_id, mapping().instrument);
        assert_eq!(close.close_price, Price::from("100.25"));
        assert_eq!(close.close_type, InstrumentCloseType::EndOfSession);
        assert_eq!(close.ts_event, received());
        assert!(close.ts_init >= close.ts_event);

        for prices in [json!([]), json!([row, row]), Value::Null] {
            assert!(
                decode_close(json!({"closePrices":prices}), &mapping(), None)
                    .await
                    .is_err()
            );
        }

        for (key, bad) in [
            ("instrumentUid", json!("other")),
            ("time", Value::Null),
            ("time", json!("1970-01-01T00:00:00Z")),
            ("time", json!("2100-01-01T00:00:00Z")),
            ("price", json!({"units":"0"})),
            ("price", json!({"units":"100","nano":1})),
            ("price", Value::Null),
        ] {
            let mut invalid = value.clone();
            invalid["closePrices"][0][key] = bad;
            assert!(
                decode_close(invalid, &mapping(), None).await.is_err(),
                "{key}"
            );
        }
    }

    #[tokio::test]
    async fn empty_book_never_borrows_a_session_price_or_timestamp() {
        let mut row = json!({
            "instrumentUid": "verified-uid", "depth": 2, "bids": [], "asks": [],
            "closePrice": {"units":"101"}, "closePriceTs": "2025-02-03T07:00:00Z"
        });
        let err = book_receipt_time(&row).await.unwrap_err();
        assert!(err.to_string().contains("order book unavailable"));
        row["orderbookTs"] = Value::Null;
        assert!(book_receipt_time(&row).await.is_err());
        row["asks"] = book()["asks"].clone();
        let err = book_receipt_time(&row).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("missing T-Bank order book exchange timestamp")
        );
        row["asks"] = json!([]);
        row["orderbookTs"] = json!("2025-02-03T07:00:01Z");
        let init = book_receipt_time(&row).await.unwrap();
        let snapshot = decode_book(row, &mapping(), 2, init).unwrap();
        assert_eq!(snapshot.depth.ts_event, received());
        assert!(snapshot.quote.is_none());
    }

    #[tokio::test]
    async fn snapshot_receipt_preserves_exchange_time_and_rejects_excessive_lead() {
        for key in ["orderbookTs", "orderBookTs"] {
            let mut row = book();
            row.as_object_mut().unwrap().remove("orderbookTs");
            let now = get_atomic_clock_realtime().get_time_ns();
            let at = UnixNanos::from(now.as_u64() + 5_000_000);
            row[key] = json!(at.to_datetime_utc().to_string());
            assert!(decode_book(row.clone(), &mapping(), 2, now).is_err());
            let init = book_receipt_time(&row).await.unwrap();
            let quote = decode_book(row.clone(), &mapping(), 2, init)
                .unwrap()
                .quote
                .unwrap();
            assert_eq!(quote.ts_event, at);
            assert!(quote.ts_init >= at);
            let invalid = UnixNanos::from(now.as_u64() + 60_000_000_000);
            row[key] = json!(invalid.to_datetime_utc().to_string());
            assert!(book_receipt_time(&row).await.is_err());
        }
    }

    #[rstest::rstest]
    fn empty_futures_book_exposes_only_a_dated_reference_price() {
        let mut row = json!({
            "instrumentUid":"verified-uid", "depth":1, "bids":[], "asks":[],
            "closePrice":{"units":"100"}, "closePriceTs":"2025-02-03T07:00:00Z"
        });
        let FuturesMark::Close(price, at) =
            futures_mark(row.clone(), &mapping(), received()).unwrap()
        else {
            panic!("expected close");
        };
        assert_eq!(price.as_decimal(), Decimal::from(100));
        assert_eq!(at.as_u64(), received().as_u64() - 1_000_000_000);
        assert!(decode_book(row.clone(), &mapping(), 1, received()).is_err());
        row["instrumentUid"] = json!("other");
        assert!(futures_mark(row.clone(), &mapping(), received()).is_err());
        row["instrumentUid"] = json!("verified-uid");
        row["closePriceTs"] = json!("2025-02-03T07:01:00Z");
        assert!(futures_mark(row.clone(), &mapping(), received()).is_err());
        row["closePriceTs"] = json!("2025-02-03T07:00:00Z");
        row["asks"] = book()["asks"].clone();
        assert!(futures_mark(row, &mapping(), received()).is_err());
    }

    #[rstest::rstest]
    fn empty_futures_book_requires_a_close_timestamp() {
        let row = json!({
            "instrumentUid":"verified-uid", "depth":1, "bids":[], "asks":[],
            "closePrice":{"units":"0"}, "closePriceTs":null,
            "lastPrice":{"units":"100"}, "lastPriceTs":"2025-02-03T07:00:00Z"
        });
        let error = futures_mark(row, &mapping(), received()).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("missing futures close timestamp")
        );
    }

    #[rstest::rstest]
    fn book_age_checks_exchange_time_even_without_a_quote() {
        let mut row = book();

        for sides in [2, 1, 0] {
            if sides < 2 {
                row["asks"] = json!([]);
            }

            if sides == 0 {
                row["bids"] = json!([]);
            }
            let snapshot = decode_book(row.clone(), &mapping(), 2, received()).unwrap();
            assert_eq!(snapshot.quote.is_some(), sides == 2);
            snapshot.check_age(None).unwrap();
            snapshot.check_age(NonZeroU64::new(1_000_000_000)).unwrap();
            let err = snapshot
                .check_age(NonZeroU64::new(999_999_999))
                .unwrap_err();
            assert!(err.to_string().contains("age=1000000000ns"));
        }
    }

    #[rstest::rstest]
    fn snapshot_maps_native_units_and_does_not_invent_second_side() {
        let result = decode_book(book(), &mapping(), 2, received()).unwrap();
        assert_eq!(result.depth.bids.len(), 2);
        let quote = result.quote.unwrap();
        assert_eq!(quote.bid_price.as_decimal(), Decimal::new(10025, 2));
        assert_eq!(quote.bid_size.as_decimal(), Decimal::from(30));
        assert_eq!(quote.ask_size.as_decimal(), Decimal::from(20));
        assert_eq!(quote.ts_event.as_u64(), received().as_u64() - 1_000_000_000);
        let mut one_side = book();
        one_side["asks"] = json!([]);
        assert!(
            decode_book(one_side, &mapping(), 2, received())
                .unwrap()
                .quote
                .is_none()
        );
    }

    #[rstest::rstest]
    fn current_quote_batch_retains_exchange_time_and_checks_age_at_completion() {
        let mut second = mapping();
        second.instrument = InstrumentId::from("SECOND.MOEX");
        second.uid = "second".into();
        let now = UnixNanos::from(received().as_u64() + 1_000_000_000);
        let mut other = book();
        other["instrumentUid"] = json!("second");
        other["orderbookTs"] = json!("2025-02-03T07:00:01Z");
        let batch = || {
            vec![
                decode_book(book(), &mapping(), 2, received()).unwrap(),
                decode_book(other.clone(), &second, 2, now).unwrap(),
            ]
        };
        let quote_batch = |images: Vec<MarketSnapshot>, at, limit| {
            let mut pending = QuoteBatch::default();

            for image in images {
                pending.push(&image, limit)?;
            }
            pending.finish(at, limit)
        };
        let quotes = quote_batch(batch(), now, NonZeroU64::new(2_000_000_000)).unwrap();
        assert_eq!(quotes.len(), 2);
        assert_eq!(quotes[0].instrument_id, mapping().instrument);
        assert_eq!(quotes[1].instrument_id, second.instrument);
        assert_eq!(quotes[0].bid_size.as_decimal(), Decimal::from(30));
        assert_eq!(quotes[1].ask_size.as_decimal(), Decimal::from(20));
        assert_eq!(
            quotes[0].ts_event.as_u64() + 1_000_000_000,
            quotes[1].ts_event.as_u64()
        );
        assert!(quotes.iter().all(|q| q.ts_init == now));
        assert!(quote_batch(batch(), now, NonZeroU64::new(1_999_999_999)).is_err());
        assert!(quote_batch(batch(), received(), None).is_err());
        let mut regressed = batch();
        regressed.reverse();
        assert!(quote_batch(regressed, now, None).is_err());
        let mut pending = QuoteBatch::default();
        let limit = NonZeroU64::new(1_999_999_999);
        let [first, second]: [MarketSnapshot; 2] = batch().try_into().unwrap();
        pending.push(&first, limit).unwrap();
        assert!(pending.push(&second, limit).is_err());
        let mut incomplete = batch();
        incomplete[1].quote = None;
        assert!(quote_batch(incomplete, now, None).is_err());
    }

    #[rstest::rstest]
    fn quote_batch_checks_the_oldest_event_across_a_large_selection() {
        let mappings = snapshot_selection();
        let limit = NonZeroU64::new(1_000_000_000);
        let mut batch = QuoteBatch::default();

        for (i, mapping) in mappings.iter().enumerate() {
            let mut row = book();
            row["instrumentUid"] = json!(mapping.uid);
            if i != 16 {
                row["orderbookTs"] = json!("2025-02-03T07:00:01Z");
            }
            batch
                .push(&decode_book(row, mapping, 2, received()).unwrap(), limit)
                .unwrap();
        }
        let later = UnixNanos::from(received().as_u64() + 1);
        assert!(
            batch
                .finish(later, limit)
                .unwrap_err()
                .to_string()
                .contains("S16.MOEX")
        );
    }

    #[rstest::rstest]
    fn invalid_depth_crossed_book_and_identity_are_rejected() {
        let mut value = book();
        value["instrumentUid"] = json!("other");
        assert!(decode_book(value, &mapping(), 2, received()).is_err());
        let mut value = book();
        value["asks"][0]["price"] = json!({"units":"100"});
        assert!(decode_book(value, &mapping(), 2, received()).is_err());
        let mut value = book();
        value["bids"][1] = value["bids"][0].clone();
        assert!(decode_book(value, &mapping(), 2, received()).is_err());
        assert!(decode_book(book(), &mapping(), 1, received()).is_err());
    }

    #[rstest::rstest]
    fn recent_anonymous_trades_keep_equal_records_and_exact_lots() {
        let row = json!({"instrumentUid":"verified-uid","time":"2025-02-03T07:00:00Z",
            "price":{"units":"100","nano":250_000_000},"quantity":"3",
            "direction":"TRADE_DIRECTION_BUY","tradeSource":"TRADE_SOURCE_EXCHANGE"});
        let rows = json!({"trades":[row.clone(), row]});
        let result = decode_trades(
            &serde_json::from_value::<Trades>(rows).unwrap().trades,
            &mapping(),
            "2025-02-03T06:59:00Z".parse().unwrap(),
            "2025-02-03T07:00:01Z".parse().unwrap(),
            received(),
            None,
            Timestamp::MIN..=Timestamp::MAX,
        )
        .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0], result[1]);
        assert_eq!(result[0].quantity.as_decimal(), Decimal::from(30));
    }

    #[rstest::rstest]
    fn trade_window_covers_inclusive_end_and_rejects_expired_buckets() {
        let start = "2025-02-03T06:59:46.975Z".parse().unwrap();
        let end = "2025-02-03T07:00:00Z".parse().unwrap();
        let now = "2025-02-03T07:58:59Z".parse().unwrap();
        let expected = (
            "2025-02-03T06:59:00Z".parse().unwrap(),
            "2025-02-03T07:01:00Z".parse().unwrap(),
        );
        assert_eq!(trade_window(start, end, now).unwrap(), expected);
        assert!(trade_window(start, end, "2025-02-03T07:59:00Z".parse().unwrap()).is_err());
        assert!(trade_window(end, start, now).is_err());
        assert!(trade_window(start, now, end).is_err());
    }

    #[rstest::rstest]
    fn trade_history_requires_exchange_source() {
        let mut row = json!({"instrumentUid":"verified-uid","time":"2025-02-03T07:00:00Z",
            "price":{"units":"100"},"quantity":"3","direction":"TRADE_DIRECTION_BUY"});

        for source in [None, Some("TRADE_SOURCE_DEALER"), Some("TRADE_SOURCE_ALL")] {
            row["tradeSource"] = json!(source);
            assert!(
                decode_trades(
                    &serde_json::from_value::<Trades>(json!({"trades":[row.clone()]}))
                        .unwrap()
                        .trades,
                    &mapping(),
                    "2025-02-03T06:59:00Z".parse().unwrap(),
                    "2025-02-03T07:00:01Z".parse().unwrap(),
                    received(),
                    None,
                    Timestamp::MIN..=Timestamp::MAX
                )
                .is_err()
            );
        }
    }

    #[rstest::rstest]
    fn trade_history_separates_receipt_order_from_simulated_availability() {
        let tick = |event: u64, receipt: u64| TradeTick {
            ts_event: event.into(),
            ts_init: receipt.into(),
            ..TradeTick::default()
        };
        let mut peer = tick(3, 10);
        peer.instrument_id = InstrumentId::from("OTHER.MOEX");
        let history = TradeHistory::new(vec![tick(5, 10), peer, tick(1, 11), tick(3, 10)], None);
        let observed = history.replay(ReplayAvailability::Observed).unwrap();
        assert_eq!(observed, [peer, tick(3, 10), tick(5, 10), tick(1, 11)]);
        let simulated = history
            .replay(ReplayAvailability::AssumedDelayNs(7))
            .unwrap();
        assert_eq!(simulated, [tick(1, 8), peer, tick(3, 10), tick(5, 12)]);
        assert!(
            history
                .replay(ReplayAvailability::AssumedDelayNs(u64::MAX))
                .is_err()
        );
        assert_eq!(
            history.replay(ReplayAvailability::Observed).unwrap(),
            observed
        );
        let limited = TradeHistory::new(observed, Some(1));
        assert_eq!(
            limited.replay(ReplayAvailability::Observed).unwrap(),
            [tick(5, 10)]
        );
    }

    #[rstest::rstest]
    fn trade_page_identity_preserves_occurrences_and_ignores_receipt_clocks() {
        let first = TradeTick {
            ts_event: 1.into(),
            ts_init: 10.into(),
            price: Price::from("12.34"),
            size: Quantity::from("10"),
            ..TradeTick::default()
        };
        let later = TradeTick {
            ts_init: 20.into(),
            ..first
        };
        let other = TradeTick {
            price: Price::from("12.35"),
            ..later
        };
        let history = TradeHistory::new(vec![first, other], None);
        assert_eq!(history.event_ticks(), &[first, other]);
        let hash = history.event_sha256();
        assert_eq!(
            hash,
            TradeHistory::new(vec![later, other], None).event_sha256()
        );

        for rows in [
            vec![first],
            vec![other, first],
            vec![first, first],
            vec![first, first, other],
        ] {
            assert_ne!(hash, TradeHistory::new(rows, None).event_sha256());
        }
    }

    #[rstest::rstest]
    fn catalog_partitions_preserve_request_order_and_exact_dated_values() {
        let first = InstrumentId::from("Z.MOEX");
        let second = InstrumentId::from("A.MOEX");
        let tick = |instrument_id, event: u64, receipt: u64, price, size| TradeTick {
            instrument_id,
            ts_event: event.into(),
            ts_init: receipt.into(),
            price,
            size,
            ..TradeTick::default()
        };
        let early = tick(first, 2, 12, Price::from("11.25"), Quantity::from("10"));
        let late = tick(first, 3, 11, Price::from("11.255"), Quantity::from("1.0"));
        let other = tick(second, 1, 10, Price::from("44.1"), Quantity::from("7"));
        let history = TradeHistory::new(vec![early, late, other], None);
        let observed = history
            .catalog_partitions(ReplayAvailability::Observed)
            .unwrap();
        assert_eq!(observed.len(), 2);
        assert_eq!(observed[0], [late, early]);
        assert_eq!(observed[1], [other]);
        assert_eq!(observed[0][1].price.to_string(), "11.250");
        assert_eq!(observed[0][1].size.to_string(), "10.0");
        assert_eq!(observed[1][0].price.to_string(), "44.1");
        let simulated = history
            .catalog_partitions(ReplayAvailability::AssumedDelayNs(5))
            .unwrap();
        assert_eq!(simulated[0][0].ts_init.as_u64(), 7);
        assert_eq!(simulated[0][1].ts_init.as_u64(), 8);
        assert_eq!(simulated[1][0].ts_init.as_u64(), 6);
        assert!(
            history
                .catalog_partitions(ReplayAvailability::AssumedDelayNs(u64::MAX))
                .is_err()
        );
        let original = history.replay(ReplayAvailability::Observed).unwrap();
        assert_eq!(original[2].price.to_string(), "11.25");
        assert_eq!(original[2].size.to_string(), "10");
        assert_eq!(original[2].ts_init.as_u64(), 12);
    }

    #[rstest::rstest]
    fn historical_batch_limits_the_newest_ticks_after_stable_sorting() {
        let tick = |ts: u64| TradeTick {
            ts_event: ts.into(),
            ts_init: 10_u64.into(),
            ..TradeTick::default()
        };
        let mut other = tick(3);
        other.instrument_id = InstrumentId::from("OTHER.MOEX");
        let history = TradeHistory::new(vec![tick(5), other, tick(1), tick(3)], Some(3));
        let ticks = history.into_batch(15_u64.into()).unwrap();
        assert_eq!(ticks.len(), 3);
        assert_eq!(ticks[0].instrument_id, other.instrument_id);
        assert_eq!(ticks[1].ts_event.as_u64(), 3);
        assert_eq!(ticks[2].ts_event.as_u64(), 5);
        assert!(ticks.iter().all(|tick| tick.ts_init.as_u64() == 15));
        assert!(
            TradeHistory::new(ticks, None)
                .into_batch(14_u64.into())
                .is_err()
        );
    }
}

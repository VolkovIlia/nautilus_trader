//! Fixed acknowledged exchange candle and anonymous trade streams.
//! Protocol: RussianInvestments/investAPI@3eaf23a25f598fe483c913184acdbd9132bc68d2.
//! No stable venue trade IDs are supplied by the public trade stream.

use std::{
    collections::HashMap,
    fmt::{Debug, Display},
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::{UnixNanos, string::secret::SecretString};
use nautilus_model::{
    data::{Bar, TradeTick},
    enums::AggressorSide,
    financial::TermsBook,
    identifiers::TradeId,
};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use tonic::Streaming;

use crate::{
    BarMapping,
    grpc::{
        Interrupted, SubscriptionIdentity, open_stream, stream_error, stream_init_time, timestamp,
    },
    market::{AnonymousTrade, MarketMapping, TradeDirection},
    tbank::Environment,
};

mod wire {
    use prost::Message;

    pub(super) use crate::grpc::Ping;
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Request {
        #[prost(message, optional, tag = "1")]
        pub(super) candles: Option<CandleRequest>,
        #[prost(message, optional, tag = "3")]
        pub(super) trades: Option<TradeRequest>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct CandleRequest {
        #[prost(int32, tag = "1")]
        pub(super) action: i32,
        #[prost(message, repeated, tag = "2")]
        pub(super) instruments: Vec<CandleInstrument>,
        #[prost(bool, tag = "3")]
        pub(super) waiting_close: bool,
        #[prost(int32, optional, tag = "9")]
        pub(super) source: Option<i32>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct CandleInstrument {
        #[prost(int32, tag = "2")]
        pub(super) interval: i32,
        #[prost(string, tag = "3")]
        pub(super) uid: String,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct TradeRequest {
        #[prost(int32, tag = "1")]
        pub(super) action: i32,
        #[prost(message, repeated, tag = "2")]
        pub(super) instruments: Vec<TradeInstrument>,
        #[prost(int32, tag = "3")]
        pub(super) source: i32,
        #[prost(bool, tag = "4")]
        pub(super) with_open_interest: bool,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct TradeInstrument {
        #[prost(string, tag = "2")]
        pub(super) uid: String,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Response {
        #[prost(message, optional, tag = "1")]
        pub(super) candle_ack: Option<CandleAck>,
        #[prost(message, optional, tag = "3")]
        pub(super) trade_ack: Option<TradeAck>,
        #[prost(message, optional, tag = "5")]
        pub(super) candle: Option<Candle>,
        #[prost(message, optional, tag = "6")]
        pub(super) trade: Option<Trade>,
        #[prost(message, optional, tag = "9")]
        pub(super) ping: Option<Ping>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct CandleAck {
        #[prost(message, repeated, tag = "2")]
        pub(super) subscriptions: Vec<CandleSubscription>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct CandleSubscription {
        #[prost(int32, tag = "2")]
        pub(super) interval: i32,
        #[prost(int32, tag = "3")]
        pub(super) status: i32,
        #[prost(string, tag = "4")]
        pub(super) uid: String,
        #[prost(bool, tag = "5")]
        pub(super) waiting_close: bool,
        #[prost(string, tag = "6")]
        pub(super) stream_id: String,
        #[prost(string, tag = "7")]
        pub(super) subscription_id: String,
        #[prost(int32, tag = "8")]
        pub(super) action: i32,
        #[prost(int32, optional, tag = "9")]
        pub(super) source: Option<i32>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct TradeAck {
        #[prost(message, repeated, tag = "2")]
        pub(super) subscriptions: Vec<TradeSubscription>,
        #[prost(int32, tag = "3")]
        pub(super) source: i32,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct TradeSubscription {
        #[prost(int32, tag = "2")]
        pub(super) status: i32,
        #[prost(string, tag = "3")]
        pub(super) uid: String,
        #[prost(string, tag = "4")]
        pub(super) stream_id: String,
        #[prost(string, tag = "5")]
        pub(super) subscription_id: String,
        #[prost(bool, tag = "6")]
        pub(super) with_open_interest: bool,
        #[prost(int32, tag = "7")]
        pub(super) action: i32,
    }
    #[derive(Clone, Copy, PartialEq, Message)]
    pub(super) struct Quotation {
        #[prost(int64, tag = "1")]
        pub(super) units: i64,
        #[prost(int32, tag = "2")]
        pub(super) nano: i32,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Candle {
        #[prost(int32, tag = "2")]
        pub(super) interval: i32,
        #[prost(message, optional, tag = "3")]
        pub(super) open: Option<Quotation>,
        #[prost(message, optional, tag = "4")]
        pub(super) high: Option<Quotation>,
        #[prost(message, optional, tag = "5")]
        pub(super) low: Option<Quotation>,
        #[prost(message, optional, tag = "6")]
        pub(super) close: Option<Quotation>,
        #[prost(int64, tag = "7")]
        pub(super) volume: i64,
        #[prost(message, optional, tag = "8")]
        pub(super) time: Option<prost_types::Timestamp>,
        #[prost(message, optional, tag = "9")]
        pub(super) last_trade: Option<prost_types::Timestamp>,
        #[prost(string, tag = "10")]
        pub(super) uid: String,
        #[prost(int32, tag = "19")]
        pub(super) source: i32,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Trade {
        #[prost(int32, tag = "2")]
        pub(super) direction: i32,
        #[prost(message, optional, tag = "3")]
        pub(super) price: Option<Quotation>,
        #[prost(int64, tag = "4")]
        pub(super) quantity: i64,
        #[prost(message, optional, tag = "5")]
        pub(super) time: Option<prost_types::Timestamp>,
        #[prost(string, tag = "6")]
        pub(super) uid: String,
        #[prost(int32, tag = "7")]
        pub(super) source: i32,
    }
}
impl wire::Response {
    fn event_time(&self) -> Option<prost_types::Timestamp> {
        self.trade
            .as_ref()
            .and_then(|trade| trade.time)
            .or_else(|| self.ping.as_ref().and_then(|ping| ping.time))
    }
}

const EXCHANGE: i32 = 1;
const TRADE_IDLE: Duration = Duration::from_secs(150);

fn trade_heartbeat(
    ping: &wire::Ping,
    stream: Option<&str>,
    received: UnixNanos,
    previous: Option<UnixNanos>,
) -> anyhow::Result<UnixNanos> {
    let at = ping.checked_at(stream, received, previous)?;
    anyhow::ensure!(
        Duration::from_nanos(received.as_u64() - at.as_u64()) <= TRADE_IDLE,
        "stale trade heartbeat"
    );
    Ok(at)
}
pub(crate) fn interval(minutes: usize) -> anyhow::Result<i32> {
    Ok(crate::tbank::candle_intervals(minutes)?.1)
}

fn decimal(q: Option<wire::Quotation>) -> anyhow::Result<Decimal> {
    let q = q.context("missing quotation")?;
    anyhow::ensure!(
        (-999_999_999..=999_999_999).contains(&q.nano),
        "invalid quotation nano"
    );
    anyhow::ensure!(
        q.units == 0 || q.nano == 0 || (q.units > 0) == (q.nano > 0),
        "mixed-sign quotation"
    );
    Ok(Decimal::from_i128_with_scale(
        i128::from(q.units) * 1_000_000_000 + i128::from(q.nano),
        9,
    ))
}
#[derive(Clone, Debug)]
pub(crate) enum Selection {
    Candles(BarMapping, String),
    Trades(MarketMapping),
}
impl Selection {
    // Anonymous trades have no reliable overlap identity.
    pub(crate) fn can_recover(&self, error: &anyhow::Error) -> bool {
        matches!(self, Self::Candles(..)) && error.is::<Interrupted>()
    }

    fn observation_timeout(&self, grace: Duration) -> anyhow::Result<Duration> {
        match self {
            Self::Candles(mapping, _) => {
                let seconds = u64::try_from(mapping.minutes()?)?
                    .checked_mul(60)
                    .context("candle interval overflow")?;
                Duration::from_secs(seconds)
                    .checked_add(grace)
                    .context("candle observation timeout overflow")
            }
            Self::Trades(_) => Ok(grace),
        }
    }

    fn request(&self) -> anyhow::Result<wire::Request> {
        match self {
            Self::Candles(mapping, uid) => {
                crate::common::segment(uid)?;
                anyhow::ensure!(
                    mapping.volume_multiplier.fract().is_zero(),
                    "lot size must be integral"
                );
                Ok(wire::Request {
                    candles: Some(wire::CandleRequest {
                        action: 1,
                        instruments: vec![wire::CandleInstrument {
                            interval: interval(mapping.minutes()?)?,
                            uid: uid.clone(),
                        }],
                        waiting_close: true,
                        source: Some(EXCHANGE),
                    }),
                    trades: None,
                })
            }
            Self::Trades(mapping) => {
                mapping.validate()?;
                Ok(wire::Request {
                    candles: None,
                    trades: Some(wire::TradeRequest {
                        action: 1,
                        instruments: vec![wire::TradeInstrument {
                            uid: mapping.uid.clone(),
                        }],
                        source: EXCHANGE,
                        with_open_interest: false,
                    }),
                })
            }
        }
    }
}
/// One normalized market observation; trades remain anonymous.
#[derive(Clone, Debug)]
pub enum MarketObservation {
    Candle(Bar),
    Trade(AnonymousTrade),
}
#[derive(Debug)]
struct Gate {
    terms: Option<Arc<TermsBook>>,
    selection: Selection,
    identity: Option<SubscriptionIdentity>,
    last: Option<UnixNanos>,
    last_ping: Option<UnixNanos>,
    failed: bool,
}
fn ensure_single_payload(r: &wire::Response) -> anyhow::Result<()> {
    let count = usize::from(r.candle_ack.is_some())
        + usize::from(r.trade_ack.is_some())
        + usize::from(r.candle.is_some())
        + usize::from(r.trade.is_some())
        + usize::from(r.ping.is_some());
    anyhow::ensure!(count == 1, "unexpected or ambiguous stream response");

    Ok(())
}

impl Gate {
    fn new(selection: Selection) -> Self {
        Self {
            selection,
            terms: None,
            identity: None,
            last: None,
            last_ping: None,
            failed: false,
        }
    }
    fn acknowledge(&mut self, stream_id: String, subscription_id: String) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.identity.is_none() && !stream_id.is_empty() && !subscription_id.is_empty(),
            "invalid or duplicate acknowledgement"
        );
        self.identity = Some(SubscriptionIdentity {
            stream_id,
            subscription_id,
        });
        Ok(())
    }
    fn accept(
        &mut self,
        response: wire::Response,
        received: UnixNanos,
    ) -> anyhow::Result<Option<MarketObservation>> {
        anyhow::ensure!(!self.failed, "stream already invalidated");
        let result = self.inner(response, received);
        if result.is_err() {
            self.failed = true;
            self.identity = None;
        }
        result
    }
    fn inner(
        &mut self,
        r: wire::Response,
        received: UnixNanos,
    ) -> anyhow::Result<Option<MarketObservation>> {
        ensure_single_payload(&r)?;

        if let Some(ping) = r.ping {
            let stream = self.identity.as_ref().map(|id| id.stream_id.as_str());
            self.last_ping = Some(match self.selection {
                Selection::Trades(_) => trade_heartbeat(&ping, stream, received, self.last_ping)?,
                Selection::Candles(..) => ping.checked_at(stream, received, self.last_ping)?,
            });
            return Ok(None);
        }

        match &self.selection {
            Selection::Candles(mapping, uid) => {
                if let Some(mut ack) = r.candle_ack {
                    anyhow::ensure!(
                        ack.subscriptions.len() == 1,
                        "unexpected candle acknowledgement"
                    );
                    let a = ack
                        .subscriptions
                        .pop()
                        .context("missing candle acknowledgement")?;
                    anyhow::ensure!(
                        a.uid == *uid
                            && a.interval == interval(mapping.minutes()?)?
                            && a.waiting_close
                            && a.source == Some(EXCHANGE)
                            && a.status == 1
                            && a.action == 1,
                        "candle subscription refused or mismatched"
                    );
                    self.acknowledge(a.stream_id, a.subscription_id)?;
                    return Ok(None);
                }
                anyhow::ensure!(
                    self.identity.is_some(),
                    "candle arrived before acknowledgement"
                );
                let c = r.candle.context("unexpected candle stream payload")?;
                let minutes = mapping.minutes()?;
                anyhow::ensure!(
                    c.uid == *uid
                        && c.source == EXCHANGE
                        && c.interval == interval(minutes)?
                        && c.volume >= 0,
                    "candle identity, source, interval or volume mismatch"
                );
                let start = timestamp(c.time.context("missing candle start")?)?;
                let duration = u64::try_from(minutes)?
                    .checked_mul(60_000_000_000)
                    .context("interval overflow")?;
                let end = start
                    .as_u64()
                    .checked_add(duration)
                    .context("candle end overflow")?;
                let trade = timestamp(c.last_trade.context("missing candle last trade")?)?;
                anyhow::ensure!(
                    start.as_u64() > 0
                        && trade >= start
                        && trade.as_u64() < end
                        && end <= received.as_u64(),
                    "unfinished or inconsistent candle"
                );
                let close = Timestamp::from_nanosecond(i128::from(end))?;
                let window = self
                    .terms
                    .as_deref()
                    .map(|book| {
                        let open = Timestamp::from_nanosecond(i128::from(start.as_u64()))?;
                        crate::tbank::DatedCandleWindow::live(*mapping, book, open, close)
                    })
                    .transpose()?;
                let mapping = window.as_ref().map_or(*mapping, |w| w.mapping);
                let bar = mapping.convert(
                    [
                        decimal(c.open)?,
                        decimal(c.high)?,
                        decimal(c.low)?,
                        decimal(c.close)?,
                    ],
                    Decimal::from(c.volume),
                    close,
                    received,
                )?;
                anyhow::ensure!(
                    window.is_none_or(|w| w.on_price_grid(&bar)),
                    "live T-Bank price is off published tick grid"
                );
                anyhow::ensure!(
                    self.last.is_none_or(|last| bar.ts_event > last),
                    "duplicate or regressed candle"
                );
                self.last = Some(bar.ts_event);
                Ok(Some(MarketObservation::Candle(bar)))
            }
            Selection::Trades(mapping) => {
                if let Some(mut ack) = r.trade_ack {
                    anyhow::ensure!(
                        ack.source == EXCHANGE && ack.subscriptions.len() == 1,
                        "unexpected trade acknowledgement"
                    );
                    let a = ack
                        .subscriptions
                        .pop()
                        .context("missing trade acknowledgement")?;
                    mapping.identity(&a.uid)?;
                    anyhow::ensure!(
                        a.status == 1 && a.action == 1 && !a.with_open_interest,
                        "trade acknowledgement mismatch"
                    );
                    self.acknowledge(a.stream_id, a.subscription_id)?;
                    return Ok(None);
                }
                anyhow::ensure!(
                    self.identity.is_some(),
                    "trade arrived before acknowledgement"
                );
                let trade = r.trade.context("unexpected trade stream payload")?;
                mapping.identity(&trade.uid)?;
                anyhow::ensure!(trade.source == EXCHANGE, "non-exchange trade");
                let ts_event = timestamp(trade.time.context("missing trade timestamp")?)?;
                anyhow::ensure!(
                    ts_event.as_u64() > 0
                        && ts_event <= received
                        && self.last.is_none_or(|last| ts_event >= last),
                    "invalid or regressed trade timestamp: event={ts_event}, received={received}, previous={:?}",
                    self.last
                );
                let direction = match trade.direction {
                    0 => Some(TradeDirection::Unspecified),
                    1 => Some(TradeDirection::Buy),
                    2 => Some(TradeDirection::Sell),
                    _ => anyhow::bail!("unknown trade direction"),
                };
                let (price, quantity) = mapping.trade_values(
                    decimal(trade.price)?,
                    trade.quantity,
                    ts_event,
                    self.terms.as_deref(),
                )?;
                let observation = AnonymousTrade {
                    instrument: mapping.instrument,
                    price,
                    quantity,
                    direction,
                    ts_event,
                    ts_init: received,
                };
                self.last = Some(ts_event);
                Ok(Some(MarketObservation::Trade(observation)))
            }
        }
    }
}
struct TradeRoutes {
    gates: HashMap<String, Gate>,
    stream_id: Option<String>,
    last_ping: Option<UnixNanos>,
    sequence: u64,
}

impl TradeRoutes {
    fn set_terms(&mut self, terms: &Arc<TermsBook>) {
        for gate in self.gates.values_mut() {
            gate.terms = Some(Arc::clone(terms));
        }
    }

    fn new(mappings: Vec<MarketMapping>) -> anyhow::Result<(Self, wire::Request)> {
        let mut gates = HashMap::new();
        let mut instruments = Vec::new();
        anyhow::ensure!(!mappings.is_empty(), "empty trade subscription");

        for mapping in mappings {
            mapping.validate()?;
            instruments.push(wire::TradeInstrument {
                uid: mapping.uid.clone(),
            });
            anyhow::ensure!(
                gates
                    .insert(mapping.uid.clone(), Gate::new(Selection::Trades(mapping)))
                    .is_none(),
                "duplicate trade subscription UID"
            );
        }
        let request = wire::Request {
            candles: None,
            trades: Some(wire::TradeRequest {
                action: 1,
                instruments,
                source: EXCHANGE,
                with_open_interest: false,
            }),
        };
        Ok((
            Self {
                gates,
                stream_id: None,
                last_ping: None,
                sequence: 0,
            },
            request,
        ))
    }

    fn acknowledge(&mut self, ack: wire::TradeAck) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.stream_id.is_none() && ack.subscriptions.len() == self.gates.len(),
            "unexpected trade batch acknowledgement"
        );
        let mut stream_id = None;

        for member in ack.subscriptions {
            anyhow::ensure!(
                stream_id.get_or_insert_with(|| member.stream_id.clone()) == &member.stream_id,
                "inconsistent trade stream identity"
            );
            let gate = self
                .gates
                .get_mut(&member.uid)
                .context("unrequested trade subscription")?;
            gate.accept(
                wire::Response {
                    trade_ack: Some(wire::TradeAck {
                        source: ack.source,
                        subscriptions: vec![member],
                    }),
                    ..Default::default()
                },
                UnixNanos::default(),
            )?;
        }
        self.stream_id = stream_id;
        Ok(())
    }

    fn accept(
        &mut self,
        mut response: wire::Response,
        received: UnixNanos,
    ) -> anyhow::Result<Option<TradeTick>> {
        ensure_single_payload(&response)?;
        if let Some(ack) = response.trade_ack.take() {
            self.acknowledge(ack)?;
            return Ok(None);
        }

        if let Some(ping) = response.ping {
            self.last_ping = Some(trade_heartbeat(
                &ping,
                self.stream_id.as_deref(),
                received,
                self.last_ping,
            )?);
            return Ok(None);
        }
        anyhow::ensure!(
            self.stream_id.is_some(),
            "trade arrived before batch acknowledgement"
        );
        let uid = &response
            .trade
            .as_ref()
            .context("unexpected trade batch payload")?
            .uid;
        let gate = self.gates.get_mut(uid).context("unrequested trade UID")?;
        let Some(MarketObservation::Trade(trade)) = gate.accept(response, received)? else {
            anyhow::bail!("missing trade observation");
        };
        // One sequence per physical stream also distinguishes observations
        // when a broker uses a common subscription ID for multiple UIDs.
        self.sequence = self
            .sequence
            .checked_add(1)
            .context("trade sequence exhausted")?;
        let identity = gate
            .identity
            .as_ref()
            .context("missing trade subscription")?;
        trade.to_tick(identity, self.sequence).map(Some)
    }
}

pub(crate) struct BatchTradeStream {
    stream: Streaming<wire::Response>,
    routes: TradeRoutes,
}

impl BatchTradeStream {
    pub(crate) fn set_terms(&mut self, terms: &Arc<TermsBook>) {
        self.routes.set_terms(terms);
    }

    pub(crate) async fn connect(
        environment: Environment,
        token: SecretString,
        mappings: Vec<MarketMapping>,
        timeout_secs: u64,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!((1..=120).contains(&timeout_secs), "invalid stream timeout");
        let timeout = Duration::from_secs(timeout_secs);
        let (routes, request) = TradeRoutes::new(mappings)?;
        let stream = open_stream(environment, token, request, timeout).await?;
        let mut batch = Self { stream, routes };
        tokio::time::timeout(timeout, async {
            while batch.routes.stream_id.is_none() {
                batch.receive().await?;
            }
            Ok::<(), anyhow::Error>(())
        })
        .await
        .context("T-Bank trade batch acknowledgement timeout")??;
        Ok(batch)
    }

    async fn receive(&mut self) -> anyhow::Result<Option<TradeTick>> {
        let response = self
            .stream
            .message()
            .await
            .map_err(|status| stream_error(&status))?
            .context(Interrupted)?;
        let init = stream_init_time(response.event_time()).await?;
        self.routes.accept(response, init)
    }

    pub(crate) async fn next(&mut self) -> anyhow::Result<TradeTick> {
        loop {
            if let Some(tick) = tokio::time::timeout(TRADE_IDLE, self.receive())
                .await
                .context(Interrupted)??
            {
                return Ok(tick);
            }
        }
    }
}

impl AnonymousTrade {
    // This ID identifies a public feed observation, never a private execution.
    // Equal price, time and quantity can describe distinct exchange trades.
    pub(crate) fn to_tick(
        self,
        identity: &SubscriptionIdentity,
        sequence: u64,
    ) -> anyhow::Result<TradeTick> {
        let mut digest = Sha256::new();

        for value in [
            identity.stream_id.as_bytes(),
            identity.subscription_id.as_bytes(),
        ] {
            digest.update(u64::try_from(value.len())?.to_be_bytes());
            digest.update(value);
        }
        digest.update(sequence.to_be_bytes());
        let hash = format!("{:x}", digest.finalize());
        let id = TradeId::new_checked(format!("TBM-{}", &hash[..32]))?;
        self.tick_with_id(id)
    }

    fn aggressor_side(self) -> AggressorSide {
        match self.direction {
            Some(TradeDirection::Buy) => AggressorSide::Buy,
            Some(TradeDirection::Sell) => AggressorSide::Sell,
            Some(TradeDirection::Unspecified) | None => AggressorSide::NoAggressor,
        }
    }

    fn tick_with_id(self, id: TradeId) -> anyhow::Result<TradeTick> {
        TradeTick::new_checked(
            self.instrument,
            self.price,
            self.quantity,
            self.aggressor_side(),
            id,
            self.ts_event,
            self.ts_init,
        )
    }
}

// GetLastTrades lacks trade IDs. Identify each occurrence of an exact
// observation within the exchange timestamp, independently of request bounds.
// This namespace must never be used for fills or merged with live session IDs.
pub(crate) fn historical_ticks(
    uid: &str,
    mut trades: Vec<AnonymousTrade>,
) -> anyhow::Result<Vec<TradeTick>> {
    trades.sort_by_key(|row| row.ts_event);
    let mut previous = None;
    let mut counts = HashMap::new();
    let mut ticks = Vec::with_capacity(trades.len());

    for trade in trades {
        if previous != Some(trade.ts_event) {
            previous = Some(trade.ts_event);
            counts.clear();
        }
        let side = trade.aggressor_side();
        let ordinal = counts
            .entry((trade.price, trade.quantity, side))
            .or_insert(0_u64);
        *ordinal = ordinal
            .checked_add(1)
            .context("trade multiplicity overflow")?;
        let mut digest = Sha256::new();
        digest.update(uid.as_bytes());
        digest.update(trade.ts_event.as_u64().to_be_bytes());
        digest.update(trade.price.as_decimal().normalize().serialize());
        digest.update(trade.quantity.as_decimal().normalize().serialize());
        digest.update([side as u8]);
        digest.update(ordinal.to_be_bytes());
        let hash = format!("{:x}", digest.finalize());
        let id = TradeId::new_checked(format!("TBH-{}", &hash[..32]))?;
        ticks.push(trade.tick_with_id(id)?);
    }
    Ok(ticks)
}

// Only an acknowledged but silent stream can represent an exchange break.
#[derive(Debug)]
pub(crate) struct ObservationTimeout;

impl Display for ObservationTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("T-Bank observation timeout")
    }
}

/// Fixed acknowledged session. No gap recovery is implied.
pub struct MarketStream {
    stream: Streaming<wire::Response>,
    gate: Gate,
    timeout: Duration,
}
impl Debug for MarketStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(MarketStream))
            .field("gate", &self.gate)
            .finish_non_exhaustive()
    }
}
impl MarketStream {
    pub(crate) fn set_terms(&mut self, terms: Option<Arc<TermsBook>>) {
        self.gate.terms = terms;
    }

    async fn connect(
        environment: Environment,
        token: SecretString,
        selection: Selection,
        timeout_secs: u64,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!((1..=120).contains(&timeout_secs), "invalid stream timeout");
        let timeout = Duration::from_secs(timeout_secs);
        let stream = open_stream(environment, token, selection.request()?, timeout).await?;
        Ok(Self {
            stream,
            gate: Gate::new(selection),
            timeout,
        })
    }
    /// Subscribe to complete exchange intraday candles.
    pub async fn candles(
        environment: Environment,
        token: SecretString,
        mapping: BarMapping,
        uid: String,
        timeout_secs: u64,
    ) -> anyhow::Result<Self> {
        Self::connect(
            environment,
            token,
            Selection::Candles(mapping, uid),
            timeout_secs,
        )
        .await
    }
    /// Subscribe to anonymous exchange trades.
    pub async fn trades(
        environment: Environment,
        token: SecretString,
        mapping: MarketMapping,
        timeout_secs: u64,
    ) -> anyhow::Result<Self> {
        Self::connect(environment, token, Selection::Trades(mapping), timeout_secs).await
    }
    #[must_use]
    pub fn identity(&self) -> Option<&SubscriptionIdentity> {
        self.gate.identity.as_ref()
    }
    /// Read the next observation; pings do not extend the wait.
    pub async fn next_observation(&mut self) -> anyhow::Result<MarketObservation> {
        anyhow::ensure!(!self.gate.failed, "stream already invalidated");
        let result = self.read_observation().await;
        if result.is_err() {
            self.gate.failed = true;
            self.gate.identity = None;
        }
        result
    }

    async fn wait_for_ack(&mut self) -> anyhow::Result<()> {
        if self.gate.identity.is_none() {
            tokio::time::timeout(self.timeout, async {
                while self.gate.identity.is_none() {
                    self.receive().await?;
                }
                Ok::<(), anyhow::Error>(())
            })
            .await
            .context(Interrupted)
            .context("T-Bank subscription acknowledgement timeout")??;
        }

        Ok(())
    }

    // Illiquid instruments can be quiet for longer than the RPC timeout.
    // The server sends a heartbeat every 120 seconds by default.
    pub(crate) async fn next_live_observation(&mut self) -> anyhow::Result<MarketObservation> {
        if matches!(self.gate.selection, Selection::Candles(..)) {
            return self.next_observation().await;
        }
        self.wait_for_ack().await?;

        loop {
            let frame = tokio::time::timeout(TRADE_IDLE, self.receive())
                .await
                .context(Interrupted)??;

            if let Some(value) = frame {
                return Ok(value);
            }
        }
    }

    async fn read_observation(&mut self) -> anyhow::Result<MarketObservation> {
        self.wait_for_ack().await?;
        // The venue publishes closed candles at the end of their bar interval
        let timeout = self.gate.selection.observation_timeout(self.timeout)?;
        tokio::time::timeout(timeout, async {
            loop {
                if let Some(value) = self.receive().await? {
                    return Ok(value);
                }
            }
        })
        .await
        .context(Interrupted)
        .context(ObservationTimeout)?
    }

    async fn receive(&mut self) -> anyhow::Result<Option<MarketObservation>> {
        let response = self
            .stream
            .message()
            .await
            .map_err(|status| stream_error(&status))?
            .context(Interrupted)?;
        let time = match (&self.gate.selection, &response.candle) {
            (Selection::Candles(mapping, _), Some(candle)) => {
                let mut end = candle.time.context("missing candle start")?;
                timestamp(end)?;
                let seconds = i64::try_from(mapping.minutes()?)?
                    .checked_mul(60)
                    .context("candle interval overflow")?;
                end.seconds = end
                    .seconds
                    .checked_add(seconds)
                    .context("candle end overflow")?;
                Some(end)
            }
            _ => response.event_time(),
        };
        let init = stream_init_time(time).await?;
        self.gate.accept(response, init)
    }
}
#[cfg(test)]
mod tests {
    use nautilus_model::identifiers::InstrumentId;
    use prost::Message;

    use super::*;
    use crate::market::tests::share_terms;
    fn mapping() -> MarketMapping {
        MarketMapping {
            instrument: "SBER.MOEX".parse().unwrap(),
            uid: "uid".into(),
            price_precision: 2,
            size_precision: 0,
            lot_size: 10,
        }
    }
    fn bar_mapping() -> BarMapping {
        BarMapping {
            bar_type: "SBER.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap(),
            price_precision: 2,
            size_precision: 0,
            volume_multiplier: Decimal::from(10),
        }
    }
    fn trade_ack() -> wire::Response {
        wire::Response {
            trade_ack: Some(wire::TradeAck {
                source: EXCHANGE,
                subscriptions: vec![wire::TradeSubscription {
                    status: 1,
                    uid: "uid".into(),
                    stream_id: "s".into(),
                    subscription_id: "sub".into(),
                    with_open_interest: false,
                    action: 1,
                }],
            }),
            ..Default::default()
        }
    }
    fn trade() -> wire::Response {
        wire::Response {
            trade: Some(wire::Trade {
                direction: 1,
                price: Some(wire::Quotation {
                    units: 100,
                    nano: 0,
                }),
                quantity: 3,
                time: Some(prost_types::Timestamp {
                    seconds: 10,
                    nanos: 0,
                }),
                uid: "uid".into(),
                source: EXCHANGE,
            }),
            ..Default::default()
        }
    }
    fn candle_ack() -> wire::Response {
        wire::Response {
            candle_ack: Some(wire::CandleAck {
                subscriptions: vec![wire::CandleSubscription {
                    interval: 1,
                    status: 1,
                    uid: "uid".into(),
                    waiting_close: true,
                    stream_id: "s".into(),
                    subscription_id: "sub".into(),
                    action: 1,
                    source: Some(EXCHANGE),
                }],
            }),
            ..Default::default()
        }
    }
    fn candle() -> wire::Response {
        let q = Some(wire::Quotation {
            units: 100,
            nano: 0,
        });
        wire::Response {
            candle: Some(wire::Candle {
                interval: 1,
                open: q,
                high: q,
                low: q,
                close: q,
                volume: 3,
                time: Some(prost_types::Timestamp {
                    seconds: 60,
                    nanos: 0,
                }),
                last_trade: Some(prost_types::Timestamp {
                    seconds: 119,
                    nanos: 0,
                }),
                uid: "uid".into(),
                source: EXCHANGE,
            }),
            ..Default::default()
        }
    }
    fn batch_routes() -> (TradeRoutes, wire::Response) {
        let mut second = mapping();
        second.uid = "second".into();
        second.instrument = "GAZP.MOEX".parse().unwrap();
        second.lot_size = 2;
        let (routes, request) = TradeRoutes::new(vec![mapping(), second]).unwrap();
        assert_eq!(request.trades.unwrap().instruments.len(), 2);
        let mut ack = trade_ack();
        let subs = &mut ack.trade_ack.as_mut().unwrap().subscriptions;
        let mut other = subs[0].clone();
        other.uid = "second".into();
        subs.insert(0, other);
        (routes, ack)
    }

    #[rstest::rstest]
    fn market_heartbeat_checks_time_without_advancing_exchange_events(
        #[values(false, true)] candles: bool,
    ) {
        let (selection, ack) = if candles {
            (
                Selection::Candles(bar_mapping(), "uid".into()),
                candle_ack(),
            )
        } else {
            (Selection::Trades(mapping()), trade_ack())
        };
        let received = UnixNanos::from(121_000_000_000_u64);
        let frame = wire::Response::decode(&b"\x4a\x07\x0a\x02\x08\x79\x12\x01s"[..]).unwrap();
        assert_eq!(frame.event_time().unwrap().seconds, 121);
        let mut early = Gate::new(selection.clone());
        assert!(early.accept(frame.clone(), received).is_err());

        for seconds in [None, Some(0), Some(120), Some(121), Some(122)] {
            let mut gate = Gate::new(selection.clone());
            gate.accept(ack.clone(), received).unwrap();
            assert!(gate.accept(frame.clone(), received).unwrap().is_none());
            assert_eq!(gate.last_ping, Some(received));
            assert!(gate.last.is_none());
            let data = if candles { candle() } else { trade() };
            assert!(gate.accept(data, received).unwrap().is_some());
            let mut bad = frame.clone();
            bad.ping.as_mut().unwrap().time =
                seconds.map(|seconds| prost_types::Timestamp { seconds, nanos: 0 });
            assert!(gate.accept(bad, received).is_err());
            assert!(gate.identity.is_none());
        }
    }

    #[rstest::rstest]
    fn trade_batch_heartbeat_is_bound_to_physical_stream() {
        let received = UnixNanos::from(200_000_000_000_u64);
        let ping = |seconds, id: &str| wire::Response {
            ping: Some(wire::Ping {
                time: Some(prost_types::Timestamp { seconds, nanos: 0 }),
                stream_id: id.into(),
            }),
            ..Default::default()
        };
        let (mut routes, ack) = batch_routes();
        assert!(routes.accept(ping(200, "s"), received).is_err());
        routes.accept(ack, received).unwrap();
        assert!(routes.accept(ping(49, "s"), received).is_err());
        assert!(routes.accept(ping(199, "s"), received).unwrap().is_none());
        assert!(routes.accept(ping(200, "other"), received).is_err());
        assert!(routes.accept(ping(199, "s"), received).is_err());
        assert!(routes.accept(ping(200, "s"), received).unwrap().is_none());
        assert_eq!(routes.sequence, 0);
        assert!(routes.accept(trade(), received).unwrap().is_some());
        assert_eq!(routes.sequence, 1);
    }

    #[rstest::rstest]
    fn trade_batch_keeps_separate_clocks_and_lots_with_shared_sequence() {
        let (mut routes, ack) = batch_routes();
        let received = 11_000_000_000_u64.into();
        assert!(routes.accept(ack, received).unwrap().is_none());
        let first = routes.accept(trade(), received).unwrap().unwrap();
        assert_eq!(first.instrument_id, mapping().instrument);
        assert_eq!(first.size.as_decimal(), Decimal::from(30));
        let mut frame = trade();
        let t = frame.trade.as_mut().unwrap();
        t.uid = "second".into();
        t.time.as_mut().unwrap().seconds = 9;
        let second = routes.accept(frame.clone(), received).unwrap().unwrap();
        assert_eq!(second.instrument_id, InstrumentId::from("GAZP.MOEX"));
        assert_eq!(second.size.as_decimal(), Decimal::from(6));
        assert_ne!(first.trade_id, second.trade_id);
        let repeat = routes.accept(frame.clone(), received).unwrap().unwrap();
        assert_ne!(second.trade_id, repeat.trade_id);
        frame.trade.as_mut().unwrap().time.as_mut().unwrap().seconds = 8;
        assert!(routes.accept(frame, received).is_err());
    }

    #[rstest::rstest]
    #[case("missing")]
    #[case("duplicate")]
    #[case("unknown")]
    #[case("stream")]
    #[case("subscription")]
    #[case("status")]
    #[case("action")]
    #[case("interest")]
    #[case("source")]
    #[case("ambiguous")]
    fn trade_batch_requires_exact_acknowledgement(#[case] fault: &str) {
        let (mut routes, mut frame) = batch_routes();
        let ack = frame.trade_ack.as_mut().unwrap();
        let subs = &mut ack.subscriptions;
        match fault {
            "missing" => subs.truncate(1),
            "duplicate" => subs[1] = subs[0].clone(),
            "unknown" => subs[1].uid = "unknown".into(),
            "stream" => subs[1].stream_id = "other".into(),
            "subscription" => subs[1].subscription_id.clear(),
            "status" => subs[1].status = 0,
            "action" => subs[1].action = 2,
            "interest" => subs[1].with_open_interest = true,
            "source" => ack.source = 0,
            "ambiguous" => frame.trade = trade().trade,
            _ => unreachable!(),
        }
        let received = 11_000_000_000_u64.into();
        assert!(routes.accept(frame, received).is_err());
        assert!(routes.accept(trade(), received).is_err());
    }

    #[rstest::rstest]
    fn trade_batch_rejects_duplicate_requests_repeated_ack_and_foreign_data() {
        assert!(TradeRoutes::new(vec![mapping(), mapping()]).is_err());
        let received = 11_000_000_000_u64.into();
        let (mut routes, ack) = batch_routes();
        routes.accept(ack.clone(), received).unwrap();
        assert!(routes.accept(ack, received).is_err());
        let (mut routes, ack) = batch_routes();
        routes.accept(ack, received).unwrap();
        let mut frame = trade();
        frame.trade.as_mut().unwrap().uid = "unknown".into();
        assert!(routes.accept(frame, received).is_err());
    }

    #[rstest::rstest]
    fn trades_preserve_equal_observations_and_refuse_before_ack() {
        let received = 11_000_000_000_u64.into();
        let mut gate = Gate::new(Selection::Trades(mapping()));
        assert!(gate.accept(trade(), received).is_err());
        let mut gate = Gate::new(Selection::Trades(mapping()));
        assert!(gate.accept(trade_ack(), received).unwrap().is_none());
        for _ in 0..2 {
            let MarketObservation::Trade(value) = gate.accept(trade(), received).unwrap().unwrap()
            else {
                panic!("trade expected")
            };
            assert_eq!(value.quantity.as_decimal(), Decimal::from(30));
        }
    }
    #[rstest::rstest]
    #[case::fractional(Decimal::new(15, 1))]
    #[case::overflow(Decimal::from(u64::from(u32::MAX) + 1))]
    fn dated_trade_rejects_unrepresentable_lots(#[case] lot: Decimal) {
        let terms = share_terms(10, 10);
        let mut revision = terms.get("revised").unwrap().clone();
        revision.money.lot_size = lot;
        revision.money.quantity_increment = Decimal::new(5, 1);
        let book = TermsBook::new(vec![revision]).unwrap();
        let event = 10_000_000_000_u64.into();
        let error = mapping()
            .trade_values(Decimal::from(100), 1, event, Some(&book))
            .unwrap_err();
        assert!(error.to_string().contains("invalid dated trade lot size"));
    }

    #[rstest::rstest]
    fn live_trades_resolve_terms_at_exchange_time_across_batch_members() {
        let terms = share_terms(10, 10);
        let received = 11_000_000_000_u64.into();
        let mut gate = Gate::new(Selection::Trades(mapping()));
        gate.terms = Some(terms.clone());
        gate.accept(trade_ack(), received).unwrap();
        let mut prior = trade();
        prior.trade.as_mut().unwrap().time.as_mut().unwrap().seconds = 9;
        let MarketObservation::Trade(old) = gate.accept(prior, received).unwrap().unwrap() else {
            panic!("trade expected")
        };
        assert_eq!(old.quantity.as_decimal(), Decimal::from(30));
        let (mut routes, ack) = batch_routes();
        routes.set_terms(&terms);
        routes.accept(ack, received).unwrap();
        let mut frame = trade();
        frame.trade.as_mut().unwrap().price.as_mut().unwrap().nano = 5_000_000;
        let tick = routes.accept(frame.clone(), received).unwrap().unwrap();
        assert_eq!(tick.size.as_decimal(), Decimal::from(3));
        assert_eq!(tick.price.as_decimal(), Decimal::new(100_005, 3));
        frame.trade.as_mut().unwrap().price.as_mut().unwrap().nano = 6_000_000;
        assert!(gate.accept(frame, received).is_err());
        assert!(gate.identity.is_none());
        let mut missing = trade();
        missing.trade.as_mut().unwrap().uid = "second".into();
        assert!(routes.accept(missing, received).is_err());
    }

    #[rstest::rstest]
    #[case::at_open(60, 60, 5_000_000, true)]
    #[case::at_close(120, 120, 0, true)]
    #[case::mid_bar(90, 90, 0, false)]
    #[case::not_yet_published(60, 61, 0, false)]
    #[case::off_tick(60, 60, 6_000_000, false)]
    fn live_candle_uses_published_terms(
        #[case] change: u64,
        #[case] published: u64,
        #[case] nano: i32,
        #[case] accepted: bool,
    ) {
        let at = |seconds: u64| UnixNanos::from(seconds * 1_000_000_000);
        let mut gate = Gate::new(Selection::Candles(bar_mapping(), "uid".into()));
        gate.terms = Some(share_terms(change, published));
        gate.accept(candle_ack(), at(59)).unwrap();
        let mut frame = candle();
        frame.candle.as_mut().unwrap().high.as_mut().unwrap().nano = nano;
        let result = gate.accept(frame, at(121));
        if !accepted {
            assert!(result.is_err());
            assert!(gate.identity.is_none());
            assert!(gate.last.is_none());
            return;
        }
        let MarketObservation::Candle(bar) = result.unwrap().unwrap() else {
            panic!("bar expected")
        };
        assert_eq!(
            bar.volume.as_decimal(),
            Decimal::from(if change == 60 { 3 } else { 30 })
        );
        assert_eq!(
            bar.high.as_decimal(),
            Decimal::from(100) + Decimal::new(i64::from(nano), 9)
        );
    }

    #[rstest::rstest]
    fn candle_close_timestamp_volume_and_duplicate_rejection() {
        let mut gate = Gate::new(Selection::Candles(bar_mapping(), "uid".into()));
        let received = 121_000_000_000_u64.into();
        assert!(gate.accept(candle_ack(), received).unwrap().is_none());
        let MarketObservation::Candle(bar) = gate.accept(candle(), received).unwrap().unwrap()
        else {
            panic!("bar expected")
        };
        assert_eq!(bar.ts_event.as_u64(), 120_000_000_000);
        assert_eq!(bar.volume.as_decimal(), Decimal::from(30));
        assert!(gate.accept(candle(), received).is_err());
        assert!(gate.identity.is_none());
        let mut gate = Gate::new(Selection::Candles(bar_mapping(), "uid".into()));
        gate.accept(candle_ack(), received).unwrap();
        assert!(gate.accept(candle(), 119_000_000_000_u64.into()).is_err());
    }
    #[rstest::rstest]
    fn closed_candle_deadline_includes_the_bar_interval() {
        let grace = Duration::from_secs(12);
        let candles = Selection::Candles(bar_mapping(), "uid".into());
        assert_eq!(
            candles.observation_timeout(grace).unwrap(),
            Duration::from_secs(72)
        );
        assert_eq!(
            Selection::Trades(mapping())
                .observation_timeout(grace)
                .unwrap(),
            grace
        );
    }

    #[rstest::rstest]
    fn subscription_wire_tags_pin_exchange_and_closed_candles() {
        let req = Selection::Candles(bar_mapping(), "uid".into())
            .request()
            .unwrap();
        assert_eq!(
            req.encode_to_vec(),
            vec![
                0x0a, 0x0f, 0x08, 1, 0x12, 7, 0x10, 1, 0x1a, 3, b'u', b'i', b'd', 0x18, 1, 0x48, 1
            ]
        );
        let req = Selection::Trades(mapping()).request().unwrap();
        assert_eq!(
            req.encode_to_vec(),
            vec![
                0x1a, 0x0b, 0x08, 1, 0x12, 5, 0x12, 3, b'u', b'i', b'd', 0x18, 1
            ]
        );
    }

    #[rstest::rstest]
    fn native_ticks_preserve_multiplicity_and_separate_subscriptions() {
        let mut gate = Gate::new(Selection::Trades(mapping()));
        let received = UnixNanos::from(11_000_000_000_u64);
        gate.accept(trade_ack(), received).unwrap();
        let MarketObservation::Trade(mut observation) =
            gate.accept(trade(), received).unwrap().unwrap()
        else {
            panic!("expected trade");
        };
        let mut identity = gate.identity.clone().unwrap();
        let first = observation.to_tick(&identity, 1).unwrap();
        assert_eq!(first.size.to_string(), "30");
        assert_eq!(first.ts_event.as_u64(), 10_000_000_000);
        assert_eq!(first.ts_init, received);
        assert_eq!(first.aggressor_side, AggressorSide::Buy);
        assert!(first.trade_id.to_string().starts_with("TBM-"));
        assert_ne!(
            first.trade_id,
            observation.to_tick(&identity, 2).unwrap().trade_id
        );
        identity.subscription_id.push('x');
        assert_ne!(
            first.trade_id,
            observation.to_tick(&identity, 1).unwrap().trade_id
        );
        observation.direction = Some(TradeDirection::Unspecified);
        assert_eq!(
            observation.to_tick(&identity, 2).unwrap().aggressor_side,
            AggressorSide::NoAggressor
        );
        let wrong_ping = wire::Response {
            ping: Some(wire::Ping {
                time: Some(prost_types::Timestamp {
                    seconds: 10,
                    nanos: 0,
                }),
                stream_id: "other".into(),
            }),
            ..Default::default()
        };
        assert!(gate.accept(wrong_ping, received).is_err());
        assert!(gate.accept(trade(), received).is_err());
    }

    #[rstest::rstest]
    fn only_candle_transport_interruptions_allow_a_new_session() {
        let candles = Selection::Candles(bar_mapping(), "uid".into());
        let trades = Selection::Trades(mapping());
        let failure = stream_error(&tonic::Status::unavailable("sensitive details"));
        assert!(!format!("{failure:#}").contains("sensitive details"));
        assert!(candles.can_recover(&failure));
        assert!(!trades.can_recover(&failure));

        for status in [
            tonic::Status::unauthenticated("invalid token"),
            tonic::Status::permission_denied("forbidden"),
            tonic::Status::unknown("service error"),
            tonic::Status::invalid_argument("invalid request"),
        ] {
            assert!(!candles.can_recover(&stream_error(&status)));
        }
        assert!(!candles.can_recover(&anyhow::anyhow!("invalid candle")));
    }

    #[rstest::rstest]
    fn only_transport_failures_qualify_for_candle_reconnect() {
        let local = tonic::Status::from_error(Box::new(std::io::Error::from(
            std::io::ErrorKind::ConnectionReset,
        )));
        assert!(stream_error(&local).is::<Interrupted>());
        assert!(stream_error(&tonic::Status::unavailable("offline")).is::<Interrupted>());
        assert!(!stream_error(&tonic::Status::unknown("server error")).is::<Interrupted>());
        assert!(!stream_error(&tonic::Status::permission_denied("denied")).is::<Interrupted>());
    }
    #[rstest::rstest]
    fn historical_ticks_sort_preserve_multiplicity_and_repeat_across_overlaps() {
        let mut gate = Gate::new(Selection::Trades(mapping()));
        let received = UnixNanos::from(12_000_000_000_u64);
        gate.accept(trade_ack(), received).unwrap();
        let MarketObservation::Trade(row) = gate.accept(trade(), received).unwrap().unwrap() else {
            panic!("expected trade");
        };
        let mut newer = row;
        newer.ts_event = UnixNanos::from(11_000_000_000_u64);
        let mut sell = row;
        sell.direction = Some(TradeDirection::Sell);
        let ticks = historical_ticks("uid", vec![newer, row, sell, row]).unwrap();
        assert_eq!(ticks.len(), 4);
        assert_eq!(ticks[0].ts_event, row.ts_event);
        assert_eq!(ticks[1].aggressor_side, AggressorSide::Sell);
        assert_eq!(ticks[3].ts_event, newer.ts_event);
        assert!(
            ticks
                .iter()
                .all(|tick| tick.trade_id.to_string().starts_with("TBH-"))
        );
        let mut later = row;
        later.ts_init = UnixNanos::from(15_000_000_000_u64);
        let repeated = historical_ticks("uid", vec![later, later]).unwrap();
        assert_eq!(ticks[0].trade_id, repeated[0].trade_id);
        assert_eq!(ticks[2].trade_id, repeated[1].trade_id);
        assert_ne!(ticks[0].trade_id, ticks[2].trade_id);
        assert_ne!(ticks[0].trade_id, ticks[1].trade_id);
        assert_ne!(
            ticks[0].trade_id,
            historical_ticks("other", vec![row]).unwrap()[0].trade_id
        );
    }
}

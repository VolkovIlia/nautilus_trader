//! Native T-Bank server-side market data stream (one fixed exchange book).
//!
//! Protocol field numbers are from RussianInvestments/investAPI, commit
//! 3eaf23a25f598fe483c913184acdbd9132bc68d2, src/docs/contracts/marketdata.proto
//! and common.proto. This intentionally implements only the order-book subset.
//! A stream is never automatically reconnected or declared gap-free. On an
//! error the caller must discard the session and obtain a newly acknowledged
//! consistent snapshot. No account or order RPC is available on this client.

use std::{
    fmt::{Debug, Display},
    num::NonZeroU64,
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use nautilus_core::{UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_model::{data::BookOrder, enums::OrderSide, financial::TermsBook};
use rust_decimal::Decimal;
use tonic::{
    Request, Streaming,
    client::Grpc,
    codec::ProstCodec,
    metadata::MetadataValue,
    transport::{Channel, ClientTlsConfig, Endpoint},
};
pub(crate) use wire::{Ping, Quotation};

use crate::{
    market::{MarketMapping, MarketSnapshot, native_snapshot},
    tbank::Environment,
};

const PATH: &str =
    "/tinkoff.public.invest.api.contract.v1.MarketDataStreamService/MarketDataServerSideStream";
const MAX_MESSAGE: usize = 1024 * 1024;
const SUBSCRIBE: i32 = 1;
const SUCCESS: i32 = 1;
const EXCHANGE: i32 = 1;

// Only the selected protobuf fields are decoded. The response uses oneof on the
// wire; multiple recognized payloads are rejected instead of being combined.
mod wire {
    use prost::Message;

    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Request {
        #[prost(message, optional, tag = "2")]
        pub(super) book: Option<SubscribeBook>,
        #[prost(message, required, tag = "15")]
        pub(super) ping: PingSettings,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct PingSettings {
        #[prost(int32, tag = "15")]
        pub(super) delay_ms: i32,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct SubscribeBook {
        #[prost(int32, tag = "1")]
        pub(super) action: i32,
        #[prost(message, repeated, tag = "2")]
        pub(super) instruments: Vec<BookInstrument>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct BookInstrument {
        #[prost(int32, tag = "2")]
        pub(super) depth: i32,
        #[prost(string, tag = "3")]
        pub(super) instrument_id: String,
        #[prost(int32, tag = "4")]
        pub(super) source: i32,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Response {
        #[prost(message, optional, tag = "2")]
        pub(super) ack: Option<Ack>,
        #[prost(message, optional, tag = "7")]
        pub(super) book: Option<Book>,
        #[prost(message, optional, tag = "9")]
        pub(super) ping: Option<Ping>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Ack {
        #[prost(message, repeated, tag = "2")]
        pub(super) subscriptions: Vec<Subscription>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Subscription {
        #[prost(int32, tag = "2")]
        pub(super) depth: i32,
        #[prost(int32, tag = "3")]
        pub(super) status: i32,
        #[prost(string, tag = "4")]
        pub(super) uid: String,
        #[prost(string, tag = "5")]
        pub(super) stream_id: String,
        #[prost(string, tag = "6")]
        pub(super) subscription_id: String,
        #[prost(int32, tag = "7")]
        pub(super) source: i32,
        #[prost(int32, tag = "8")]
        pub(super) action: i32,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Book {
        #[prost(int32, tag = "2")]
        pub(super) depth: i32,
        #[prost(bool, tag = "3")]
        pub(super) consistent: bool,
        #[prost(message, repeated, tag = "4")]
        pub(super) bids: Vec<Level>,
        #[prost(message, repeated, tag = "5")]
        pub(super) asks: Vec<Level>,
        #[prost(message, optional, tag = "6")]
        pub(super) time: Option<prost_types::Timestamp>,
        #[prost(string, tag = "9")]
        pub(super) uid: String,
        #[prost(int32, tag = "10")]
        pub(super) source: i32,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Level {
        #[prost(message, optional, tag = "1")]
        pub(super) price: Option<Quotation>,
        #[prost(int64, tag = "2")]
        pub(super) quantity: i64,
    }
    #[derive(Clone, Copy, PartialEq, Message)]
    pub(crate) struct Quotation {
        #[prost(int64, tag = "1")]
        pub(super) units: i64,
        #[prost(int32, tag = "2")]
        pub(super) nano: i32,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(crate) struct Ping {
        #[prost(message, optional, tag = "1")]
        pub(crate) time: Option<prost_types::Timestamp>,
        #[prost(string, tag = "2")]
        pub(crate) stream_id: String,
    }
}

impl Ping {
    // A heartbeat belongs to a physical RPC, not to an instrument. It must
    // advance independently of exchange observations on that stream.
    pub(crate) fn checked_at(
        &self,
        stream: Option<&str>,
        received: UnixNanos,
        previous: Option<UnixNanos>,
    ) -> anyhow::Result<UnixNanos> {
        let at = timestamp(self.time.context("missing market heartbeat time")?)?;
        anyhow::ensure!(
            stream == Some(self.stream_id.as_str())
                && !self.stream_id.is_empty()
                && !at.is_zero()
                && at <= received
                && previous.is_none_or(|last| at > last),
            "invalid market heartbeat"
        );
        Ok(at)
    }
}

fn endpoint(environment: Environment) -> &'static str {
    match environment {
        Environment::Sandbox => "https://sandbox-invest-public-api.tbank.ru:443",
        Environment::Production => "https://invest-public-api.tbank.ru:443",
    }
}

fn request(mapping: &MarketMapping, depth: usize) -> anyhow::Result<wire::Request> {
    mapping.validate()?;
    anyhow::ensure!(
        matches!(depth, 1 | 10 | 20 | 30 | 40 | 50),
        "unsupported T-Bank stream depth"
    );
    Ok(wire::Request {
        ping: wire::PingSettings { delay_ms: 5000 },
        book: Some(wire::SubscribeBook {
            action: SUBSCRIBE,
            instruments: vec![wire::BookInstrument {
                depth: i32::try_from(depth)?,
                instrument_id: mapping.uid.clone(),
                source: EXCHANGE,
            }],
        }),
    })
}

pub(crate) fn decimal(q: wire::Quotation) -> anyhow::Result<Decimal> {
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

pub(crate) fn timestamp(t: prost_types::Timestamp) -> anyhow::Result<UnixNanos> {
    anyhow::ensure!(
        t.seconds >= 0 && (0..1_000_000_000).contains(&t.nanos),
        "invalid protobuf timestamp"
    );
    let seconds = u64::try_from(t.seconds)?;
    let nanos = seconds
        .checked_mul(1_000_000_000)
        .and_then(|s| s.checked_add(u64::try_from(t.nanos).ok()?))
        .context("timestamp overflow")?;
    Ok(nanos.into())
}

pub(crate) async fn stream_init_time(
    time: Option<prost_types::Timestamp>,
) -> anyhow::Result<UnixNanos> {
    match time {
        Some(time) => crate::common::receipt_time(timestamp(time)?).await,
        None => Ok(get_atomic_clock_realtime().get_time_ns()),
    }
}

fn orders(
    units: crate::market::MarketUnits,
    levels: Vec<wire::Level>,
    side: OrderSide,
) -> anyhow::Result<Vec<BookOrder>> {
    levels
        .into_iter()
        .map(|level| {
            let price = decimal(level.price.context("missing level price")?)?;
            units.level(side, price, level.quantity)
        })
        .collect()
}

/// Per-instrument observations for depth subscriptions on one data client.
/// No tokens, subscription IDs or provider error bodies are retained.
#[derive(Clone, Debug, Default)]
pub struct BookDiagnostics(Arc<std::sync::Mutex<std::collections::BTreeMap<String, BookStatus>>>);

/// Frame counts span reconnects. Acknowledgement applies only to the latest attempt.
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct BookStatus {
    pub attempts: u64,
    pub acknowledged: bool,
    pub acknowledgements: u64,
    pub messages: u64,
    pub books: u64,
    pub pings: u64,
    pub waiting_for_exchange: bool,
    /// Broker trading status that is currently delaying resubscription.
    pub pause_status: Option<String>,
    pub last_error: Option<&'static str>,
}

impl BookDiagnostics {
    /// Copies the latest observations without holding a lock across network I/O.
    #[must_use]
    pub fn snapshot(&self) -> std::collections::BTreeMap<String, BookStatus> {
        self.0.lock().map_or_default(|rows| rows.clone())
    }

    pub(crate) fn update(&self, key: &str, update: impl FnOnce(&mut BookStatus)) {
        if let Ok(mut rows) = self.0.lock() {
            if let Some(row) = rows.get_mut(key) {
                update(row);
            } else {
                update(rows.entry(key.to_owned()).or_default());
            }
        }
    }

    pub(crate) fn paused(&self, key: &str, status: &str) {
        self.update(key, |row| {
            row.waiting_for_exchange = true;
            row.pause_status = Some(status.to_owned());
        });
    }

    pub(crate) fn opening(&self, key: &str) {
        self.update(key, |row| {
            row.attempts += 1;
            row.waiting_for_exchange = false;
            row.pause_status = None;
            row.acknowledged = false;
        });
    }
}

/// The transport acknowledgement identity of this fixed subscription.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SubscriptionIdentity {
    pub stream_id: String,
    pub subscription_id: String,
}

#[derive(Debug)]
struct Gate {
    diagnostics: Option<(BookDiagnostics, String)>,
    terms: Option<Arc<TermsBook>>,
    max_book_age_ns: Option<NonZeroU64>,
    mapping: MarketMapping,
    depth: usize,
    identity: Option<SubscriptionIdentity>,
    last_event: Option<UnixNanos>,
    last_ping: Option<UnixNanos>,
    failed: bool,
}

impl Gate {
    fn new(mapping: MarketMapping, depth: usize) -> Self {
        Self {
            diagnostics: None,
            mapping,
            depth,
            max_book_age_ns: None,
            terms: None,
            identity: None,
            last_event: None,
            last_ping: None,
            failed: false,
        }
    }

    fn received(&self, response: &wire::Response) {
        if let Some((diagnostics, key)) = &self.diagnostics {
            diagnostics.update(key, |row| {
                row.messages += 1;
                row.books += u64::from(response.book.is_some());
                row.pings += u64::from(response.ping.is_some());
            });
        }
    }

    fn confirmed_idle(
        &self,
        previous: Option<UnixNanos>,
        now: UnixNanos,
        timeout: Duration,
    ) -> bool {
        self.identity.is_some()
            && self.last_ping > previous
            && self.last_ping.is_some_and(|at| {
                at <= now && Duration::from_nanos(now.as_u64() - at.as_u64()) <= timeout
            })
    }

    fn accept(
        &mut self,
        response: wire::Response,
        received: UnixNanos,
    ) -> anyhow::Result<Option<MarketSnapshot>> {
        anyhow::ensure!(!self.failed, "subscription session has failed");
        let ack = response.ack.is_some();
        let result = self.accept_inner(response, received);
        if (ack || result.is_err())
            && let Some((diagnostics, key)) = &self.diagnostics
        {
            diagnostics.update(key, |row| {
                if result.is_err() {
                    row.last_error = Some(if ack {
                        "ack_rejected"
                    } else {
                        "frame_rejected"
                    });
                    row.acknowledged = false;
                } else if ack {
                    row.acknowledged = true;
                    row.acknowledgements += 1;
                }
            });
        }

        if result.is_err() {
            self.failed = true;
            self.identity = None;
        }
        result
    }

    fn accept_inner(
        &mut self,
        response: wire::Response,
        received: UnixNanos,
    ) -> anyhow::Result<Option<MarketSnapshot>> {
        let count = usize::from(response.ack.is_some())
            + usize::from(response.book.is_some())
            + usize::from(response.ping.is_some());
        anyhow::ensure!(count == 1, "unexpected or ambiguous stream response");
        if let Some(mut ack) = response.ack {
            anyhow::ensure!(
                self.identity.is_none() && ack.subscriptions.len() == 1,
                "unexpected acknowledgement"
            );
            let ack = ack.subscriptions.pop().context("missing acknowledgement")?;
            self.mapping.identity(&ack.uid)?;
            anyhow::ensure!(
                ack.status == SUCCESS
                    && ack.action == SUBSCRIBE
                    && ack.source == EXCHANGE
                    && usize::try_from(ack.depth)? == self.depth
                    && !ack.stream_id.is_empty()
                    && !ack.subscription_id.is_empty(),
                "broker refused or mismatched order book subscription"
            );
            self.identity = Some(SubscriptionIdentity {
                stream_id: ack.stream_id,
                subscription_id: ack.subscription_id,
            });
            return Ok(None);
        }

        if let Some(ping) = response.ping {
            let stream = self.identity.as_ref().map(|id| id.stream_id.as_str());
            self.last_ping = Some(ping.checked_at(stream, received, self.last_ping)?);
            return Ok(None);
        }

        if let Some(book) = response.book {
            anyhow::ensure!(
                self.identity.is_some(),
                "snapshot arrived before acknowledgement"
            );
            self.mapping.identity(&book.uid)?;
            anyhow::ensure!(
                book.consistent
                    && book.source == EXCHANGE
                    && usize::try_from(book.depth)? == self.depth,
                "inconsistent or mismatched exchange book"
            );
            let event = timestamp(book.time.context("missing snapshot time")?)?;
            let units = self.mapping.units_at(event, self.terms.as_deref())?;
            let bids = orders(units, book.bids, OrderSide::Buy)?;
            let asks = orders(units, book.asks, OrderSide::Sell)?;
            let snapshot = native_snapshot(&self.mapping, bids, asks, self.depth, event, received)?;
            snapshot.check_age(self.max_book_age_ns)?;
            // Only a valid, age-checked image can identify an isolated clock regression.
            if let Some(last) = self.last_event
                && event < last
            {
                anyhow::bail!(RegressedBook(Duration::from_nanos(
                    last.as_u64() - event.as_u64()
                )));
            }
            self.last_event = Some(event);
            return Ok(Some(snapshot));
        }
        Ok(None)
    }
}

// A broken transport can be reopened and reconciled. Protocol and
// conversion failures must not be reclassified as recoverable gaps.
#[derive(Debug)]
pub(crate) struct Interrupted;

impl Display for Interrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("T-Bank stream interrupted")
    }
}

pub(crate) fn stream_error(status: &tonic::Status) -> anyhow::Error {
    let error = anyhow::anyhow!("T-Bank stream failure: {:?}", status.code());

    match status.code() {
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded | tonic::Code::Cancelled => {
            error.context(Interrupted)
        }
        // Tonic retains a local error source for an unmapped HTTP/2 failure.
        // An Unknown status received from the service has no such source.
        tonic::Code::Unknown if std::error::Error::source(status).is_some() => {
            error.context(Interrupted)
        }
        _ => error,
    }
}

// Shared fixed-endpoint TLS transport.
pub(crate) async fn open_stream<Req, Resp>(
    environment: Environment,
    token: SecretString,
    body: Req,
    duration: Duration,
) -> anyhow::Result<Streaming<Resp>>
where
    Req: prost::Message + Default + Send + Sync + 'static,
    Resp: prost::Message + Default + Send + Sync + 'static,
{
    open_rpc_stream(environment, token, body, duration, StreamRpc::Market).await
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum StreamRpc {
    Market,
    PrivateTrades,
    PrivateOrders,
    PrivatePositions,
    PrivatePortfolio,
}

impl StreamRpc {
    const fn path(self) -> &'static str {
        match self {
            Self::Market => PATH,
            Self::PrivateTrades => {
                "/tinkoff.public.invest.api.contract.v1.OrdersStreamService/TradesStream"
            }
            Self::PrivateOrders => {
                "/tinkoff.public.invest.api.contract.v1.OrdersStreamService/OrderStateStream"
            }
            Self::PrivatePositions => {
                "/tinkoff.public.invest.api.contract.v1.OperationsStreamService/PositionsStream"
            }
            Self::PrivatePortfolio => {
                "/tinkoff.public.invest.api.contract.v1.OperationsStreamService/PortfolioStream"
            }
        }
    }
}

pub(crate) async fn open_rpc_stream<Req, Resp>(
    environment: Environment,
    token: SecretString,
    body: Req,
    duration: Duration,
    rpc: StreamRpc,
) -> anyhow::Result<Streaming<Resp>>
where
    Req: prost::Message + Default + Send + Sync + 'static,
    Resp: prost::Message + Default + Send + Sync + 'static,
{
    let raw = token.expose_secret();
    anyhow::ensure!(
        !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_graphic()),
        "invalid API token"
    );
    let mut authorization: MetadataValue<_> = format!("Bearer {raw}")
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid authorization metadata"))?;
    authorization.set_sensitive(true);
    let channel: Channel = Endpoint::from_static(endpoint(environment))
        .connect_timeout(duration)
        .tls_config(ClientTlsConfig::new().with_enabled_roots())?
        .connect()
        .await
        .map_err(|_| anyhow::anyhow!("T-Bank gRPC TLS connection failed").context(Interrupted))?;
    let mut client = Grpc::new(channel)
        .max_decoding_message_size(MAX_MESSAGE)
        .max_encoding_message_size(MAX_MESSAGE);
    let mut req = Request::new(body);
    req.metadata_mut().insert("authorization", authorization);
    let response = tokio::time::timeout(duration, async {
        client
            .ready()
            .await
            .map_err(|_| anyhow::anyhow!("T-Bank gRPC channel unavailable").context(Interrupted))?;
        client
            .server_streaming(
                req,
                http::uri::PathAndQuery::from_static(rpc.path()),
                ProstCodec::<Req, Resp>::default(),
            )
            .await
            .map_err(|status| stream_error(&status))
    })
    .await
    .context(Interrupted)
    .context("T-Bank gRPC open timeout")??;
    Ok(response.into_inner())
}

#[derive(Debug)]
pub(crate) struct RegressedBook(pub(crate) Duration);

impl Display for RegressedBook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "regressed snapshot time by {}ns", self.0.as_nanos())
    }
}

/// Distinguishes a silent acknowledged book from transport and protocol failures.
#[derive(Debug)]
pub(crate) struct SnapshotTimeout;

impl Display for SnapshotTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("T-Bank snapshot timeout")
    }
}

/// A single acknowledged exchange order book session. Dropping it cancels
/// the HTTP/2 response stream. A timeout, EOF, rejection, or inconsistent
/// snapshot permanently invalidates it; no previous quote is retained.
pub struct BookStream {
    stream: Streaming<wire::Response>,
    gate: Gate,
    idle_timeout: Duration,
}

impl Debug for BookStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(BookStream))
            .field("gate", &self.gate)
            .field("idle_timeout", &self.idle_timeout)
            .finish_non_exhaustive()
    }
}

impl BookStream {
    pub(crate) fn monitor(&mut self, diagnostics: BookDiagnostics, key: String) {
        self.gate.diagnostics = Some((diagnostics, key));
    }

    pub(crate) fn set_terms(&mut self, terms: Option<Arc<TermsBook>>) {
        self.gate.terms = terms;
    }

    pub(crate) fn set_max_book_age_ns(&mut self, limit: Option<NonZeroU64>) {
        self.gate.max_book_age_ns = limit;
    }

    /// Opens the explicitly chosen environment with TLS and a bounded timeout.
    /// No production fallback and no execution credentials are used implicitly.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid mapping/token, connection failure, or timeout.
    pub async fn connect(
        environment: Environment,
        token: SecretString,
        mapping: MarketMapping,
        depth: usize,
        timeout_secs: u64,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            (1..=120).contains(&timeout_secs),
            "stream timeout outside 1..=120 seconds"
        );
        let body = request(&mapping, depth)?;
        let duration = Duration::from_secs(timeout_secs);
        let stream = open_stream(environment, token, body, duration).await?;
        Ok(Self {
            stream,
            gate: Gate::new(mapping, depth),
            idle_timeout: duration,
        })
    }

    /// Returns broker identity only after a successful exact acknowledgement.
    #[must_use]
    pub fn identity(&self) -> Option<&SubscriptionIdentity> {
        self.gate.identity.as_ref()
    }

    /// Reads the next usable full snapshot. Pings and acknowledgements never
    /// extend the total wait for a snapshot beyond the configured timeout.
    ///
    /// # Errors
    /// Returns an error if a timeout, EOF, or malformed data invalidates the session.
    pub async fn next_snapshot(&mut self) -> anyhow::Result<MarketSnapshot> {
        self.read_window(false, None)
            .await?
            .context(SnapshotTimeout)
    }

    // Only the supervised subscription can corroborate an idle window
    // independently. Direct callers still require a book before the deadline.
    pub(crate) async fn read_window(
        &mut self,
        supervised: bool,
        mut acknowledged: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> anyhow::Result<Option<MarketSnapshot>> {
        anyhow::ensure!(!self.gate.failed, "subscription session has failed");
        let previous_ping = self.gate.last_ping;
        let mut processing_frame = false;
        let result = tokio::time::timeout(self.idle_timeout, async {
            loop {
                let response = self
                    .stream
                    .message()
                    .await
                    .map_err(|status| {
                        anyhow::anyhow!("T-Bank stream failure: {:?}", status.code())
                    })?
                    .context("T-Bank stream ended")?;

                self.gate.received(&response);
                processing_frame = true;
                let init = stream_init_time(
                    response
                        .book
                        .as_ref()
                        .and_then(|book| book.time)
                        .or_else(|| response.ping.as_ref().and_then(|ping| ping.time)),
                )
                .await?;

                if let Some(snapshot) = self.gate.accept(response, init)? {
                    return Ok(snapshot);
                }

                if self.gate.identity.is_some()
                    && let Some(sender) = acknowledged.take()
                {
                    let _ = sender.send(());
                }
                processing_frame = false;
            }
        })
        .await;

        match result {
            Ok(Ok(snapshot)) => Ok(Some(snapshot)),
            Err(_)
                if supervised
                    && !processing_frame
                    && self.gate.confirmed_idle(
                        previous_ping,
                        get_atomic_clock_realtime().get_time_ns(),
                        self.idle_timeout,
                    ) =>
            {
                Ok(None)
            }
            other => {
                let rejected = self.gate.failed;
                self.gate.failed = true;
                let acknowledged = self.gate.identity.take().is_some();
                if let Some((diagnostics, key)) = &self.gate.diagnostics {
                    diagnostics.update(key, |row| {
                        row.acknowledged = false;
                        if !rejected {
                            row.last_error = Some(match &other {
                                Err(_) if acknowledged => "snapshot_timeout",
                                Err(_) => "ack_timeout",
                                _ if processing_frame => "frame_rejected",
                                _ => "stream_interrupted",
                            });
                        }
                    });
                }

                match other {
                    Ok(Err(e)) => Err(e),
                    Err(e) if acknowledged => Err(e).context(SnapshotTimeout),
                    Err(_) => anyhow::bail!("T-Bank subscription acknowledgement timeout"),
                    Ok(Ok(_)) => unreachable!(),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    fn mapping() -> MarketMapping {
        MarketMapping {
            instrument: "SBER.MOEX".parse().unwrap(),
            uid: "uid".into(),
            price_precision: 2,
            size_precision: 0,
            lot_size: 10,
        }
    }
    fn ack() -> wire::Response {
        wire::Response {
            ack: Some(wire::Ack {
                subscriptions: vec![wire::Subscription {
                    depth: 1,
                    status: SUCCESS,
                    uid: "uid".into(),
                    stream_id: "stream".into(),
                    subscription_id: "sub".into(),
                    source: EXCHANGE,
                    action: SUBSCRIBE,
                }],
            }),
            ..Default::default()
        }
    }
    fn book() -> wire::Response {
        wire::Response {
            book: Some(wire::Book {
                depth: 1,
                consistent: true,
                uid: "uid".into(),
                source: EXCHANGE,
                time: Some(prost_types::Timestamp {
                    seconds: 10,
                    nanos: 0,
                }),
                bids: vec![wire::Level {
                    price: Some(wire::Quotation {
                        units: 100,
                        nano: 250_000_000,
                    }),
                    quantity: 3,
                }],
                asks: vec![wire::Level {
                    price: Some(wire::Quotation {
                        units: 101,
                        nano: 0,
                    }),
                    quantity: 2,
                }],
            }),
            ..Default::default()
        }
    }

    #[rstest::rstest]
    fn diagnostics_require_matching_ack_and_count_rejected_frames() {
        let diag = BookDiagnostics::default();
        let key = "SBER.MOEX";
        diag.opening(key);
        let mut gate = Gate::new(mapping(), 1);
        gate.diagnostics = Some((diag.clone(), key.into()));
        let received = UnixNanos::from(11_000_000_000_u64);
        gate.received(&ack());
        gate.accept(ack(), received).unwrap();
        assert!(diag.snapshot()[key].acknowledged);
        let mut bad = book();
        bad.book.as_mut().unwrap().source = 2;
        gate.received(&bad);
        assert!(gate.accept(bad, received).is_err());
        let status = "SECURITY_TRADING_STATUS_DEALER_NORMAL_TRADING";
        diag.paused(key, status);
        let paused = &diag.snapshot()[key];
        assert!(paused.waiting_for_exchange);
        assert_eq!(paused.pause_status.as_deref(), Some(status));
        diag.opening(key);
        let row = &diag.snapshot()[key];
        assert!(!row.waiting_for_exchange);
        assert!(row.pause_status.is_none());
        assert!(!row.acknowledged);
        assert_eq!(
            (row.attempts, row.acknowledgements, row.messages, row.books),
            (2, 1, 2, 1)
        );
        assert_eq!(row.last_error, Some("frame_rejected"));
    }

    #[rstest::rstest]
    fn subscription_wire_tags_and_exchange_only() {
        let body = request(&mapping(), 1).unwrap().encode_to_vec();
        assert_eq!(
            body,
            vec![
                0x12, 0x0d, 0x08, 0x01, 0x12, 0x09, 0x10, 0x01, 0x1a, 0x03, b'u', b'i', b'd', 0x20,
                0x01, 0x7a, 0x03, 0x78, 0x88, 0x27
            ]
        );
        assert!(request(&mapping(), 2).is_err());
    }

    #[rstest::rstest]
    fn idle_window_requires_a_new_recent_heartbeat_from_the_acknowledged_stream() {
        let ping = |id: &str, seconds| wire::Response {
            ping: Some(wire::Ping {
                stream_id: id.into(),
                time: Some(prost_types::Timestamp { seconds, nanos: 0 }),
            }),
            ..Default::default()
        };
        let now = 11_000_000_000_u64.into();
        let timeout = Duration::from_secs(5);
        let mut gate = Gate::new(mapping(), 1);
        assert!(gate.accept(ping("stream", 10), now).is_err());

        for bad in [ping("wrong", 11), ping("stream", 10), ping("stream", 12)] {
            let mut gate = Gate::new(mapping(), 1);
            gate.accept(ack(), now).unwrap();
            assert!(!gate.confirmed_idle(None, now, timeout));
            assert!(gate.accept(ping("stream", 10), now).unwrap().is_none());
            assert!(gate.confirmed_idle(None, now, timeout));
            assert!(!gate.confirmed_idle(gate.last_ping, now, timeout));
            assert!(!gate.confirmed_idle(None, 16_000_000_000_u64.into(), timeout));
            assert!(gate.last_event.is_none());
            assert!(gate.accept(bad, now).is_err());
            assert!(!gate.confirmed_idle(None, now, timeout));
        }
    }

    #[rstest::rstest]
    fn heartbeat_does_not_replace_the_exchange_book_timestamp() {
        let mut gate = Gate::new(mapping(), 1);
        let now = 11_000_000_000_u64.into();
        gate.accept(ack(), now).unwrap();
        gate.accept(
            wire::Response {
                ping: Some(wire::Ping {
                    stream_id: "stream".into(),
                    time: Some(prost_types::Timestamp {
                        seconds: 11,
                        nanos: 0,
                    }),
                }),
                ..Default::default()
            },
            now,
        )
        .unwrap();
        let snapshot = gate.accept(book(), now).unwrap().unwrap();
        assert_eq!(snapshot.depth.ts_event.as_u64(), 10_000_000_000);
        assert_eq!(snapshot.quote.unwrap().ts_init, now);
    }

    #[rstest::rstest]
    #[case(101)]
    #[case(102)]
    fn locked_or_crossed_book_requires_a_new_acknowledgement(#[case] bid: i64) {
        let now = UnixNanos::from(11_000_000_000_u64);
        let mut gate = Gate::new(mapping(), 1);
        gate.accept(ack(), now).unwrap();
        let mut image = book();
        image.book.as_mut().unwrap().bids[0].price = Some(wire::Quotation {
            units: bid,
            nano: 0,
        });
        let error = gate.accept(image, now).unwrap_err();
        assert!(error.is::<crate::market::CrossedBook>());
        assert!(gate.failed && gate.identity.is_none());
        assert!(gate.accept(book(), now).is_err());
        assert!(gate.last_event.is_none());

        let mut replacement = Gate::new(mapping(), 1);
        replacement.accept(ack(), now).unwrap();
        assert!(replacement.accept(book(), now).unwrap().is_some());
    }

    #[rstest::rstest]
    #[case("age")]
    #[case("quantity")]
    #[case("identity")]
    #[case("crossed")]
    fn invalid_older_image_is_not_an_isolated_regression(#[case] fault: &str) {
        let now = UnixNanos::from(11_000_000_000_u64);
        let mut gate = Gate::new(mapping(), 1);
        gate.accept(ack(), now).unwrap();
        let mut recent = book();
        recent.book.as_mut().unwrap().time.as_mut().unwrap().seconds = 11;
        gate.accept(recent, now).unwrap().unwrap();
        let mut old = book();
        let image = old.book.as_mut().unwrap();

        match fault {
            "age" => gate.max_book_age_ns = NonZeroU64::new(1),
            "quantity" => image.bids[0].quantity = 0,
            "identity" => image.uid = "foreign".into(),
            "crossed" => image.bids[0].price.as_mut().unwrap().units = 102,
            _ => unreachable!(),
        }
        let error = gate.accept(old, now).unwrap_err();
        assert!(!error.is::<RegressedBook>());
        assert!(gate.failed && gate.identity.is_none());
    }

    #[rstest::rstest]
    fn regressed_exchange_book_invalidates_acknowledgement() {
        let now = UnixNanos::from(12_000_000_000_u64);
        let mut gate = Gate::new(mapping(), 1);
        gate.accept(ack(), now).unwrap();
        let mut recent = book();
        recent.book.as_mut().unwrap().time.as_mut().unwrap().seconds = 11;
        gate.accept(recent.clone(), now).unwrap().unwrap();
        let err = gate.accept(book(), now).unwrap_err();
        assert!(err.to_string().contains("regressed snapshot time"));
        assert_eq!(
            err.downcast_ref::<RegressedBook>().unwrap().0,
            Duration::from_secs(1)
        );
        assert!(gate.identity.is_none());
        assert!(gate.accept(recent.clone(), now).is_err());
        let mut next = Gate::new(mapping(), 1);
        next.accept(ack(), now).unwrap();
        assert!(next.accept(recent, now).unwrap().is_some());
    }

    #[rstest::rstest]
    fn stale_repeat_invalidates_session_and_requires_fresh_acknowledged_book() {
        let now = UnixNanos::from(11_000_000_000_u64);
        let mut gate = Gate::new(mapping(), 1);
        gate.max_book_age_ns = NonZeroU64::new(1_000_000_000);
        gate.accept(ack(), now).unwrap();
        let first = gate.accept(book(), now).unwrap().unwrap();
        assert_eq!(first.quote.unwrap().ts_init, now);
        let later = UnixNanos::from(now.as_u64() + 1);
        let err = gate.accept(book(), later).unwrap_err();
        assert!(err.to_string().contains("stale T-Bank order book"));
        assert!(gate.identity.is_none());
        let mut fresh = book();
        fresh.book.as_mut().unwrap().time.as_mut().unwrap().seconds = 11;
        assert!(gate.accept(fresh.clone(), later).is_err());
        let mut next = Gate::new(mapping(), 1);
        next.max_book_age_ns = gate.max_book_age_ns;
        assert!(next.accept(ack(), later).unwrap().is_none());
        assert_eq!(
            next.accept(fresh, later).unwrap().unwrap().depth.ts_event,
            now
        );
    }

    #[rstest::rstest]
    fn dated_stream_book_uses_exchange_clock_and_invalidates_off_tick_depth() {
        let received = 11_000_000_000_u64.into();
        let mut gate = Gate::new(mapping(), 1);
        gate.terms = Some(crate::market::tests::share_terms(10, 10));
        gate.accept(ack(), received).unwrap();
        let mut prior = book();
        prior.book.as_mut().unwrap().time.as_mut().unwrap().seconds = 9;
        let quote = gate
            .accept(prior, received)
            .unwrap()
            .unwrap()
            .quote
            .unwrap();
        assert_eq!(quote.bid_size.as_decimal(), Decimal::from(30));
        let mut current = book();
        current.book.as_mut().unwrap().bids[0]
            .price
            .as_mut()
            .unwrap()
            .nano = 255_000_000;
        let quote = gate
            .accept(current, received)
            .unwrap()
            .unwrap()
            .quote
            .unwrap();
        assert_eq!(quote.bid_price.as_decimal(), Decimal::new(100_255, 3));
        assert_eq!(quote.bid_size.as_decimal(), Decimal::from(3));
        assert_eq!(quote.ask_size.as_decimal(), Decimal::from(2));
        let mut bad = book();
        bad.book.as_mut().unwrap().asks[0]
            .price
            .as_mut()
            .unwrap()
            .nano = 1_000_000;
        assert!(gate.accept(bad, received).is_err());
        assert!(gate.identity.is_none());
        assert!(gate.accept(book(), received).is_err());
    }

    #[rstest::rstest]
    fn ack_gates_consistent_snapshots_and_exact_lots() {
        let received = 11_000_000_000_u64.into();
        let mut gate = Gate::new(mapping(), 1);
        assert!(gate.accept(ack(), received).unwrap().is_none());
        let snapshot = gate.accept(book(), received).unwrap().unwrap();
        assert_eq!(
            snapshot.quote.unwrap().bid_size.as_decimal(),
            Decimal::from(30)
        );
        let mut bad = book();
        bad.book.as_mut().unwrap().consistent = false;
        assert!(gate.accept(bad, received).is_err());
        assert!(gate.identity.is_none());
        assert!(gate.accept(book(), received).is_err());
    }

    #[rstest::rstest]
    fn unacknowledged_or_wrong_source_books_never_publish() {
        let received = 11_000_000_000_u64.into();
        let mut gate = Gate::new(mapping(), 1);
        assert!(gate.accept(book(), received).is_err());
        let mut gate = Gate::new(mapping(), 1);
        let mut wrong = ack();
        wrong.ack.as_mut().unwrap().subscriptions[0].source = 2;
        assert!(gate.accept(wrong, received).is_err());
        assert!(gate.accept(ack(), received).is_err());
    }
}

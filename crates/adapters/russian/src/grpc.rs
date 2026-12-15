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
    time::Duration,
};

use anyhow::Context;
use nautilus_core::{UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_model::{data::BookOrder, enums::OrderSide};
use rust_decimal::Decimal;
use tonic::{
    Request, Streaming,
    client::Grpc,
    codec::ProstCodec,
    metadata::MetadataValue,
    transport::{Channel, ClientTlsConfig, Endpoint},
};
pub(crate) use wire::Quotation;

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
    pub(super) struct Ping {}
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

// A small lead of the exchange clock must not result in future data reaching
// a strategy. Wait once, without rewriting the event or advancing the clock.
fn event_delay(at: UnixNanos, now: UnixNanos) -> anyhow::Result<Duration> {
    let delay = Duration::from_nanos(at.as_u64().saturating_sub(now.as_u64()));
    anyhow::ensure!(
        delay <= Duration::from_millis(250),
        "market event exceeds clock skew limit"
    );
    Ok(delay)
}

pub(crate) async fn market_init_time(
    time: Option<prost_types::Timestamp>,
) -> anyhow::Result<UnixNanos> {
    let clock = get_atomic_clock_realtime();
    let now = clock.get_time_ns();
    let Some(time) = time else {
        return Ok(now);
    };
    let delay = event_delay(timestamp(time)?, now)?;

    if delay.is_zero() {
        return Ok(now);
    }
    tokio::time::sleep(delay).await;
    // The decoder checks event <= init again, including after clock changes.
    Ok(clock.get_time_ns())
}

fn orders(
    mapping: &MarketMapping,
    levels: Vec<wire::Level>,
    side: OrderSide,
) -> anyhow::Result<Vec<BookOrder>> {
    levels
        .into_iter()
        .map(|level| {
            let price =
                mapping.price_decimal(decimal(level.price.context("missing level price")?)?)?;
            let quantity = mapping.quantity_lots(level.quantity)?;
            Ok(BookOrder::new(side, price, quantity, 0))
        })
        .collect()
}

/// The transport acknowledgement identity of this fixed subscription.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SubscriptionIdentity {
    pub stream_id: String,
    pub subscription_id: String,
}

#[derive(Debug)]
struct Gate {
    mapping: MarketMapping,
    depth: usize,
    identity: Option<SubscriptionIdentity>,
    last_event: Option<UnixNanos>,
    failed: bool,
}

impl Gate {
    fn new(mapping: MarketMapping, depth: usize) -> Self {
        Self {
            mapping,
            depth,
            identity: None,
            last_event: None,
            failed: false,
        }
    }

    fn accept(
        &mut self,
        response: wire::Response,
        received: UnixNanos,
    ) -> anyhow::Result<Option<MarketSnapshot>> {
        anyhow::ensure!(!self.failed, "subscription session has failed");
        let result = self.accept_inner(response, received);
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
            anyhow::ensure!(
                self.last_event.is_none_or(|last| event >= last),
                "regressed snapshot time"
            );
            let bids = orders(&self.mapping, book.bids, OrderSide::Buy)?;
            let asks = orders(&self.mapping, book.asks, OrderSide::Sell)?;
            let snapshot = native_snapshot(&self.mapping, bids, asks, self.depth, event, received)?;
            self.last_event = Some(event);
            return Ok(Some(snapshot));
        }
        Ok(None)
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
        .map_err(|_| anyhow::anyhow!("T-Bank gRPC TLS connection failed"))?;
    let mut client = Grpc::new(channel)
        .max_decoding_message_size(MAX_MESSAGE)
        .max_encoding_message_size(MAX_MESSAGE);
    let mut req = Request::new(body);
    req.metadata_mut().insert("authorization", authorization);
    let response = tokio::time::timeout(duration, async {
        client
            .ready()
            .await
            .map_err(|_| anyhow::anyhow!("T-Bank gRPC channel unavailable"))?;
        client
            .server_streaming(
                req,
                http::uri::PathAndQuery::from_static(rpc.path()),
                ProstCodec::<Req, Resp>::default(),
            )
            .await
            .map_err(|status| anyhow::anyhow!("T-Bank gRPC stream failed: {:?}", status.code()))
    })
    .await
    .context("T-Bank gRPC open timeout")??;
    Ok(response.into_inner())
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
        anyhow::ensure!(!self.gate.failed, "subscription session has failed");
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

                if let Some(snapshot) = self
                    .gate
                    .accept(response, get_atomic_clock_realtime().get_time_ns())?
                {
                    return Ok(snapshot);
                }
            }
        })
        .await;

        match result {
            Ok(Ok(snapshot)) => Ok(snapshot),
            other => {
                self.gate.failed = true;
                let acknowledged = self.gate.identity.take().is_some();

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

    #[rstest::rstest]
    fn market_clock_wait_is_bounded_and_never_wraps() {
        let now = UnixNanos::from(1_000_000_000_u64);
        assert_eq!(
            event_delay(UnixNanos::default(), now).unwrap(),
            Duration::ZERO
        );
        assert_eq!(event_delay(now, now).unwrap(), Duration::ZERO);
        assert_eq!(
            event_delay(UnixNanos::from(1_120_000_000_u64), now).unwrap(),
            Duration::from_millis(120)
        );
        assert!(event_delay(UnixNanos::from(1_250_000_001_u64), now).is_err());
        assert!(event_delay(UnixNanos::from(u64::MAX), now).is_err());
    }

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
    fn subscription_wire_tags_and_exchange_only() {
        let body = request(&mapping(), 1).unwrap().encode_to_vec();
        assert_eq!(
            body,
            vec![
                0x12, 0x0d, 0x08, 0x01, 0x12, 0x09, 0x10, 0x01, 0x1a, 0x03, b'u', b'i', b'd', 0x20,
                0x01
            ]
        );
        assert!(request(&mapping(), 2).is_err());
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

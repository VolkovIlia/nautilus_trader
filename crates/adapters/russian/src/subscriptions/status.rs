//! T-Bank `MarketDataServerSideStream`, `SubscribeInfoRequest`.
//! Protocol: RussianInvestments/investAPI@3eaf23a25f598fe483c913184acdbd9132bc68d2.

use std::time::Duration;

use anyhow::Context;
use nautilus_core::{UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_model::{data::InstrumentStatus, identifiers::InstrumentId};
use prost::Message;
use tonic::Streaming;

use crate::{
    grpc::{market_init_time, open_stream, timestamp},
    market::MarketMapping,
    tbank::{Environment, TBankClient},
};

#[derive(Clone, PartialEq, Message)]
struct Request {
    #[prost(message, required, tag = "4")]
    info: Subscribe,
    #[prost(message, required, tag = "15")]
    ping: PingSettings,
}

#[derive(Clone, PartialEq, Message)]
struct PingSettings {
    #[prost(int32, tag = "15")]
    delay_ms: i32,
}

#[derive(Clone, PartialEq, Message)]
struct Subscribe {
    #[prost(int32, tag = "1")]
    action: i32,
    #[prost(message, repeated, tag = "2")]
    instruments: Vec<Instrument>,
}

#[derive(Clone, PartialEq, Message)]
struct Instrument {
    #[prost(string, tag = "2")]
    uid: String,
}

#[derive(Clone, PartialEq, Message)]
struct Response {
    #[prost(message, optional, tag = "4")]
    ack: Option<Ack>,
    #[prost(message, optional, tag = "8")]
    status: Option<Status>,
    #[prost(message, optional, tag = "9")]
    ping: Option<Ping>,
}

#[derive(Clone, PartialEq, Message)]
struct Ack {
    #[prost(message, repeated, tag = "2")]
    subscriptions: Vec<Subscription>,
}

#[derive(Clone, PartialEq, Message)]
struct Subscription {
    #[prost(int32, tag = "2")]
    status: i32,
    #[prost(string, tag = "3")]
    uid: String,
    #[prost(string, tag = "4")]
    stream_id: String,
    #[prost(string, tag = "5")]
    subscription_id: String,
    #[prost(int32, tag = "6")]
    action: i32,
}

#[derive(Clone, PartialEq, Message)]
struct Status {
    #[prost(int32, tag = "2")]
    code: i32,
    #[prost(message, optional, tag = "3")]
    time: Option<prost_types::Timestamp>,
    #[prost(string, tag = "6")]
    uid: String,
}

#[derive(Clone, PartialEq, Message)]
struct Ping {
    #[prost(string, tag = "2")]
    stream_id: String,
}

fn source(code: i32) -> anyhow::Result<&'static str> {
    match code {
        0 => Ok("SECURITY_TRADING_STATUS_UNSPECIFIED"),
        1 => Ok("SECURITY_TRADING_STATUS_NOT_AVAILABLE_FOR_TRADING"),
        2 => Ok("SECURITY_TRADING_STATUS_OPENING_PERIOD"),
        3 => Ok("SECURITY_TRADING_STATUS_CLOSING_PERIOD"),
        4 => Ok("SECURITY_TRADING_STATUS_BREAK_IN_TRADING"),
        5 => Ok("SECURITY_TRADING_STATUS_NORMAL_TRADING"),
        6 => Ok("SECURITY_TRADING_STATUS_CLOSING_AUCTION"),
        7 => Ok("SECURITY_TRADING_STATUS_DARK_POOL_AUCTION"),
        8 => Ok("SECURITY_TRADING_STATUS_DISCRETE_AUCTION"),
        9 => Ok("SECURITY_TRADING_STATUS_OPENING_AUCTION_PERIOD"),
        10 => Ok("SECURITY_TRADING_STATUS_TRADING_AT_CLOSING_AUCTION_PRICE"),
        11 => Ok("SECURITY_TRADING_STATUS_SESSION_ASSIGNED"),
        12 => Ok("SECURITY_TRADING_STATUS_SESSION_CLOSE"),
        13 => Ok("SECURITY_TRADING_STATUS_SESSION_OPEN"),
        14 => Ok("SECURITY_TRADING_STATUS_DEALER_NORMAL_TRADING"),
        15 => Ok("SECURITY_TRADING_STATUS_DEALER_BREAK_IN_TRADING"),
        16 => Ok("SECURITY_TRADING_STATUS_DEALER_NOT_AVAILABLE_FOR_TRADING"),
        _ => anyhow::bail!("unknown T-Bank trading status {code}"),
    }
}

fn acknowledge(response: Response, mapping: &MarketMapping) -> anyhow::Result<String> {
    let Response {
        ack: Some(ack),
        ping: None,
        status: None,
    } = response
    else {
        anyhow::bail!("expected a trading status acknowledgement");
    };
    let [subscription] = ack.subscriptions.as_slice() else {
        anyhow::bail!("expected exactly one status subscription");
    };
    mapping.identity(&subscription.uid)?;
    anyhow::ensure!(
        subscription.status == 1
            && subscription.action == 1
            && !subscription.subscription_id.trim().is_empty()
            && !subscription.stream_id.trim().is_empty(),
        "invalid status subscription acknowledgement ({})",
        subscription.status
    );
    Ok(subscription.stream_id.clone())
}

fn decode(
    response: Response,
    mapping: &MarketMapping,
    stream_id: &str,
    now: UnixNanos,
) -> anyhow::Result<Option<(&'static str, UnixNanos)>> {
    match (response.ack, response.status, response.ping) {
        (None, Some(status), None) => {
            mapping.identity(&status.uid)?;
            let at = timestamp(status.time.context("missing status time")?)?;
            anyhow::ensure!(at.as_u64() > 0 && at <= now, "invalid status event time");
            Ok(Some((source(status.code)?, at)))
        }
        (None, None, Some(ping)) if ping.stream_id == stream_id => Ok(None),
        _ => anyhow::bail!("unexpected trading status frame"),
    }
}

pub(crate) struct StatusStream {
    stream: Streaming<Response>,
    id: String,
    deadline: tokio::time::Instant,
}

impl StatusStream {
    const IDLE: Duration = Duration::from_secs(35);

    pub(crate) async fn connect(
        environment: Environment,
        token: SecretString,
        mapping: &MarketMapping,
        timeout_secs: u64,
    ) -> anyhow::Result<Self> {
        mapping.validate()?;
        let body = Request {
            info: Subscribe {
                action: 1,
                instruments: vec![Instrument {
                    uid: mapping.uid.clone(),
                }],
            },
            ping: PingSettings { delay_ms: 10_000 },
        };
        let duration = Duration::from_secs(timeout_secs);
        let mut stream = open_stream(environment, token, body, duration).await?;
        let frame = tokio::time::timeout(duration, stream.message())
            .await?
            .map_err(|status| anyhow::anyhow!("T-Bank status stream failure: {:?}", status.code()))?
            .context("status stream closed before acknowledgement")?;
        let id = acknowledge(frame, mapping)?;
        log::info!(
            "T-Bank trading status stream acknowledged for {}",
            mapping.instrument
        );
        Ok(Self {
            stream,
            id,
            deadline: tokio::time::Instant::now() + Self::IDLE,
        })
    }

    pub(super) async fn next(
        &mut self,
        mapping: &MarketMapping,
    ) -> anyhow::Result<(&'static str, UnixNanos)> {
        loop {
            let frame = tokio::time::timeout_at(self.deadline, self.stream.message())
                .await?
                .map_err(|status| {
                    anyhow::anyhow!("T-Bank status stream failure: {:?}", status.code())
                })?
                .context("status stream closed")?;
            self.deadline = tokio::time::Instant::now() + Self::IDLE;

            let init =
                market_init_time(frame.status.as_ref().and_then(|status| status.time)).await?;

            if let Some(update) = decode(frame, mapping, &self.id, init)? {
                return Ok(update);
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Observer {
    previous: Option<String>,
    last_event: Option<UnixNanos>,
}

impl Observer {
    pub(super) async fn snapshot(
        &mut self,
        client: &TBankClient,
        mapping: &MarketMapping,
    ) -> Option<InstrumentStatus> {
        let (source, at) = match client.trading_status(mapping).await {
            Ok(status) => (status.source_status, status.observed_at),
            Err(e) => {
                log::warn!(
                    "T-Bank status unavailable for {}: {e:#}",
                    mapping.instrument
                );
                (
                    "STATUS_UNAVAILABLE".to_owned(),
                    get_atomic_clock_realtime().get_time_ns(),
                )
            }
        };
        self.update(mapping.instrument, &source, at, at)
    }

    pub(super) fn update(
        &mut self,
        instrument: InstrumentId,
        source: &str,
        at: UnixNanos,
        received: UnixNanos,
    ) -> Option<InstrumentStatus> {
        if self.last_event.is_some_and(|last| at < last) {
            return None;
        }
        // Unchanged snapshots also fence older buffered stream events.
        self.last_event = Some(at);

        if self.previous.as_deref() == Some(source) {
            return None;
        }
        self.previous = Some(source.to_owned());
        let mut event = super::status_event(instrument, source, at);
        event.ts_init = received;
        Some(event)
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::enums::MarketStatusAction;

    use super::*;

    fn mapping() -> MarketMapping {
        MarketMapping {
            instrument: InstrumentId::from("SBER-TQBR.MOEX"),
            uid: "u".into(),
            price_precision: 2,
            size_precision: 0,
            lot_size: 10,
        }
    }

    fn ack() -> Response {
        Response::decode(&b"\x22\x0f\x12\x0d\x10\x01\x1a\x01u\x22\x01s\x2a\x01i\x30\x01"[..])
            .unwrap()
    }

    fn update() -> Response {
        Response::decode(&b"\x42\x09\x10\x05\x1a\x02\x08\x01\x32\x01u"[..]).unwrap()
    }

    #[rstest::rstest]
    fn only_a_single_matching_acknowledgement_opens_a_session() {
        let map = mapping();
        assert_eq!(acknowledge(ack(), &map).unwrap(), "s");
        assert!(acknowledge(update(), &map).is_err());
        let mut frame = ack();
        let subs = &mut frame.ack.as_mut().unwrap().subscriptions;
        subs.push(subs[0].clone());
        assert!(acknowledge(frame, &map).is_err());

        for field in 0..5 {
            let mut frame = ack();
            let sub = &mut frame.ack.as_mut().unwrap().subscriptions[0];
            match field {
                0 => sub.status = 2,
                1 => sub.action = 2,
                2 => sub.uid.clear(),
                3 => sub.stream_id.clear(),
                _ => sub.subscription_id.clear(),
            }
            assert!(acknowledge(frame, &map).is_err());
        }
    }

    #[rstest::rstest]
    fn stream_checks_identity_time_and_session_after_acknowledgement() {
        let map = mapping();
        let now = UnixNanos::from(1_000_000_020_u64);
        let (source, at) = decode(update(), &map, "s", now).unwrap().unwrap();
        assert_eq!(source, "SECURITY_TRADING_STATUS_NORMAL_TRADING");
        assert_eq!(at.as_u64(), 1_000_000_000);
        assert!(decode(ack(), &map, "s", now).is_err());
        assert!(decode(update(), &map, "s", UnixNanos::default()).is_err());
        let ping = Response::decode(&b"\x4a\x03\x12\x01s"[..]).unwrap();
        assert!(decode(ping.clone(), &map, "s", now).unwrap().is_none());
        assert!(decode(ping.clone(), &map, "other", now).is_err());

        for field in 0..4 {
            let mut frame = update();
            let status = frame.status.as_mut().unwrap();
            match field {
                0 => status.uid.clear(),
                1 => status.code = 17,
                2 => status.time = None,
                _ => frame.ping = ping.ping.clone(),
            }
            assert!(decode(frame, &map, "s", now).is_err());
        }
    }

    #[rstest::rstest]
    fn unchanged_snapshot_fences_buffered_updates_across_reconnect() {
        let mut observer = Observer::default();
        let id = mapping().instrument;
        let open = source(5).unwrap();
        let closed = source(12).unwrap();
        let ns = UnixNanos::from;
        assert!(observer.update(id, closed, ns(1_u64), ns(1)).is_some());
        assert!(observer.update(id, closed, ns(5), ns(5)).is_none());
        assert!(observer.update(id, open, ns(4), ns(6)).is_none());
        let event = observer.update(id, open, ns(7), ns(9)).unwrap();
        assert_eq!(event.action, MarketStatusAction::Trading);
        assert_eq!(event.ts_event, ns(7));
        assert_eq!(event.ts_init, ns(9));
        let unknown = observer
            .update(id, "STATUS_UNAVAILABLE", ns(10), ns(10))
            .unwrap();
        assert_eq!(unknown.is_trading, None);
        assert!(observer.update(id, open, ns(8), ns(11)).is_none());
        let dealer = observer
            .update(id, source(14).unwrap(), ns(12), ns(13))
            .unwrap();
        assert_eq!(dealer.is_trading, Some(false));
    }
}

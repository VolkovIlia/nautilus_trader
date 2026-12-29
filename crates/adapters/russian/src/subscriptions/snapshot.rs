//! T-Bank session close polling and streaming trading status and index snapshots.
//! Protocol: RussianInvestments/investAPI@3eaf23a25f598fe483c913184acdbd9132bc68d2.

use std::{collections::HashSet, time::Duration};

use anyhow::Context;
use nautilus_core::{UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{
        Data, IndexPriceUpdate, InstrumentClose, InstrumentStatus, status::OrderEntryPermissions,
    },
    identifiers::InstrumentId,
};
use prost::Message;
use tonic::Streaming;

use crate::{
    grpc::{Ping, Quotation, decimal, open_stream, stream_init_time, timestamp},
    market::{MarketLastPrice, MarketMapping, TradingStatus},
    tbank::{Environment, TBankClient},
};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum Kind {
    Status,
    Index,
    Close,
}

pub(crate) const MAX_SNAPSHOT_BATCH: usize = 16;

pub(super) enum Observation {
    Status(String, UnixNanos, UnixNanos, Option<OrderEntryPermissions>),
    Index(MarketLastPrice),
    Close(InstrumentClose),
}

#[derive(Clone, PartialEq, Message)]
struct Request {
    #[prost(message, optional, tag = "4")]
    info: Option<Subscribe>,
    #[prost(message, optional, tag = "5")]
    index: Option<Subscribe>,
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
    #[prost(message, optional, tag = "10")]
    index_ack: Option<Ack>,
    #[prost(message, optional, tag = "11")]
    index: Option<LastPrice>,
}

#[derive(Clone, PartialEq, Message)]
struct LastPrice {
    #[prost(message, optional, tag = "2")]
    price: Option<Quotation>,
    #[prost(message, optional, tag = "3")]
    time: Option<prost_types::Timestamp>,
    #[prost(string, tag = "11")]
    uid: String,
    #[prost(int32, tag = "12")]
    source: i32,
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
    #[prost(bool, tag = "4")]
    limit_orders: bool,
    #[prost(bool, tag = "5")]
    market_orders: bool,
    #[prost(string, tag = "6")]
    uid: String,
}

impl Response {
    fn event_time(&self) -> Option<prost_types::Timestamp> {
        self.status
            .as_ref()
            .and_then(|status| status.time)
            .or_else(|| self.index.as_ref().and_then(|index| index.time))
            .or_else(|| self.ping.as_ref().and_then(|ping| ping.time))
    }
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

fn acknowledge(
    response: Response,
    mappings: &[MarketMapping],
    kind: Kind,
) -> anyhow::Result<String> {
    let ack = match (kind, response.ack, response.index_ack) {
        (Kind::Status, Some(ack), None) | (Kind::Index, None, Some(ack))
            if response.ping.is_none() && response.index.is_none() && response.status.is_none() =>
        {
            ack
        }
        _ => anyhow::bail!("expected a matching snapshot acknowledgement"),
    };
    let mut pending: HashSet<_> = mappings.iter().map(|m| m.uid.as_str()).collect();
    let mut ids = HashSet::new();
    let stream = &ack
        .subscriptions
        .first()
        .context("missing snapshot acknowledgement")?
        .stream_id;
    anyhow::ensure!(
        !stream.trim().is_empty() && pending.len() == mappings.len(),
        "invalid snapshot stream or duplicate request"
    );

    for sub in &ack.subscriptions {
        anyhow::ensure!(
            sub.status == 1
                && sub.action == 1
                && &sub.stream_id == stream
                && !sub.subscription_id.trim().is_empty()
                && ids.insert(&sub.subscription_id)
                && pending.remove(sub.uid.as_str()),
            "invalid snapshot subscription acknowledgement ({})",
            sub.status
        );
    }
    anyhow::ensure!(pending.is_empty(), "incomplete snapshot acknowledgement");
    Ok(stream.clone())
}

fn route(frame: &Response, mappings: &[MarketMapping]) -> anyhow::Result<usize> {
    let uid = frame
        .status
        .as_ref()
        .map(|s| &s.uid)
        .or_else(|| frame.index.as_ref().map(|i| &i.uid));
    match uid {
        Some(uid) => mappings
            .iter()
            .position(|m| &m.uid == uid)
            .context("unknown snapshot instrument"),
        None => Ok(0), // Heartbeats belong to the stream.
    }
}

fn decode(
    kind: Kind,
    response: Response,
    mapping: &MarketMapping,
    stream_id: &str,
    now: UnixNanos,
    last_ping: &mut Option<UnixNanos>,
) -> anyhow::Result<Option<Observation>> {
    anyhow::ensure!(
        response.ack.is_none() && response.index_ack.is_none(),
        "duplicate snapshot acknowledgement"
    );

    match (kind, response.status, response.index, response.ping) {
        (Kind::Index, None, Some(last), None) => {
            mapping.identity(&last.uid)?;
            anyhow::ensure!(last.source == 1, "index source is not exchange");
            let ts_event = timestamp(last.time.context("missing index time")?)?;
            anyhow::ensure!(
                ts_event.as_u64() > 0 && ts_event <= now,
                "invalid index event time"
            );
            let price =
                mapping.price_decimal(decimal(last.price.context("missing index price")?)?)?;
            anyhow::ensure!(price.is_positive(), "non-positive MOEX index");
            Ok(Some(Observation::Index(MarketLastPrice {
                instrument: mapping.instrument,
                price,
                ts_event,
                ts_init: now,
            })))
        }
        (Kind::Status, Some(status), None, None) => {
            mapping.identity(&status.uid)?;
            let at = timestamp(status.time.context("missing status time")?)?;
            anyhow::ensure!(at.as_u64() > 0 && at <= now, "invalid status event time");
            Ok(Some(Observation::Status(
                source(status.code)?.to_owned(),
                at,
                now,
                Some(OrderEntryPermissions {
                    limit: status.limit_orders,
                    market: status.market_orders,
                }),
            )))
        }
        (_, None, None, Some(ping)) if ping.stream_id == stream_id => {
            if ping.time.is_some() {
                let at = ping.checked_at(Some(stream_id), now, *last_ping)?;
                anyhow::ensure!(
                    Duration::from_nanos(now.as_u64() - at.as_u64()) <= SnapshotStream::IDLE,
                    "stale snapshot heartbeat"
                );
                *last_ping = Some(at);
            }
            Ok(None)
        }
        _ => anyhow::bail!("unexpected snapshot frame"),
    }
}

pub(crate) struct SnapshotStream {
    kind: Kind,
    stream: Streaming<Response>,
    id: String,
    deadline: tokio::time::Instant,
    last_ping: Option<UnixNanos>,
}

impl SnapshotStream {
    const IDLE: Duration = Duration::from_secs(35);

    pub(crate) async fn connect(
        environment: Environment,
        token: SecretString,
        mappings: &[MarketMapping],
        timeout_secs: u64,
        kind: Kind,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(kind != Kind::Close, "session closes require REST polling");
        anyhow::ensure!(
            !mappings.is_empty() && mappings.len() <= MAX_SNAPSHOT_BATCH,
            "invalid snapshot selection"
        );

        for mapping in mappings {
            mapping.validate()?;
        }
        let subscribe = || Subscribe {
            action: 1,
            instruments: mappings
                .iter()
                .map(|m| Instrument { uid: m.uid.clone() })
                .collect(),
        };
        let body = Request {
            info: (kind == Kind::Status).then(subscribe),
            index: (kind == Kind::Index).then(subscribe),
            ping: PingSettings { delay_ms: 10_000 },
        };
        let duration = Duration::from_secs(timeout_secs);
        let mut stream = open_stream(environment, token, body, duration).await?;
        let frame = tokio::time::timeout(duration, stream.message())
            .await?
            .map_err(|status| {
                anyhow::anyhow!("T-Bank snapshot stream failure: {:?}", status.code())
            })?
            .context("snapshot stream closed before acknowledgement")?;
        let id = acknowledge(frame, mappings, kind)?;
        log::info!(
            "T-Bank {kind:?} stream acknowledged for {} instruments",
            mappings.len()
        );
        Ok(Self {
            kind,
            stream,
            id,
            deadline: tokio::time::Instant::now() + Self::IDLE,
            last_ping: None,
        })
    }

    pub(super) async fn next(
        &mut self,
        mappings: &[MarketMapping],
    ) -> anyhow::Result<(usize, Observation)> {
        loop {
            let frame = tokio::time::timeout_at(self.deadline, self.stream.message())
                .await?
                .map_err(|status| {
                    anyhow::anyhow!("T-Bank snapshot stream failure: {:?}", status.code())
                })?
                .context("snapshot stream closed")?;
            let init = stream_init_time(frame.event_time()).await?;
            let index = route(&frame, mappings)?;
            let previous = self.last_ping;
            let update = decode(
                self.kind,
                frame,
                &mappings[index],
                &self.id,
                init,
                &mut self.last_ping,
            )?;
            // Legacy ID-only pings cannot establish that the stream is current.
            if update.is_some() || previous != self.last_ping {
                self.deadline = tokio::time::Instant::now() + Self::IDLE;
            }

            if let Some(update) = update {
                return Ok((index, update));
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Observer {
    last_index: Option<IndexPriceUpdate>,
    last_close: Option<InstrumentClose>,
    previous: Option<String>,
    permissions: Option<OrderEntryPermissions>,
    status_revision: u64,
    last_event: Option<UnixNanos>,
}

impl From<TradingStatus> for Observation {
    fn from(status: TradingStatus) -> Self {
        let permissions = status.order_entry_permissions();
        Self::Status(
            status.source_status,
            status.observed_at,
            status.observed_at,
            Some(permissions),
        )
    }
}

impl Observation {
    pub(super) fn unavailable(at: UnixNanos) -> Self {
        Self::Status("STATUS_UNAVAILABLE".to_owned(), at, at, None)
    }

    pub(super) async fn snapshot(
        client: &TBankClient,
        mapping: &MarketMapping,
        kind: Kind,
    ) -> Option<Self> {
        if kind == Kind::Close {
            return match client
                .session_close_snapshot(std::slice::from_ref(mapping))
                .await
            {
                Ok(mut rows) => rows.pop().flatten().map(Self::Close),
                Err(e) => {
                    log::warn!(
                        "T-Bank session close unavailable for {}: {e:#}",
                        mapping.instrument
                    );
                    None
                }
            };
        }

        if kind == Kind::Index {
            return match client
                .last_price_snapshot(std::slice::from_ref(mapping))
                .await
            {
                Ok(mut rows) => rows.pop().flatten().map(Self::Index),
                Err(e) => {
                    log::warn!("T-Bank index unavailable for {}: {e:#}", mapping.instrument);
                    None
                }
            };
        }

        match client.trading_status(mapping).await {
            Ok(status) => Some(status.into()),
            Err(e) => {
                log::warn!(
                    "T-Bank status unavailable for {}: {e:#}",
                    mapping.instrument
                );
                Some(Self::unavailable(get_atomic_clock_realtime().get_time_ns()))
            }
        }
    }
}

impl Observer {
    pub(super) fn status_revision(&self) -> u64 {
        self.status_revision
    }

    pub(super) fn status_unavailable(&self) -> bool {
        self.previous.as_deref() == Some("STATUS_UNAVAILABLE")
    }

    pub(super) fn apply(
        &mut self,
        instrument: InstrumentId,
        observation: Observation,
    ) -> Option<Data> {
        match observation {
            Observation::Index(price) => self.index(price),
            Observation::Close(close) => {
                if close.instrument_id != instrument {
                    return None;
                }

                if let Some(last) = self.last_close
                    && close.ts_event <= last.ts_event
                {
                    if close.ts_event == last.ts_event && close.close_price != last.close_price {
                        log::warn!(
                            "Conflicting session closes at {} for {instrument}",
                            close.ts_event
                        );
                    }
                    return None;
                }
                self.last_close = Some(close);
                Some(Data::InstrumentClose(close))
            }
            Observation::Status(source, at, received, permissions) => self
                .update(instrument, &source, at, received, permissions)
                .map(Data::InstrumentStatus),
        }
    }

    fn index(&mut self, value: MarketLastPrice) -> Option<Data> {
        if !value.price.is_positive() {
            log::warn!("Invalid MOEX index value for {}", value.instrument);
            return None;
        }

        if let Some(last) = self.last_index
            && value.ts_event <= last.ts_event
        {
            if value.ts_event == last.ts_event && value.price != last.value {
                log::warn!(
                    "Conflicting MOEX index values at {} for {}",
                    value.ts_event,
                    value.instrument
                );
            }
            return None;
        }
        let update =
            IndexPriceUpdate::new(value.instrument, value.price, value.ts_event, value.ts_init);
        self.last_index = Some(update);
        Some(Data::IndexPrice(update))
    }

    fn update(
        &mut self,
        instrument: InstrumentId,
        source: &str,
        at: UnixNanos,
        received: UnixNanos,
        permissions: Option<OrderEntryPermissions>,
    ) -> Option<InstrumentStatus> {
        if self.last_event.is_some_and(|last| at < last) {
            return None;
        }
        // Unchanged snapshots also fence older buffered stream events.
        self.last_event = Some(at);
        self.status_revision = self.status_revision.wrapping_add(1);

        if self.previous.as_deref() == Some(source) && self.permissions == permissions {
            return None;
        }
        self.previous = Some(source.to_owned());
        self.permissions = permissions;
        let mut event = super::status_event(instrument, source, at, permissions);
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

    #[rstest::rstest]
    fn session_close_observer_ignores_duplicates_conflicts_and_regressions() {
        use nautilus_model::{enums::InstrumentCloseType, types::Price};

        let instrument = InstrumentId::from("GLDRUB_TOM-CETS.MOEX");
        let mut observer = Observer::default();
        let mut observe = |id, price: &str, time: u64| {
            let close = InstrumentClose::new(
                id,
                Price::from(price),
                InstrumentCloseType::EndOfSession,
                time.into(),
                15.into(),
            );
            observer.apply(instrument, Observation::Close(close))
        };
        assert!(observe(InstrumentId::from("OTHER.MOEX"), "100", 12).is_none());
        assert!(matches!(
            observe(instrument, "100", 10),
            Some(Data::InstrumentClose(_))
        ));
        assert!(observe(instrument, "100", 10).is_none());
        assert!(observe(instrument, "101", 10).is_none());
        assert!(observe(instrument, "101", 9).is_none());
        assert!(observe(instrument, "100", 11).is_some());
    }

    fn ack() -> Response {
        Response::decode(&b"\x22\x0f\x12\x0d\x10\x01\x1a\x01u\x22\x01s\x2a\x01i\x30\x01"[..])
            .unwrap()
    }

    fn update() -> Response {
        Response::decode(&b"\x42\x09\x10\x05\x1a\x02\x08\x01\x32\x01u"[..]).unwrap()
    }

    #[rstest::rstest]
    #[case("ok")]
    #[case("missing")]
    #[case("duplicate")]
    #[case("foreign")]
    #[case("stream")]
    #[case("id")]
    #[case("rejected")]
    fn status_batch_requires_exact_membership(#[case] fault: &str) {
        let second = MarketMapping {
            uid: "v".into(),
            instrument: InstrumentId::from("GLDRUB_TOM-CETS.MOEX"),
            ..mapping()
        };
        let mappings = [mapping(), second];
        let mut frame = ack();
        let subs = &mut frame.ack.as_mut().unwrap().subscriptions;
        let mut other = subs[0].clone();
        other.uid = "v".into();
        other.subscription_id = "j".into();
        match fault {
            "duplicate" => other.uid = "u".into(),
            "foreign" => other.uid = "w".into(),
            "stream" => other.stream_id = "other".into(),
            "id" => other.subscription_id = "i".into(),
            "rejected" => other.status = 2,
            _ => {}
        }

        if fault != "missing" {
            subs.insert(0, other);
        }
        assert_eq!(
            acknowledge(frame, &mappings, Kind::Status).is_ok(),
            fault == "ok"
        );
    }

    #[rstest::rstest]
    fn status_handover_keeps_healthy_sockets_until_an_actual_disconnect() {
        use std::sync::{Arc, Mutex, mpsc};

        use nautilus_network::{SocketState, SocketStateSink};

        use super::super::{Publication, SnapshotMember, SnapshotSessions, status_retry_routes};

        let mappings = [
            MarketMapping {
                uid: "v".into(),
                instrument: InstrumentId::from("GLDRUB_TOM-CETS.MOEX"),
                ..mapping()
            },
            mapping(),
        ];
        let (tx, rx) = mpsc::channel();
        let members = mappings
            .iter()
            .enumerate()
            .map(|(index, _)| {
                let tx = tx.clone();
                let sink = SocketStateSink::new(move |state| {
                    tx.send((index, state)).unwrap();
                });
                SnapshotMember {
                    publication: Arc::new(Mutex::new(Publication::new(sink))),
                    observer: Mutex::default(),
                }
            })
            .collect::<Vec<_>>();
        let mut full = ack();
        let subscriptions = &mut full.ack.as_mut().unwrap().subscriptions;
        subscriptions.push(Subscription {
            uid: "v".into(),
            subscription_id: "j".into(),
            ..subscriptions[0].clone()
        });
        let mut refused = full.clone();
        refused.ack.as_mut().unwrap().subscriptions[1].status = 2;
        let mut sessions = SnapshotSessions::default();
        assert!(acknowledge(refused.clone(), &mappings, Kind::Status).is_err());
        members[0]
            .observer
            .lock()
            .unwrap()
            .update(
                mappings[0].instrument,
                "STATUS_UNAVAILABLE",
                1.into(),
                1.into(),
                None,
            )
            .unwrap();
        let reduced = status_retry_routes(&members, Kind::Status).unwrap();
        assert_eq!(reduced, [1]);
        let selected = [mappings[reduced[0]].clone()];
        acknowledge(ack(), &selected, Kind::Status).unwrap();
        assert!(sessions.attach(&members, &reduced));
        assert_eq!(rx.try_recv().unwrap(), (1, SocketState::Connected));

        // A failed full retry leaves the original socket and its routing intact.
        assert!(acknowledge(refused, &mappings, Kind::Status).is_err());
        assert_eq!(reduced[route(&update(), &selected).unwrap()], 1);
        assert!(rx.try_recv().is_err());
        acknowledge(full, &mappings, Kind::Status).unwrap();
        assert!(sessions.attach(&members, &[0, 1]));
        assert_eq!(route(&update(), &mappings).unwrap(), 1);
        assert_eq!(rx.try_recv().unwrap(), (0, SocketState::Connected));
        assert!(rx.try_recv().is_err());

        // The returning member must control the same transport as the survivor.
        members[0].publication.lock().unwrap().request_reconnect();
        assert!(members[1].publication.lock().unwrap().reconnect_requested());
        drop(sessions);
        let mut closed = rx.try_iter().collect::<Vec<_>>();
        closed.sort_by_key(|(index, _)| *index);
        assert_eq!(
            closed,
            [
                (0, SocketState::Disconnected),
                (1, SocketState::Disconnected)
            ]
        );
    }

    #[rstest::rstest]
    fn status_handover_does_not_resurrect_a_cancelled_session() {
        use std::sync::{Arc, Mutex};

        use nautilus_network::SocketStateSink;

        use super::super::{Publication, SnapshotMember, SnapshotSessions};

        let members = [0, 1].map(|_| SnapshotMember {
            publication: Arc::new(Mutex::new(Publication::new(SocketStateSink::new(|_| {})))),
            observer: Mutex::default(),
        });
        let mut sessions = SnapshotSessions::default();
        assert!(sessions.attach(&members, &[1]));
        members[1].publication.lock().unwrap().request_reconnect();
        assert!(!sessions.attach(&members, &[0, 1]));
        assert!(members[0].publication.lock().unwrap().transport.is_none());
        drop(sessions);
        assert!(members[1].publication.lock().unwrap().transport.is_none());
    }

    #[rstest::rstest]
    fn status_batch_routes_by_uid() {
        let mappings = [
            MarketMapping {
                uid: "v".into(),
                instrument: InstrumentId::from("GLDRUB_TOM-CETS.MOEX"),
                ..mapping()
            },
            mapping(),
        ];
        assert_eq!(route(&update(), &mappings).unwrap(), 1);
        assert!(route(&update(), &mappings[..1]).is_err());
    }

    #[rstest::rstest]
    fn only_a_single_matching_acknowledgement_opens_a_session() {
        let map = mapping();
        assert_eq!(
            acknowledge(ack(), std::slice::from_ref(&map), Kind::Status).unwrap(),
            "s"
        );
        assert!(acknowledge(update(), std::slice::from_ref(&map), Kind::Status).is_err());
        let mut frame = ack();
        let subs = &mut frame.ack.as_mut().unwrap().subscriptions;
        subs.push(subs[0].clone());
        assert!(acknowledge(frame, std::slice::from_ref(&map), Kind::Status).is_err());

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
            assert!(acknowledge(frame, std::slice::from_ref(&map), Kind::Status).is_err());
        }
    }

    #[rstest::rstest]
    fn snapshot_heartbeat_has_one_clock_per_session(
        #[values(Kind::Status, Kind::Index)] kind: Kind,
    ) {
        let map = mapping();
        let now = UnixNanos::from(50_000_000_000_u64);
        let mut last = None;
        let ping = |seconds| Response {
            ping: Some(Ping {
                time: Some(prost_types::Timestamp { seconds, nanos: 0 }),
                stream_id: "s".into(),
            }),
            ..Default::default()
        };
        assert_eq!(ping(49).event_time().unwrap().seconds, 49);
        assert!(decode(kind, ping(14), &map, "s", now, &mut last).is_err());
        assert!(last.is_none());
        assert!(
            decode(kind, ping(49), &map, "s", now, &mut last)
                .unwrap()
                .is_none()
        );

        for bad in [48, 49, 51] {
            assert!(decode(kind, ping(bad), &map, "s", now, &mut last).is_err());
        }
        let legacy = Response::decode(&b"\x4a\x03\x12\x01s"[..]).unwrap();
        assert!(
            decode(kind, legacy, &map, "s", now, &mut last)
                .unwrap()
                .is_none()
        );
        assert_eq!(last, Some(UnixNanos::from(49_000_000_000_u64)));
        assert!(
            decode(kind, ping(50), &map, "s", now, &mut last)
                .unwrap()
                .is_none()
        );
        assert_eq!(last, Some(now));
    }

    #[rstest::rstest]
    fn status_permission_changes_are_published_without_a_phase_change() {
        let map = mapping();
        let now = UnixNanos::from(1_000_000_020_u64);
        let mut observer = Observer::default();

        for (flags, changed) in [(0x20, true), (0x20, false), (0x28, true)] {
            // Fields 4 and 5 are independent protobuf booleans.
            let bytes = [0x42, 11, 0x10, 5, 0x1a, 2, 8, 1, flags, 1, 0x32, 1, b'u'];
            let frame = Response::decode(&bytes[..]).unwrap();
            let update = decode(Kind::Status, frame, &map, "s", now, &mut None)
                .unwrap()
                .unwrap();
            let event = observer.apply(map.instrument, update);
            assert_eq!(event.is_some(), changed);

            if let Some(Data::InstrumentStatus(status)) = event {
                let permissions = status.order_entry_permissions().unwrap();
                assert_eq!(permissions.limit, flags == 0x20);
                assert_eq!(permissions.market, flags == 0x28);
                assert_eq!(status.is_trading, Some(true));
            }
        }
    }

    #[rstest::rstest]
    fn stream_checks_identity_time_and_session_after_acknowledgement() {
        let map = mapping();
        let now = UnixNanos::from(1_000_000_020_u64);
        let Observation::Status(source, at, received, permissions) =
            decode(Kind::Status, update(), &map, "s", now, &mut None)
                .unwrap()
                .unwrap()
        else {
            panic!("expected status")
        };
        assert_eq!(source, "SECURITY_TRADING_STATUS_NORMAL_TRADING");
        assert_eq!(at.as_u64(), 1_000_000_000);
        assert_eq!(received, now);
        assert_eq!(
            permissions,
            Some(OrderEntryPermissions {
                limit: false,
                market: false
            })
        );
        assert!(decode(Kind::Status, ack(), &map, "s", now, &mut None).is_err());
        assert!(
            decode(
                Kind::Status,
                update(),
                &map,
                "s",
                UnixNanos::default(),
                &mut None
            )
            .is_err()
        );
        let ping = Response::decode(&b"\x4a\x03\x12\x01s"[..]).unwrap();
        assert!(
            decode(Kind::Status, ping.clone(), &map, "s", now, &mut None)
                .unwrap()
                .is_none()
        );
        assert!(decode(Kind::Status, ping.clone(), &map, "other", now, &mut None).is_err());

        for field in 0..4 {
            let mut frame = update();
            let status = frame.status.as_mut().unwrap();
            match field {
                0 => status.uid.clear(),
                1 => status.code = 17,
                2 => status.time = None,
                _ => frame.ping = ping.ping.clone(),
            }
            assert!(decode(Kind::Status, frame, &map, "s", now, &mut None).is_err());
        }
    }

    #[rstest::rstest]
    fn unchanged_snapshot_fences_buffered_updates_across_reconnect() {
        let mut observer = Observer::default();
        let id = mapping().instrument;
        let open = source(5).unwrap();
        let closed = source(12).unwrap();
        let ns = UnixNanos::from;
        assert!(
            observer
                .update(id, closed, ns(1_u64), ns(1), None)
                .is_some()
        );
        assert!(observer.update(id, closed, ns(5), ns(5), None).is_none());
        assert!(observer.update(id, open, ns(4), ns(6), None).is_none());
        let event = observer.update(id, open, ns(7), ns(9), None).unwrap();
        assert_eq!(event.action, MarketStatusAction::Trading);
        assert_eq!(event.ts_event, ns(7));
        assert_eq!(event.ts_init, ns(9));
        let unknown = observer
            .update(id, "STATUS_UNAVAILABLE", ns(10), ns(10), None)
            .unwrap();
        assert_eq!(unknown.is_trading, None);
        assert!(observer.update(id, open, ns(8), ns(11), None).is_none());
        let dealer = observer
            .update(id, source(14).unwrap(), ns(12), ns(13), None)
            .unwrap();
        assert_eq!(dealer.is_trading, Some(false));
    }

    #[rstest::rstest]
    fn index_batch_requires_all_uids_and_routes_before_decoding() {
        let mut other = mapping();
        other.uid = "v".into();
        other.instrument = InstrumentId::from("RGBI-TQBR.MOEX");
        let routes = [other, mapping()];
        let mut frame = ack();
        frame.index_ack = frame.ack.take();
        assert!(acknowledge(frame.clone(), &routes, Kind::Index).is_err());
        let subs = &mut frame.index_ack.as_mut().unwrap().subscriptions;
        subs.push(Subscription {
            uid: "v".into(),
            subscription_id: "j".into(),
            ..subs[0].clone()
        });
        assert_eq!(acknowledge(frame, &routes, Kind::Index).unwrap(), "s");
        let update = Response {
            index: Some(LastPrice {
                uid: "v".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(route(&update, &routes).unwrap(), 0);
        assert!(route(&update, &routes[1..]).is_err());
    }

    #[rstest::rstest]
    fn index_frames_require_matching_ack_source_identity_and_time() {
        let map = mapping();
        let now = UnixNanos::from(1_000_000_020_u64);
        let frame =
            Response::decode(&b"\x52\x0f\x12\x0d\x10\x01\x1a\x01u\x22\x01s\x2a\x01i\x30\x01"[..])
                .unwrap();
        assert_eq!(
            acknowledge(frame.clone(), std::slice::from_ref(&map), Kind::Index).unwrap(),
            "s"
        );
        assert!(acknowledge(frame, std::slice::from_ref(&map), Kind::Status).is_err());
        assert!(acknowledge(ack(), std::slice::from_ref(&map), Kind::Index).is_err());
        assert!(decode(Kind::Index, update(), &map, "s", now, &mut None).is_err());

        let valid =
            Response::decode(&b"\x5a\x0d\x12\x02\x08\x7b\x1a\x02\x08\x01\x5a\x01u\x60\x01"[..])
                .unwrap();
        assert!(decode(Kind::Status, valid.clone(), &map, "s", now, &mut None).is_err());
        let Some(Observation::Index(price)) =
            decode(Kind::Index, valid.clone(), &map, "s", now, &mut None).unwrap()
        else {
            panic!("expected index");
        };
        assert_eq!(price.price.to_string(), "123.00");
        assert_eq!(price.ts_event.as_u64(), 1_000_000_000);
        assert_eq!(price.ts_init, now);

        for field in 0..6 {
            let mut frame = valid.clone();
            let index = frame.index.as_mut().unwrap();
            match field {
                0 => index.uid.clear(),
                1 => index.source = 2,
                2 => index.time = None,
                3 => index.price = None,
                4 => index.price = Some(Quotation::default()),
                _ => frame.status = update().status,
            }
            assert!(decode(Kind::Index, frame, &map, "s", now, &mut None).is_err());
        }
    }

    #[rstest::rstest]
    fn index_refresh_and_reconnect_suppress_replays_without_losing_flat_ticks() {
        let mut observer = Observer::default();
        let mut sample = MarketLastPrice {
            instrument: InstrumentId::from("IMOEX-TQBR.MOEX"),
            price: "2200.000000001".parse().unwrap(),
            ts_event: UnixNanos::from(100_u64),
            ts_init: UnixNanos::from(120_u64),
        };
        let Some(Data::IndexPrice(first)) = observer.index(sample) else {
            panic!("expected index price");
        };
        assert_eq!(first.instrument_id, sample.instrument);
        assert_eq!(first.value, sample.price);
        assert_eq!(first.ts_event, sample.ts_event);
        assert_eq!(first.ts_init, sample.ts_init);
        assert!(observer.index(sample).is_none());
        sample.ts_event = UnixNanos::from(99_u64);
        assert!(observer.index(sample).is_none());
        sample.ts_event = UnixNanos::from(101_u64);
        assert!(observer.index(sample).is_some());
        sample.price = "2200.000000002".parse().unwrap();
        assert!(observer.index(sample).is_none());
    }
}

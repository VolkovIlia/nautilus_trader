//! Owned, bounded T-Bank exchange snapshot subscriptions.
//!
//! Each book consumer owns one fixed-depth server stream. Reconnect starts a new
//! acknowledgement generation, never claims trade or book history recovery.
//! Cancellation fences all subsequent publication for the released consumer.

pub(crate) mod candles;
pub(crate) mod snapshot;

mod definitions;
mod initial_quote;

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fmt::Display,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context;
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::{
    SocketControl, SocketControlFactory, SocketReconnectRequestOutcome,
    task::{TaskGroup, TaskRef},
};
use nautilus_model::{
    data::{Bar, BarType, BookOrder, Data, InstrumentStatus, status::OrderEntryPermissions},
    enums::MarketStatusAction,
    financial::TermsBook,
    identifiers::{ClientId, InstrumentId},
};
use nautilus_network::{SocketState, SocketStateSink};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use self::snapshot::{Kind, Observation};
use crate::{
    BarMapping,
    grpc::{Interrupted, RegressedBook, SnapshotTimeout},
    market::{CrossedBook, MarketMapping, MarketSnapshot},
    market_stream::{MarketObservation, ObservationTimeout, Selection, interval},
    tbank::TBankClient,
};

const MAX_STREAMS: usize = 16;
const MAX_RECONNECTS: u32 = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum Consumer {
    Quote,
    Depth,
    Deltas,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Readiness {
    AwaitingSnapshot,
    Ready,
    Failed,
    Released,
}

#[derive(Debug)]
struct Publication {
    state: Readiness,
    last_event: Option<UnixNanos>,
    reconnects: u32,
    sink: SocketStateSink,
    transport: Option<CancellationToken>,
}

impl Publication {
    fn new(sink: SocketStateSink) -> Self {
        Self {
            state: Readiness::AwaitingSnapshot,
            last_event: None,
            reconnects: 0,
            sink,
            transport: None,
        }
    }

    fn request_reconnect(&self) -> SocketReconnectRequestOutcome {
        use SocketReconnectRequestOutcome as Outcome;
        if matches!(self.state, Readiness::Released | Readiness::Failed) {
            return Outcome::Closed;
        }
        let Some(token) = &self.transport else {
            return Outcome::AlreadyReconnecting;
        };

        if token.is_cancelled() {
            return Outcome::AlreadyReconnecting;
        }
        token.cancel();
        Outcome::Accepted
    }

    fn reconnect_requested(&self) -> bool {
        self.transport
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
    }

    // The caller holds the same lock as request_reconnect. Publish a repaired
    // interval and its closing event together before moving the recovery cursor.
    fn publish_feed(
        &mut self,
        mut repaired: Vec<Bar>,
        data: Data,
        sender: &EventSender<DataEvent>,
    ) -> anyhow::Result<bool> {
        if self.reconnect_requested() {
            return Ok(false);
        }
        let (at, equal_allowed) = match &data {
            Data::Bar(bar) => (bar.ts_event, false),
            Data::Trade(tick) => (tick.ts_event, true),
            _ => anyhow::bail!("unexpected T-Bank market event"),
        };
        anyhow::ensure!(
            self.last_event
                .is_none_or(|last| at > last || (equal_allowed && at == last)),
            "duplicate candle or regressing market event"
        );

        if !repaired.is_empty() {
            let Data::Bar(current) = &data else {
                anyhow::bail!("unexpected candle repair on trade feed");
            };
            let mut previous = self.last_event;
            // Earlier pages were unavailable to the strategy until the complete
            // gap passed verification. Preserve exchange closes for replay.
            for bar in &mut repaired {
                anyhow::ensure!(
                    bar.bar_type == current.bar_type
                        && previous.is_none_or(|last| last < bar.ts_event)
                        && bar.ts_event < at
                        && bar.ts_event <= bar.ts_init
                        && bar.ts_init <= current.ts_init,
                    "inconsistent candle repair at publication"
                );
                previous = Some(bar.ts_event);
                bar.ts_init = current.ts_init;
            }
        }

        for event in repaired
            .into_iter()
            .map(Data::Bar)
            .chain(std::iter::once(data))
        {
            sender
                .send(DataEvent::Data(event))
                .map_err(|_| anyhow::anyhow!("market data receiver closed"))?;
        }
        self.last_event = Some(at);
        self.state = Readiness::Ready;
        Ok(true)
    }

    fn await_snapshot(&mut self) -> bool {
        if matches!(self.state, Readiness::Released | Readiness::Failed) {
            return false;
        }
        self.state = Readiness::AwaitingSnapshot;
        true
    }

    fn gap(&mut self) -> Option<Duration> {
        if !self.await_snapshot() {
            return None;
        }

        if self.reconnects == MAX_RECONNECTS {
            self.state = Readiness::Failed;
            return None;
        }
        let delay = Duration::from_secs(1_u64 << self.reconnects);
        self.reconnects += 1;
        Some(delay)
    }

    // A small regression still invalidates the RPC. Only shorten the first
    // delay for a usable book and charge the normal retry budget either way.
    fn book_gap(
        &mut self,
        regression: Option<Duration>,
        pacer: &crate::common::RequestPacer,
    ) -> Option<Duration> {
        let ready = self.state == Readiness::Ready;
        let delay = self.gap()?;

        if ready
            && self.reconnects == 1
            && regression.is_some_and(|lag| lag <= delay)
            && pacer.try_acquire()
        {
            return Some(Duration::ZERO);
        }
        Some(delay)
    }

    fn admit(&mut self, snapshot: &MarketSnapshot, consumer: Consumer) -> anyhow::Result<bool> {
        anyhow::ensure!(
            !matches!(self.state, Readiness::Released | Readiness::Failed),
            "subscription not active"
        );
        let event = snapshot.depth.ts_event;
        anyhow::ensure!(
            self.last_event.is_none_or(|last| event >= last),
            "snapshot regressed across sessions"
        );
        let ready = consumer != Consumer::Quote || snapshot.quote.is_some();
        // One initial snapshot may repeat the last book on every reconnect. Require
        // progress within this acknowledged session before restoring the retry budget.
        if ready
            && self.state == Readiness::Ready
            && self.last_event.is_some_and(|last| event > last)
        {
            self.reconnects = 0;
        }
        self.last_event = Some(event);
        self.state = if ready {
            Readiness::Ready
        } else {
            Readiness::AwaitingSnapshot
        };
        Ok(ready)
    }
}

// A worker owns one RPC at a time. The transport lifetime is independent of
// the first usable quote, candle recovery and exchange trading status.
struct Session {
    publication: Arc<Mutex<Publication>>,
    reconnect: CancellationToken,
}

impl Session {
    fn open(publication: &Arc<Mutex<Publication>>) -> Option<Self> {
        Self::join(publication, CancellationToken::new())
    }

    fn join(publication: &Arc<Mutex<Publication>>, reconnect: CancellationToken) -> Option<Self> {
        let mut state = publication.lock().ok()?;
        if matches!(state.state, Readiness::Released | Readiness::Failed)
            || state.transport.is_some()
        {
            return None;
        }
        state.transport = Some(reconnect.clone());
        state.sink.publish(SocketState::Connected);
        Some(Self {
            publication: Arc::clone(publication),
            reconnect,
        })
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let mut state = self
            .publication
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.transport = None;
        if state.state != Readiness::Released {
            state.sink.publish(SocketState::Disconnected);
        }
    }
}

fn endpoint(kind: &str, instrument: impl Display) -> String {
    let label = format!("tbank-{kind}-{instrument}");
    if crate::common::segment(&label).is_ok() {
        label
    } else {
        format!("tbank-{kind}-{:x}", Sha256::digest(label.as_bytes()))
    }
}

#[derive(Debug)]
struct OwnedStream {
    depth: usize,
    cancel: CancellationToken,
    publication: Arc<Mutex<Publication>>,
    task: TaskRef,
    control: SocketControl,
}

impl OwnedStream {
    fn release(&self) {
        self.release_member(true);
    }

    fn release_member(&self, last: bool) {
        // The worker holds the same lock while sending. Once release returns,
        // it cannot enqueue another message from this stream.
        let mut state = self
            .publication
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.state = Readiness::Released;

        if last {
            self.cancel.cancel();
        }
        drop(state);
        self.control.deregister();
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Feed {
    Bars(BarType),
    Trades(InstrumentId),
}

#[derive(Debug)]
pub(crate) struct Subscriptions {
    sockets: SocketControlFactory,
    tasks: TaskGroup,
    streams: HashMap<(InstrumentId, Consumer), OwnedStream>,
    feeds: HashMap<Feed, OwnedStream>,
    snapshots: HashMap<(InstrumentId, Kind), OwnedStream>,
    definitions: Option<tokio::sync::watch::Sender<Arc<definitions::Selection>>>,
}

impl Subscriptions {
    pub(crate) fn new(client_id: ClientId) -> Self {
        Self {
            sockets: SocketControlFactory::new(client_id, None),
            tasks: TaskGroup::new(),
            streams: HashMap::new(),
            feeds: HashMap::new(),
            snapshots: HashMap::new(),
            definitions: None,
        }
    }

    pub(crate) fn healthy(&self) -> bool {
        self.streams
            .values()
            .chain(self.feeds.values())
            .chain(self.snapshots.values())
            .all(|stream| {
                stream.task.is_active()
                    && stream
                        .publication
                        .lock()
                        .is_ok_and(|state| state.state != Readiness::Failed)
            })
            && self
                .definitions
                .as_ref()
                .is_none_or(|sender| !sender.is_closed())
    }

    fn publication(
        &self,
        label: String,
        recoverable: bool,
    ) -> (SocketControl, Arc<Mutex<Publication>>) {
        let control = self.sockets.control(label);
        let publication = Arc::new(Mutex::new(Publication::new(control.sink())));
        let weak = Arc::downgrade(&publication);
        control.register(move || {
            if !recoverable {
                return SocketReconnectRequestOutcome::Unsupported;
            }
            weak.upgrade()
                .and_then(|owner| owner.lock().ok().map(|state| state.request_reconnect()))
                .unwrap_or(SocketReconnectRequestOutcome::Closed)
        });
        (control, publication)
    }

    fn ensure_capacity(&self) -> anyhow::Result<()> {
        let feed_tasks: HashSet<_> = self
            .feeds
            .values()
            .chain(self.snapshots.values())
            .map(|feed| feed.task.id())
            .collect();
        anyhow::ensure!(
            self.streams.len() + feed_tasks.len() < MAX_STREAMS && self.tasks.len() < MAX_STREAMS,
            "stream capacity exhausted"
        );
        Ok(())
    }

    pub(crate) fn subscribe_snapshot(
        &mut self,
        client: TBankClient,
        mapping: MarketMapping,
        kind: Kind,
        sender: EventSender<DataEvent>,
    ) -> anyhow::Result<()> {
        mapping.validate()?;
        let id = (mapping.instrument, kind);

        if self
            .snapshots
            .get(&id)
            .is_some_and(|prior| prior.task.is_active())
        {
            return Ok(());
        }
        self.unsubscribe_snapshot(mapping.instrument, kind);
        self.subscribe_snapshot_group(client, vec![mapping], kind, sender)
    }

    pub(crate) fn can_group_snapshots(&self, mappings: &[MarketMapping], kind: Kind) -> bool {
        let mut ids = HashSet::new();
        let mut uids = HashSet::new();
        mappings.len() > 1
            && mappings.iter().all(|m| {
                m.validate().is_ok()
                    && ids.insert(m.instrument)
                    && uids.insert(&m.uid)
                    && !self.snapshots.contains_key(&(m.instrument, kind))
            })
    }

    pub(crate) fn subscribe_snapshot_group(
        &mut self,
        mut client: TBankClient,
        mappings: Vec<MarketMapping>,
        kind: Kind,
        sender: EventSender<DataEvent>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            mappings.len() == 1 || self.can_group_snapshots(&mappings, kind),
            "invalid snapshot subscription group"
        );
        self.ensure_capacity()?;
        let cancel = self.tasks.cancellation_token();
        let label = match kind {
            Kind::Close => "close",
            Kind::Index => "index",
            Kind::Status => "status",
        };

        // An index subscription has its own verified point mapping and no
        // tradable instrument terms. Keep REST recovery aligned with gRPC.
        if kind == Kind::Index {
            client.snapshot_terms = None;
        }
        let mut members = Vec::new();
        let mut publications = Vec::new();

        for mapping in &mappings {
            let (control, publication) =
                self.publication(endpoint(label, mapping.instrument), kind != Kind::Close);
            publications.push(Arc::clone(&publication));
            members.push((mapping.instrument, control, publication));
        }
        let task = self.tasks.spawn_named(
            match kind {
                Kind::Close => "tbank-session-close",
                Kind::Status => "tbank-instrument-status",
                Kind::Index => "tbank-index-price",
            },
            run_snapshot(client, mappings, kind, sender, cancel.clone(), publications),
        )?;

        for (instrument, control, publication) in members {
            self.snapshots.insert(
                (instrument, kind),
                OwnedStream {
                    depth: 0,
                    cancel: cancel.clone(),
                    publication,
                    task: task.clone(),
                    control,
                },
            );
        }
        Ok(())
    }

    pub(crate) fn unsubscribe_snapshot(&mut self, instrument: InstrumentId, kind: Kind) {
        if let Some(stream) = self.snapshots.remove(&(instrument, kind)) {
            let last = !self
                .snapshots
                .values()
                .any(|other| other.task.id() == stream.task.id());
            stream.release_member(last);
        }
    }

    pub(crate) fn subscribe(
        &mut self,
        client: TBankClient,
        mapping: MarketMapping,
        consumer: Consumer,
        depth: usize,
        sender: EventSender<DataEvent>,
    ) -> anyhow::Result<()> {
        mapping.validate()?;
        anyhow::ensure!(
            matches!(depth, 1 | 10 | 20 | 30 | 40 | 50),
            "unsupported stream depth"
        );
        anyhow::ensure!(
            consumer != Consumer::Quote || depth == 1,
            "quotes require depth one"
        );
        let key = (mapping.instrument, consumer);
        if let Some(prior) = self.streams.get(&key) {
            anyhow::ensure!(
                prior.depth == depth,
                "release previous depth before changing it"
            );

            if prior.task.is_active() {
                return Ok(());
            }
            prior.release();
            self.streams.remove(&key);
        }
        self.ensure_capacity()?;
        let cancel = self.tasks.cancellation_token();
        let label = match consumer {
            Consumer::Quote => "quotes",
            Consumer::Depth => "depth",
            Consumer::Deltas => "deltas",
        };
        let (control, publication) = self.publication(endpoint(label, mapping.instrument), true);
        let task = self.tasks.spawn_named(
            "tbank-book-stream",
            run(
                client,
                mapping,
                consumer,
                depth,
                sender,
                cancel.clone(),
                Arc::clone(&publication),
            ),
        )?;
        self.streams.insert(
            key,
            OwnedStream {
                depth,
                cancel,
                publication,
                task,
                control,
            },
        );
        Ok(())
    }

    pub(crate) fn unsubscribe(&mut self, instrument: InstrumentId, consumer: Consumer) {
        if let Some(stream) = self.streams.remove(&(instrument, consumer)) {
            stream.release();
        }
    }

    pub(crate) fn subscribe_candles(
        &mut self,
        client: TBankClient,
        mapping: BarMapping,
        uid: String,
        recovery: candles::Recovery,
        sender: EventSender<DataEvent>,
    ) -> anyhow::Result<()> {
        crate::common::segment(&uid)?;
        interval(mapping.minutes()?)?;
        anyhow::ensure!(
            mapping.volume_multiplier.fract().is_zero(),
            "lot size must be integral"
        );
        self.subscribe_feed(client, Selection::Candles(mapping, uid), recovery, sender)
    }

    pub(crate) fn subscribe_trade_batch(
        &mut self,
        client: TBankClient,
        mappings: Vec<MarketMapping>,
        terms: Option<Arc<TermsBook>>,
        sender: EventSender<DataEvent>,
    ) -> anyhow::Result<()> {
        self.ensure_capacity()?;
        let cancel = self.tasks.cancellation_token();
        let mut members = Vec::new();
        let mut publications = HashMap::new();

        for mapping in &mappings {
            let id = mapping.instrument;
            let (control, publication) = self.publication(endpoint("trades", id), false);
            publications.insert(id, Arc::clone(&publication));
            members.push((id, control, publication));
        }

        let task = self.tasks.spawn_named(
            "tbank-trade-batch",
            run_trade_batch(
                client,
                mappings,
                terms,
                sender,
                cancel.clone(),
                publications,
            ),
        )?;

        for (id, control, publication) in members {
            self.feeds.insert(
                Feed::Trades(id),
                OwnedStream {
                    depth: 0,
                    cancel: cancel.clone(),
                    publication,
                    task: task.clone(),
                    control,
                },
            );
        }
        Ok(())
    }

    pub(crate) fn can_group_trades(&self, mappings: &[MarketMapping]) -> bool {
        let mut ids = HashSet::new();
        let mut uids = HashSet::new();
        mappings.len() > 1
            && mappings.iter().all(|mapping| {
                mapping.validate().is_ok()
                    && ids.insert(mapping.instrument)
                    && uids.insert(&mapping.uid)
                    && !self.feeds.contains_key(&Feed::Trades(mapping.instrument))
            })
    }

    pub(crate) fn subscribe_trades(
        &mut self,
        client: TBankClient,
        mapping: MarketMapping,
        terms: Option<Arc<TermsBook>>,
        sender: EventSender<DataEvent>,
    ) -> anyhow::Result<()> {
        mapping.validate()?;
        self.subscribe_feed(
            client,
            Selection::Trades(mapping),
            candles::Recovery {
                terms,
                ..Default::default()
            },
            sender,
        )
    }

    fn subscribe_feed(
        &mut self,
        client: TBankClient,
        selection: Selection,
        recovery: candles::Recovery,
        sender: EventSender<DataEvent>,
    ) -> anyhow::Result<()> {
        let (key, name) = match &selection {
            Selection::Candles(mapping, _) => (Feed::Bars(mapping.bar_type), "tbank-candle-stream"),
            Selection::Trades(mapping) => (Feed::Trades(mapping.instrument), "tbank-trade-stream"),
        };

        if let Some(prior) = self.feeds.get(&key) {
            if prior.task.is_active() {
                return Ok(());
            }
            // A gap requires explicit unsubscribe/backfill/resubscribe, not a silent retry.
            anyhow::bail!(
                "{key:?} session failed; repair history and release before resubscribing"
            );
        }
        self.ensure_capacity()?;
        let cancel = self.tasks.cancellation_token();
        let (label, recoverable) = match key {
            Feed::Bars(bar) => (endpoint("bars", bar), true),
            Feed::Trades(id) => (endpoint("trades", id), false),
        };
        let (control, publication) = self.publication(label, recoverable);
        let task = self.tasks.spawn_named(
            name,
            run_feed(
                client,
                selection,
                recovery,
                sender,
                cancel.clone(),
                Arc::clone(&publication),
            ),
        )?;
        self.feeds.insert(
            key,
            OwnedStream {
                depth: 0,
                cancel,
                publication,
                task,
                control,
            },
        );
        Ok(())
    }

    pub(crate) fn unsubscribe_candles(&mut self, bar_type: BarType) {
        if let Some(stream) = self.feeds.remove(&Feed::Bars(bar_type)) {
            stream.release();
        }
    }

    pub(crate) fn unsubscribe_trades(&mut self, instrument: InstrumentId) {
        if let Some(stream) = self.feeds.remove(&Feed::Trades(instrument)) {
            let last = !self
                .feeds
                .values()
                .any(|other| other.task.id() == stream.task.id());
            stream.release_member(last);
        }
    }

    fn release_all(&mut self) {
        self.release_definitions();

        for stream in self
            .streams
            .values()
            .chain(self.feeds.values())
            .chain(self.snapshots.values())
        {
            stream.release();
        }
        self.streams.clear();
        self.feeds.clear();
        self.snapshots.clear();
    }

    pub(crate) fn stop(&mut self) {
        self.release_all();
        self.tasks.abort();
    }

    pub(crate) async fn connect(&self) -> anyhow::Result<()> {
        if !self.tasks.is_open() {
            self.tasks
                .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
                .await?;
            self.tasks.start_generation()?;
        }
        Ok(())
    }

    pub(crate) async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.release_all();
        self.tasks.begin_shutdown();
        self.tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
            .await?;
        Ok(())
    }
}

impl Drop for Subscriptions {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Debug, Default)]
struct CandleReconnect {
    attempts: u32,
    needs_overlap: bool,
}

impl CandleReconnect {
    // A verified break preserves the remaining budget. The first subsequent
    // close must still agree with history, even if it is adjacent.
    fn delay(&mut self, paused: bool) -> Option<Duration> {
        self.needs_overlap = true;

        if paused {
            return Some(Duration::ZERO);
        }

        if self.attempts >= MAX_RECONNECTS {
            return None;
        }
        self.attempts += 1;
        Some(Duration::from_secs(1 << self.attempts))
    }
}

async fn candle_pause(
    client: &TBankClient,
    selection: &Selection,
    error: &anyhow::Error,
) -> anyhow::Result<bool> {
    let Selection::Candles(mapping, uid) = selection else {
        return Ok(false);
    };

    if !error.is::<ObservationTimeout>() {
        return Ok(false);
    }
    let market = MarketMapping::from_bar(*mapping, uid)?;
    wait_for_exchange(client, &market, PausePolicy::Candles).await
}

async fn run_trade_batch(
    client: TBankClient,
    mappings: Vec<MarketMapping>,
    terms: Option<Arc<TermsBook>>,
    sender: EventSender<DataEvent>,
    cancel: CancellationToken,
    publications: HashMap<InstrumentId, Arc<Mutex<Publication>>>,
) {
    let run = async {
        let mut stream = client.batch_trade_stream(mappings).await?;
        if let Some(book) = &terms {
            stream.set_terms(book);
        }
        let _sessions: Vec<_> = publications.values().filter_map(Session::open).collect();

        loop {
            let tick = stream.next().await?;
            let publication = publications
                .get(&tick.instrument_id)
                .context("unmapped trade tick")?;
            let mut state = publication
                .lock()
                .map_err(|_| anyhow::anyhow!("publication lock poisoned"))?;

            if state.state != Readiness::Released {
                state.publish_feed(Vec::new(), Data::Trade(tick), &sender)?;
            }
        }
    };
    let result: anyhow::Result<()> = tokio::select! {
        biased;
        () = cancel.cancelled() => return,
        result = run => result,
    };

    if let Err(e) = result {
        for publication in publications.values() {
            if let Ok(mut state) = publication.lock()
                && state.state != Readiness::Released
            {
                state.state = Readiness::Failed;
            }
        }
        log::error!("T-Bank trade batch stopped; history repair required: {e:#}");
    }
}

// Anonymous trades have no reliable overlap identity. Only candles can be repaired.
async fn run_feed(
    client: TBankClient,
    selection: Selection,
    recovery: candles::Recovery,
    sender: EventSender<DataEvent>,
    cancel: CancellationToken,
    publication: Arc<Mutex<Publication>>,
) {
    let result = async {
        let joined = get_atomic_clock_realtime().get_time_ns();
        let mut recovery = recovery;
        let mut sequence = 0_u64;
        let mut previous = None;
        let mut reconnect = CandleReconnect::default();

        'session: loop {
            let opened = match selection.clone() {
                Selection::Candles(mapping, uid) => client.candle_stream(mapping, uid).await,
                Selection::Trades(mapping) => client.trade_stream(mapping).await,
            };
            let mut stream = match opened {
                Ok(stream) => stream,
                Err(e) if selection.can_recover(&e) => {
                    if previous.is_none() {
                        recovery.start.get_or_insert(joined);
                    }
                    let Some(delay) = reconnect.delay(false) else {
                        return Err(e);
                    };
                    log::warn!("T-Bank candle connection failed, retrying: {e:#}");
                    tokio::time::sleep(delay).await;
                    continue;
                }
                Err(e) => return Err(e),
            };

            stream.set_terms(recovery.terms.clone());
            let Some(session) = Session::open(&publication) else {
                return Ok(());
            };

            loop {
                let observation = tokio::select! {
                    biased;
                    () = session.reconnect.cancelled() => Err(anyhow::anyhow!("reconnect requested").context(Interrupted)),
                    result = stream.next_live_observation() => result,
                };
                let next = match observation {
                    Ok(next) => next,
                    Err(e) if selection.can_recover(&e) => {
                        if previous.is_none() {
                            recovery.start.get_or_insert(joined);
                        }
                        drop(stream);
                        drop(session);
                        let paused = candle_pause(&client, &selection, &e).await.unwrap_or_else(
                            |status_error| {
                                log::warn!("T-Bank candle status check failed: {status_error:#}");
                                false
                            },
                        );
                        let Some(delay) = reconnect.delay(paused) else {
                            return Err(e);
                        };

                        if !paused {
                            log::warn!(
                                "T-Bank candle stream interrupted, reconnect {}: {e:#}",
                                reconnect.attempts
                            );
                            tokio::time::sleep(delay).await;
                        }
                        continue 'session;
                    }
                    Err(e) => return Err(e),
                };
                let mut repaired = Vec::new();
                let data = match next {
                    MarketObservation::Candle(mut bar) => {
                        let Selection::Candles(mapping, uid) = &selection else {
                            anyhow::bail!("unexpected candle on trade feed");
                        };

                        if let Some(last) = &previous
                            && crate::common::same_bar(last, &bar)
                        {
                            continue;
                        }

                        if previous.is_none()
                            && recovery.start.is_some_and(|start| bar.ts_event < start)
                        {
                            continue;
                        }
                        repaired = tokio::select! {
                            biased;
                            () = session.reconnect.cancelled() => continue,
                            result = recovery.reconcile(
                                &client, *mapping, uid, previous, &mut bar, reconnect.needs_overlap,
                            ) => result?,
                        };
                        Data::Bar(bar)
                    }
                    MarketObservation::Trade(trade) => {
                        let identity = stream.identity().context("missing trade subscription")?;
                        sequence = sequence
                            .checked_add(1)
                            .context("trade sequence exhausted")?;
                        let tick = trade.to_tick(identity, sequence)?;
                        Data::Trade(tick)
                    }
                };
                let mut state = publication
                    .lock()
                    .map_err(|_| anyhow::anyhow!("publication lock poisoned"))?;
                if cancel.is_cancelled() || state.state == Readiness::Released {
                    return Ok::<(), anyhow::Error>(());
                }
                let close = match &data {
                    Data::Bar(bar) => Some(*bar),
                    _ => None,
                };

                if state.publish_feed(repaired, data, &sender)?
                    && let Some(bar) = close
                {
                    previous = Some(bar);
                    reconnect = CandleReconnect::default();
                }
            }
        }
    };
    // Cancellation drops the in-flight gRPC operation; release also fences send.
    let result = tokio::select! {
        biased;
        () = cancel.cancelled() => return,
        result = result => result,
    };

    if let Err(e) = result {
        if let Ok(mut state) = publication.lock()
            && state.state != Readiness::Released
        {
            state.state = Readiness::Failed;
        }
        log::error!("T-Bank {selection:?} stream stopped; history repair required: {e:#}");
    }
}

fn publish(
    snapshot: MarketSnapshot,
    last: &mut Option<MarketSnapshot>,
    consumer: Consumer,
    sender: &EventSender<DataEvent>,
    publication: &Mutex<Publication>,
    cancel: &CancellationToken,
) -> anyhow::Result<()> {
    let mut state = publication
        .lock()
        .map_err(|_| anyhow::anyhow!("publication lock poisoned"))?;

    if cancel.is_cancelled() || state.state == Readiness::Released || state.reconnect_requested() {
        return Ok(());
    }

    // A reconnect needs a full L2 reset, but replaying the same quote would
    // manufacture another strategy callback with a newer receipt time.
    let repeat = (consumer == Consumer::Quote || state.state == Readiness::Ready)
        && last.as_ref().is_some_and(|book| same_book(book, &snapshot));
    let retries = state.reconnects;
    let ready = state.admit(&snapshot, consumer)?;
    if retries > 0 && state.reconnects == 0 {
        log::info!(
            "T-Bank {consumer:?} stream advanced for {} at {}",
            snapshot.depth.instrument_id,
            snapshot.depth.ts_event
        );
    }

    if repeat {
        return Ok(());
    }

    if !ready {
        *last = Some(snapshot);
        return Ok(());
    }
    let data = match consumer {
        Consumer::Quote => Data::Quote(snapshot.quote.context("missing quote")?),
        Consumer::Depth => Data::BookDepth(Box::new(snapshot.depth.clone())),
        Consumer::Deltas => Data::BookDeltas(Box::new(snapshot.to_deltas()?)),
    };
    sender
        .send(DataEvent::Data(data))
        .map_err(|_| anyhow::anyhow!("market data receiver closed"))?;
    *last = Some(snapshot);
    Ok(())
}

// These are exchange observations. Dealer liquidity and broker permissions
// cannot establish that the exchange is trading.
pub(crate) fn exchange_action(status: &str) -> MarketStatusAction {
    match status {
        "SECURITY_TRADING_STATUS_NORMAL_TRADING"
        | "SECURITY_TRADING_STATUS_TRADING_AT_CLOSING_AUCTION_PRICE" => MarketStatusAction::Trading,
        "SECURITY_TRADING_STATUS_BREAK_IN_TRADING" => MarketStatusAction::Pause,
        "SECURITY_TRADING_STATUS_SESSION_CLOSE" => MarketStatusAction::Close,
        "SECURITY_TRADING_STATUS_OPENING_PERIOD" => MarketStatusAction::PreOpen,
        "SECURITY_TRADING_STATUS_CLOSING_PERIOD" => MarketStatusAction::PreClose,
        "SECURITY_TRADING_STATUS_OPENING_AUCTION_PERIOD"
        | "SECURITY_TRADING_STATUS_DARK_POOL_AUCTION"
        | "SECURITY_TRADING_STATUS_CLOSING_AUCTION"
        | "SECURITY_TRADING_STATUS_DISCRETE_AUCTION" => MarketStatusAction::Cross,
        "SECURITY_TRADING_STATUS_DEALER_NORMAL_TRADING"
        | "SECURITY_TRADING_STATUS_DEALER_BREAK_IN_TRADING"
        | "SECURITY_TRADING_STATUS_DEALER_NOT_AVAILABLE_FOR_TRADING"
        | "SECURITY_TRADING_STATUS_NOT_AVAILABLE_FOR_TRADING" => {
            MarketStatusAction::NotAvailableForTrading
        }
        _ => MarketStatusAction::None,
    }
}

fn exchange_paused(status: &str) -> bool {
    matches!(
        exchange_action(status),
        MarketStatusAction::Pause
            | MarketStatusAction::Close
            | MarketStatusAction::NotAvailableForTrading
    )
}

pub(crate) fn status_event(
    instrument: InstrumentId,
    source: &str,
    observed_at: UnixNanos,
    permissions: Option<OrderEntryPermissions>,
) -> InstrumentStatus {
    let action = exchange_action(source);
    let trading = match action {
        MarketStatusAction::Trading => Some(true),
        MarketStatusAction::None | MarketStatusAction::Cross => None,
        _ => Some(false),
    };
    InstrumentStatus::new(
        instrument,
        action,
        observed_at,
        observed_at,
        Some(source.into()),
        permissions.map(OrderEntryPermissions::trading_event),
        trading,
        None,
        None,
    )
}

struct SnapshotMember {
    publication: Arc<Mutex<Publication>>,
    observer: Mutex<snapshot::Observer>,
}

impl SnapshotMember {
    fn active(&self) -> bool {
        self.publication
            .lock()
            .is_ok_and(|s| s.state != Readiness::Released)
    }

    fn status_unavailable(&self) -> bool {
        self.observer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .status_unavailable()
    }

    fn status_revision(&self) -> u64 {
        self.observer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .status_revision()
    }

    // REST has no exchange timestamp. A frame accepted while the request
    // was pending makes the ordering ambiguous, even for an unchanged phase.
    fn current_status(&self, revision: u64, event: Option<Observation>) -> Option<Observation> {
        event.filter(|_| self.status_revision() == revision)
    }

    async fn refresh(
        &self,
        client: &TBankClient,
        mapping: &MarketMapping,
        kind: Kind,
        cancel: &CancellationToken,
        sender: &EventSender<DataEvent>,
    ) -> bool {
        if !self.active() {
            return true;
        }
        let revision = (kind == Kind::Status).then(|| self.status_revision());
        let event = Observation::snapshot(client, mapping, kind).await;
        let event = match revision {
            Some(version) => self.current_status(version, event),
            None => event,
        };
        self.publish(mapping.instrument, event, cancel, sender)
    }

    fn publish(
        &self,
        id: InstrumentId,
        event: Option<Observation>,
        cancel: &CancellationToken,
        sender: &EventSender<DataEvent>,
    ) -> bool {
        publish_snapshot(
            || {
                event.and_then(|value| {
                    self.observer
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .apply(id, value)
                })
            },
            &self.publication,
            cancel,
            sender,
        ) || !self.active()
    }
}

// Publish verified rows before waiting on a missing status. A price or
// close without a value is already a complete observation for that UID.
fn publish_snapshot_group<'a>(
    routes: impl Iterator<Item = (&'a SnapshotMember, &'a MarketMapping)>,
    events: Vec<Option<Observation>>,
    kind: Kind,
    cancel: &CancellationToken,
    sender: &EventSender<DataEvent>,
) -> Option<Vec<(&'a SnapshotMember, &'a MarketMapping)>> {
    let mut missing = Vec::new();

    for ((member, mapping), event) in routes.zip(events) {
        if kind == Kind::Status && event.is_none() {
            missing.push((member, mapping));
        } else if !member.publish(mapping.instrument, event, cancel, sender) {
            return None;
        }
    }
    Some(missing)
}

async fn refresh_snapshots(
    client: &TBankClient,
    mappings: &[MarketMapping],
    members: &[SnapshotMember],
    kind: Kind,
    cancel: &CancellationToken,
    sender: &EventSender<DataEvent>,
) -> bool {
    if mappings.len() > 1 {
        let (active, routes): (Vec<_>, Vec<_>) = mappings
            .iter()
            .zip(members)
            .filter(|(_, member)| member.active())
            .map(|(mapping, member)| (mapping.clone(), member))
            .unzip();

        if active.len() > 1 {
            let batch = match kind {
                Kind::Status => {
                    let revisions: Vec<_> = routes
                        .iter()
                        .map(|member| member.status_revision())
                        .collect();
                    client
                        .trading_status_snapshot(&active)
                        .await
                        .map(|statuses| {
                            statuses
                                .into_iter()
                                .zip(&routes)
                                .zip(revisions)
                                .map(|((row, member), revision)| {
                                    let event = row.map(Observation::from);
                                    member.current_status(revision, event)
                                })
                                .collect::<Vec<_>>()
                        })
                }
                Kind::Index => client.last_price_snapshot(&active).await.map(|prices| {
                    prices
                        .into_iter()
                        .map(|price| price.map(Observation::Index))
                        .collect()
                }),
                Kind::Close => client.session_close_snapshot(&active).await.map(|closes| {
                    closes
                        .into_iter()
                        .map(|close| close.map(Observation::Close))
                        .collect()
                }),
            };

            match batch {
                Ok(events) => {
                    let Some(missing) = publish_snapshot_group(
                        routes.into_iter().zip(&active),
                        events,
                        kind,
                        cancel,
                        sender,
                    ) else {
                        return false;
                    };

                    for (member, mapping) in missing {
                        if !member.refresh(client, mapping, kind, cancel, sender).await {
                            return false;
                        }
                    }
                    return true;
                }
                Err(e) => {
                    // Discard an invalid group. Read each UID independently
                    // so one unavailable instrument cannot mask the rest.
                    log::warn!(
                        "T-Bank {kind:?} batch failed, refreshing individual instruments: {e:#}"
                    );
                }
            }
        }
    }

    for (mapping, member) in mappings.iter().zip(members) {
        if !member.refresh(client, mapping, kind, cancel, sender).await {
            return false;
        }
    }
    true
}

// A failed handshake never authorizes a subset of its routes. Open a
// separate stream for the remaining members and require a fresh full ACK.
fn status_retry_routes(members: &[SnapshotMember], kind: Kind) -> Option<Vec<usize>> {
    if kind != Kind::Status || !members.iter().any(SnapshotMember::status_unavailable) {
        return None;
    }
    let routes: Vec<_> = members
        .iter()
        .enumerate()
        .filter(|(_, member)| member.active() && !member.status_unavailable())
        .map(|(index, _)| index)
        .collect();
    (!routes.is_empty()).then_some(routes)
}

fn rejoin_status_group(members: &[SnapshotMember], routes: &[usize], periodic: bool) -> bool {
    routes.len() < members.len()
        && members.iter().enumerate().any(|(index, member)| {
            !routes.contains(&index)
                && member.active()
                && (periodic || !member.status_unavailable())
        })
}

// A disconnected status stream can miss a halt and reopen between two
// identical REST snapshots. Invalidate the affected permissions before
// announcing disconnection or waiting for the next broker observation.
fn interrupt_snapshots(
    members: &[SnapshotMember],
    mappings: &[MarketMapping],
    kind: Kind,
    cancel: &CancellationToken,
    sender: &EventSender<DataEvent>,
) -> bool {
    if kind != Kind::Status {
        return true;
    }
    let at = get_atomic_clock_realtime().get_time_ns();

    for (member, mapping) in members.iter().zip(mappings) {
        let Ok(state) = member.publication.lock() else {
            return false;
        };

        // Only acknowledged members of the interrupted stream lost coverage.
        // A reconnect request fences old frames, but not the loss notification.
        if state.transport.is_none() || state.state == Readiness::Released {
            continue;
        }

        if cancel.is_cancelled() {
            return false;
        }
        let event = member
            .observer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .apply(mapping.instrument, Observation::unavailable(at));

        if let Some(event) = event
            && sender.send(DataEvent::Data(event)).is_err()
        {
            return false;
        }
    }
    true
}

// A replacement stream is fully acknowledged while the previous stream
// is still alive. Keep the existing transport guards and reconnect token
// until there is an actual gap or a change to the requested membership.
#[derive(Default)]
struct SnapshotSessions {
    reconnect: CancellationToken,
    joined: Vec<Session>,
}

impl SnapshotSessions {
    fn attach(&mut self, members: &[SnapshotMember], routes: &[usize]) -> bool {
        for &index in routes {
            if self.reconnect.is_cancelled() {
                return false;
            }
            // Session::join skips already connected and released members.
            if let Some(session) =
                Session::join(&members[index].publication, self.reconnect.clone())
            {
                self.joined.push(session);
            }
        }
        !self.joined.is_empty()
    }
}

async fn run_snapshot(
    client: TBankClient,
    mut mappings: Vec<MarketMapping>,
    kind: Kind,
    sender: EventSender<DataEvent>,
    cancel: CancellationToken,
    publications: Vec<Arc<Mutex<Publication>>>,
) {
    let mut members: Vec<_> = publications
        .into_iter()
        .map(|publication| SnapshotMember {
            publication,
            observer: Mutex::default(),
        })
        .collect();
    let observe = async {
        let retry = Duration::from_secs(30);
        let mut replacement = None;

        loop {
            // Remove released routes only between streams so in-flight frames
            // still resolve against the exact set acknowledged by the broker.
            for index in (0..members.len()).rev() {
                if !members[index].active() {
                    // A pending handshake covered the old membership.
                    if replacement.is_some() {
                        if !interrupt_snapshots(&members, &mappings, kind, &cancel, &sender) {
                            return;
                        }
                        replacement = None;
                    }
                    members.remove(index);
                    mappings.remove(index);
                }
            }

            if members.is_empty() {
                return;
            }
            let (connected, mut sessions) = if let Some((stream, sessions)) = replacement.take() {
                (Ok(stream), sessions)
            } else {
                if !refresh_snapshots(&client, &mappings, &members, kind, &cancel, &sender).await {
                    return;
                }
                // The broker exposes session closes only through GetClosePrices.
                if kind == Kind::Close {
                    tokio::time::sleep(retry).await;
                    continue;
                }
                (
                    client.snapshot_stream(&mappings, kind).await,
                    SnapshotSessions::default(),
                )
            };
            let (mut stream, routes, selected) = match connected {
                Ok(stream) => (
                    stream,
                    (0..members.len()).collect::<Vec<_>>(),
                    Cow::Borrowed(mappings.as_slice()),
                ),
                Err(e) => {
                    log::warn!(
                        "T-Bank {kind:?} subscription failed for {} instruments: {e:#}",
                        mappings.len()
                    );
                    let Some(routes) = status_retry_routes(&members, kind) else {
                        tokio::time::sleep(retry).await;
                        continue;
                    };
                    let selected: Vec<_> = routes.iter().map(|&i| mappings[i].clone()).collect();
                    match client.snapshot_stream(&selected, kind).await {
                        Ok(stream) => (stream, routes, Cow::Owned(selected)),
                        Err(e) => {
                            log::warn!("T-Bank status subscription retry failed: {e:#}");
                            tokio::time::sleep(retry).await;
                            continue;
                        }
                    }
                }
            };

            if !sessions.attach(&members, &routes) {
                if !interrupt_snapshots(&members, &mappings, kind, &cancel, &sender) {
                    return;
                }
                continue;
            }
            let reconnect = sessions.reconnect.clone();
            // Keep reading the acknowledged stream during REST reconciliation.
            // Neither a slow member nor a refresh tick may drop a pending frame.
            let interrupted = {
                let reconcile = async {
                    let mut refresh = tokio::time::interval(retry);
                    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    let mut periodic = false;

                    loop {
                        refresh.tick().await;

                        if !refresh_snapshots(&client, &mappings, &members, kind, &cancel, &sender)
                            .await
                        {
                            return None;
                        }

                        // A UID can recover on gRPC before REST. Keep consuming
                        // the current stream until a full replacement is verified.
                        if rejoin_status_group(&members, &routes, periodic) {
                            if members.iter().any(|member| !member.active()) {
                                // Rebuild the selection without released routes.
                                reconnect.cancel();
                                return None;
                            }

                            match client.snapshot_stream(&mappings, kind).await {
                                Ok(stream) => return Some(stream),
                                Err(e) => {
                                    log::warn!("T-Bank status group still unavailable: {e:#}");
                                }
                            }
                        }
                        periodic = true;
                    }
                };
                let receive = async {
                    loop {
                        let (slot, observation) = match stream.next(&selected).await {
                            Ok(update) => update,
                            Err(e) => break Some(e),
                        };

                        let index = routes[slot];

                        if !members[index].publish(
                            mappings[index].instrument,
                            Some(observation),
                            &cancel,
                            &sender,
                        ) {
                            break None;
                        }
                    }
                };
                tokio::select! {
                    biased;
                    () = reconnect.cancelled() => None,
                    next = reconcile => {
                        if let Some(next) = next {
                            replacement = Some((next, sessions));
                            continue;
                        }
                        None
                    },
                    result = receive => result,
                }
            };

            if let Some(error) = interrupted {
                log::warn!(
                    "T-Bank {kind:?} stream interrupted for {} instruments: {error:#}",
                    selected.len()
                );
            } else if !reconnect.is_cancelled() {
                return;
            }

            if !interrupt_snapshots(&members, &mappings, kind, &cancel, &sender) {
                return;
            }
            drop(stream);
            let requested = reconnect.is_cancelled();
            drop(sessions);

            if requested {
                continue;
            }
            let published =
                refresh_snapshots(&client, &mappings, &members, kind, &cancel, &sender).await;

            if !published {
                return;
            }
            tokio::time::sleep(retry).await;
        }
    };
    tokio::select! {
        biased;
        () = cancel.cancelled() => {},
        () = observe => {},
    }
}

fn publish_snapshot(
    observe: impl FnOnce() -> Option<Data>,
    publication: &Mutex<Publication>,
    cancel: &CancellationToken,
    sender: &EventSender<DataEvent>,
) -> bool {
    let Ok(state) = publication.lock() else {
        return false;
    };

    if state.state == Readiness::Released || cancel.is_cancelled() {
        return false;
    }

    // Discard the old response before it can suppress an equal value on
    // the replacement stream. The worker must stay alive to reconnect.
    if state.reconnect_requested() {
        return true;
    }

    if let Some(event) = observe()
        && sender.send(DataEvent::Data(event)).is_err()
    {
        log::error!("T-Bank snapshot receiver closed");
        return false;
    }
    true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PausePolicy {
    Candles,
    Book,
}

impl PausePolicy {
    fn paused(self, status: &str) -> bool {
        exchange_paused(status)
            || (self == Self::Book && exchange_action(status) == MarketStatusAction::Cross)
    }
}

async fn wait_for_exchange(
    client: &TBankClient,
    mapping: &MarketMapping,
    policy: PausePolicy,
) -> anyhow::Result<bool> {
    let mut paused = false;

    loop {
        let status = client.trading_status(mapping).await?;

        if !policy.paused(&status.source_status) {
            return Ok(paused);
        }

        if policy == PausePolicy::Book
            && let Some(diag) = &client.book_diagnostics
        {
            diag.update(&mapping.instrument.to_string(), |row| {
                row.waiting_for_exchange = true;
            });
        }

        if !paused {
            log::info!(
                "T-Bank exchange paused for {} ({})",
                mapping.instrument,
                status.source_status
            );
            paused = true;
        }
        tokio::time::sleep(Duration::from_secs(30)).await;
    }
}

// A heartbeat proves transport liveness only. Require an independent
// same-depth exchange snapshot before continuing without a new publication.
fn unchanged_book(
    last: Option<&MarketSnapshot>,
    current: &MarketSnapshot,
    consumer: Consumer,
    opened: UnixNanos,
    floor: Option<UnixNanos>,
) -> bool {
    let b = &current.depth;

    if consumer == Consumer::Quote && current.quote.is_none() {
        return false;
    }

    let Some(last) = last else {
        // Some instruments send no initial book until a level changes.
        // Never accept a missed change or regress behind a prior session.
        return b.ts_event <= opened && floor.is_none_or(|at| b.ts_event >= at);
    };
    same_book(last, current)
}

fn same_book(last: &MarketSnapshot, current: &MarketSnapshot) -> bool {
    // BookOrder equality uses only order_id, which is zero for L2 levels.
    let level = |order: &BookOrder| (order.side, order.price, order.size);
    let a = &last.depth;
    let b = &current.depth;
    a.instrument_id == b.instrument_id
        && a.ts_event == b.ts_event
        && a.bids.iter().map(level).eq(b.bids.iter().map(level))
        && a.asks.iter().map(level).eq(b.asks.iter().map(level))
}

async fn run(
    client: TBankClient,
    mapping: MarketMapping,
    consumer: Consumer,
    depth: usize,
    sender: EventSender<DataEvent>,
    cancel: CancellationToken,
    publication: Arc<Mutex<Publication>>,
) {
    let mut initial = if consumer == Consumer::Quote {
        client.initial_quote_max_age_ns
    } else {
        None
    };
    let mut last = None;

    let diagnostics = client
        .book_diagnostics
        .as_ref()
        .filter(|_| consumer == Consumer::Depth);
    let key = mapping.instrument.to_string();

    'session: loop {
        if let Some(diag) = diagnostics {
            diag.opening(&key);
        }
        let mut regression = None;
        let session = tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            result = client.book_stream(mapping.clone(), depth) => result,
        };

        match session {
            Ok(mut stream) => {
                if let Some(diag) = diagnostics {
                    stream.monitor(diag.clone(), key.clone());
                }
                let Some(transport) = Session::open(&publication) else {
                    return;
                };

                let opened = get_atomic_clock_realtime().get_time_ns();
                let Ok(floor) = publication.lock().map(|state| state.last_event) else {
                    return;
                };
                // Idle verification is local to this RPC and never publishes a price.
                let mut idle: Option<MarketSnapshot> = None;

                loop {
                    let snapshot = tokio::select! {
                        biased;
                        () = cancel.cancelled() => return,
                        () = transport.reconnect.cancelled() => break,
                        result = initial_quote::read_window(
                            &mut stream,
                            &client,
                            &mapping,
                            opened,
                            initial.take(),
                            |image| publish(image, &mut last, consumer, &sender, &publication, &cancel),
                        ) => result,
                    };

                    let gap = match snapshot {
                        Ok(Some(snapshot)) => {
                            if idle
                                .take()
                                .is_some_and(|book| snapshot.depth.ts_event < book.depth.ts_event)
                            {
                                log::warn!(
                                    "T-Bank book regressed behind idle observation for {}",
                                    mapping.instrument
                                );
                                break;
                            }

                            if let Err(e) = publish(
                                snapshot,
                                &mut last,
                                consumer,
                                &sender,
                                &publication,
                                &cancel,
                            ) {
                                log::warn!(
                                    "T-Bank {consumer:?} snapshot publication stopped for {}: {e:#}",
                                    mapping.instrument
                                );
                                break;
                            }
                            continue;
                        }
                        Ok(None) => {
                            let check = tokio::select! {
                                biased;
                                () = cancel.cancelled() => return,
                                () = transport.reconnect.cancelled() => break,
                                // Compare only. A matching image never renews or publishes a price.
                                result = client.current_book_image(&mapping, depth) => result,
                            };

                            match check {
                                Ok(current)
                                    if unchanged_book(
                                        last.as_ref().or(idle.as_ref()),
                                        &current,
                                        consumer,
                                        opened,
                                        floor,
                                    ) =>
                                {
                                    if last.is_none() {
                                        idle = Some(current);
                                    }
                                    log::debug!(
                                        "T-Bank confirmed unchanged book for {}",
                                        mapping.instrument
                                    );
                                    continue;
                                }
                                Ok(_) => {
                                    if let Some(diag) = diagnostics {
                                        diag.update(&key, |row| {
                                            row.last_error = Some("idle_book_differs_from_rest");
                                        });
                                    }
                                    anyhow::anyhow!(
                                        "T-Bank idle book differs from REST for {}",
                                        mapping.instrument
                                    )
                                }
                                Err(e) => {
                                    if let Some(diag) = diagnostics {
                                        diag.update(&key, |row| {
                                            row.last_error = Some("idle_check_failed");
                                        });
                                    }
                                    e.context("T-Bank idle book verification failed")
                                }
                            }
                        }
                        // Do not publish auction crosses or spend the retry budget
                        // while the broker confirms a non-continuous session.
                        Err(e) if e.is::<SnapshotTimeout>() || e.is::<CrossedBook>() => e,
                        Err(e) => {
                            regression = e.downcast_ref::<RegressedBook>().map(|gap| gap.0);
                            log::warn!(
                                "T-Bank {consumer:?} subscription gap for {}: {e:#}",
                                mapping.instrument
                            );
                            break;
                        }
                    };

                    if let Some(diag) = diagnostics {
                        diag.update(&key, |row| row.acknowledged = false);
                    }
                    drop(stream);
                    drop(transport);
                    {
                        let Ok(mut state) = publication.lock() else {
                            return;
                        };

                        if !state.await_snapshot() {
                            return;
                        }
                    }
                    let result = tokio::select! {
                        biased;
                        () = cancel.cancelled() => return,
                        result = wait_for_exchange(&client, &mapping, PausePolicy::Book) => result,
                    };

                    match result {
                        Ok(true) => continue 'session,
                        Ok(false) => log::warn!("T-Bank subscription gap: {gap:#}"),
                        Err(status_error) => {
                            log::warn!(
                                "T-Bank subscription gap: {gap:#}, status failed: {status_error:#}"
                            );
                        }
                    }
                    break;
                }
            }
            Err(e) => {
                if let Some(diag) = diagnostics {
                    diag.update(&key, |row| row.last_error = Some("connection_failed"));
                }
                log::warn!("T-Bank subscription connection failed: {e:#}");
            }
        }
        let delay = {
            let Ok(mut state) = publication.lock() else {
                return;
            };

            if state.state == Readiness::Released {
                return;
            }
            let Some(delay) = state.book_gap(regression, &client.book_retry_pacer) else {
                log::error!("T-Bank subscription exhausted bounded reconnect attempts");
                return;
            };
            delay
        };

        if delay.is_zero() {
            log::info!(
                "T-Bank {consumer:?} immediate resubscription for {}",
                mapping.instrument
            );
            continue;
        }
        tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(delay) => {},
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_common::cache::TradingStatusGap;
    use nautilus_model::{data::OrderBookDepth, enums::RecordFlag};

    use super::*;

    #[rstest::rstest]
    fn native_socket_reconnect_targets_only_the_live_generation() {
        use nautilus_common::{
            live::set_system_event_sender,
            messages::{SystemEvent, system::SocketState as State},
        };
        use nautilus_live::{SocketReconnectRegistry, SocketReconnectRequestOutcome as Outcome};

        // The runner sender is scoped to one thread for its entire lifetime.
        std::thread::spawn(|| {
            let client = ClientId::from("TBANK");
            let registry = SocketReconnectRegistry::default();
            let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
            set_system_event_sender(sender);
            let streams = registry.scope(|| Subscriptions::new(client));
            let quotes = endpoint("quotes", "SBER-TQBR.MOEX");
            let trades = endpoint("trades", "SBER-TQBR.MOEX");
            let (control, publication) = streams.publication(quotes.clone(), true);
            let (_trades, other) = streams.publication(trades.clone(), false);
            let handle = registry.handle(client, quotes.as_str().into()).unwrap();
            assert_eq!(handle.request_reconnect(), Outcome::AlreadyReconnecting);
            assert!(events.try_recv().is_err());

            let first = Session::open(&publication).unwrap();
            let peer = Session::open(&other).unwrap();
            assert!(Session::open(&publication).is_none());
            assert_eq!(handle.request_reconnect(), Outcome::Accepted);
            assert_eq!(handle.request_reconnect(), Outcome::AlreadyReconnecting);
            assert!(first.reconnect.is_cancelled());
            assert!(!peer.reconnect.is_cancelled());
            let trade = registry.handle(client, trades.as_str().into()).unwrap();
            assert_eq!(trade.request_reconnect(), Outcome::Unsupported);
            drop(first);
            assert_eq!(handle.request_reconnect(), Outcome::AlreadyReconnecting);
            let second = Session::open(&publication).unwrap();
            assert!(!second.reconnect.is_cancelled());
            publication.lock().unwrap().state = Readiness::Released;
            control.deregister();
            drop(second);
            assert!(registry.handle(client, quotes.as_str().into()).is_none());
            assert!(Session::open(&publication).is_none());
            let (_replacement, fresh) = streams.publication(quotes.clone(), true);
            let current = Session::open(&fresh).unwrap();
            assert_eq!(handle.request_reconnect(), Outcome::Closed);
            assert!(!current.reconnect.is_cancelled());

            for (endpoint, state) in [
                (&quotes, State::Connected),
                (&trades, State::Connected),
                (&quotes, State::Disconnected),
                (&quotes, State::Connected),
                (&quotes, State::Connected),
            ] {
                let SystemEvent::SocketState(event) = events.try_recv().unwrap();
                assert_eq!(event.client_id, client);
                assert_eq!(event.endpoint.as_str(), endpoint);
                assert_eq!(event.state, state);
            }
            assert!(events.try_recv().is_err());
        })
        .join()
        .unwrap();
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn trade_batch_counts_one_task_and_stops_only_after_last_release() {
        let mut streams = Subscriptions::new(ClientId::from("TBANK"));
        let cancel = streams.tasks.cancellation_token();
        let task = streams
            .tasks
            .spawn_named("trade", cancel.clone().cancelled_owned())
            .unwrap();
        let ids: Vec<_> = (0..MAX_STREAMS)
            .map(|i| InstrumentId::from(format!("S{i}.MOEX").as_str()))
            .collect();

        for &id in &ids {
            let (control, publication) = streams.publication(endpoint("trades", id), false);
            streams.feeds.insert(
                Feed::Trades(id),
                OwnedStream {
                    depth: 0,
                    cancel: cancel.clone(),
                    publication,
                    task: task.clone(),
                    control,
                },
            );
        }
        streams.ensure_capacity().unwrap();
        let held = Arc::clone(&streams.feeds[&Feed::Trades(ids[0])].publication);
        streams.unsubscribe_trades(ids[0]);
        assert!(!cancel.is_cancelled());
        assert!(Session::open(&held).is_none());
        assert!(streams.healthy());

        for &id in &ids[1..] {
            streams.unsubscribe_trades(id);
        }
        assert!(cancel.is_cancelled());
        streams.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn session_close_group_owns_one_poll_until_last_release() {
        let mut streams = Subscriptions::new(ClientId::from("TBANK"));
        let mappings = (0..2)
            .map(|i| MarketMapping {
                instrument: InstrumentId::from(format!("S{i}.MOEX").as_str()),
                uid: format!("uid-{i}"),
                price_precision: 2,
                size_precision: 0,
                lot_size: 10,
            })
            .collect::<Vec<_>>();
        assert!(streams.can_group_snapshots(&mappings, Kind::Close));
        let mut duplicate = mappings.clone();
        duplicate[1].uid.clone_from(&mappings[0].uid);
        assert!(!streams.can_group_snapshots(&duplicate, Kind::Close));

        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let client = TBankClient::new(
            crate::tbank::Environment::Sandbox,
            "test-token".to_owned().into(),
            5,
        )
        .unwrap();
        streams
            .subscribe_snapshot_group(client, mappings.clone(), Kind::Close, EventSender::new(tx))
            .unwrap();
        assert!(!streams.can_group_snapshots(&mappings, Kind::Close));
        let cancel = streams.snapshots[&(mappings[0].instrument, Kind::Close)]
            .cancel
            .clone();
        streams.unsubscribe_snapshot(mappings[0].instrument, Kind::Close);
        assert!(!cancel.is_cancelled());
        streams.unsubscribe_snapshot(mappings[1].instrument, Kind::Close);
        assert!(cancel.is_cancelled());
        assert!(streams.snapshots.is_empty());
    }

    #[rstest::rstest]
    fn in_flight_status_reads_cannot_reopen_a_paused_instrument() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let cancel = CancellationToken::new();
        let member = SnapshotMember {
            publication: Arc::new(Mutex::new(Publication::new(SocketStateSink::new(|_| {})))),
            observer: Mutex::default(),
        };
        let mapping = MarketMapping {
            instrument: InstrumentId::from("SBER-TQBR.MOEX"),
            uid: "uid".into(),
            lot_size: 10,
            price_precision: 2,
            size_precision: 0,
        };
        let pause = |at: u64| {
            Some(Observation::Status(
                "SECURITY_TRADING_STATUS_BREAK_IN_TRADING".into(),
                at.into(),
                15.into(),
                None,
            ))
        };
        let open = || {
            Some(Observation::Status(
                "SECURITY_TRADING_STATUS_NORMAL_TRADING".into(),
                20.into(),
                20.into(),
                None,
            ))
        };
        let group = member.status_revision();
        assert!(member.publish(mapping.instrument, pause(10), &cancel, &sender));
        let DataEvent::Data(Data::InstrumentStatus(status)) =
            rx.try_recv().unwrap().dispatch(std::convert::identity)
        else {
            panic!("expected instrument status");
        };
        assert_eq!(status.is_trading, Some(false));
        let retry = publish_snapshot_group(
            std::iter::once((&member, &mapping)),
            vec![member.current_status(group, open())],
            Kind::Status,
            &cancel,
            &sender,
        )
        .unwrap();
        assert_eq!(retry.len(), 1);
        let single = member.status_revision();
        assert!(member.publish(mapping.instrument, pause(12), &cancel, &sender));
        assert!(member.publish(
            mapping.instrument,
            member.current_status(single, open()),
            &cancel,
            &sender
        ));
        assert!(rx.try_recv().is_err());

        // A regressing frame cannot invalidate a later uncontested refresh.
        let fresh = member.status_revision();
        assert!(member.publish(mapping.instrument, pause(11), &cancel, &sender));
        assert!(member.publish(
            mapping.instrument,
            member.current_status(fresh, open()),
            &cancel,
            &sender
        ));
        let DataEvent::Data(Data::InstrumentStatus(status)) =
            rx.try_recv().unwrap().dispatch(std::convert::identity)
        else {
            panic!("expected instrument status");
        };
        assert_eq!(status.is_trading, Some(true));
        assert!(rx.try_recv().is_err());
    }

    #[rstest::rstest]
    fn status_group_publishes_verified_members_before_recovering_only_omissions() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let cancel = CancellationToken::new();
        let mappings = (0..4)
            .map(|i| MarketMapping {
                instrument: InstrumentId::from(format!("D{i}-DFA.TBANK_DFA").as_str()),
                uid: format!("uid-{i}"),
                lot_size: 1,
                price_precision: 2,
                size_precision: 0,
            })
            .collect::<Vec<_>>();
        let members = mappings
            .iter()
            .map(|_| SnapshotMember {
                publication: Arc::new(Mutex::new(Publication::new(SocketStateSink::new(|_| {})))),
                observer: Mutex::default(),
            })
            .collect::<Vec<_>>();
        let open = |at: u64| {
            Some(Observation::Status(
                "SECURITY_TRADING_STATUS_NORMAL_TRADING".into(),
                at.into(),
                at.into(),
                None,
            ))
        };
        let refresh = |at| {
            publish_snapshot_group(
                members.iter().zip(&mappings),
                vec![None, open(at), None, open(at)],
                Kind::Status,
                &cancel,
                &sender,
            )
            .unwrap()
        };
        let missing = refresh(10);
        assert_eq!(missing.len(), 2);
        assert_eq!(missing[0].1.instrument, mappings[0].instrument);
        assert_eq!(missing[1].1.instrument, mappings[2].instrument);

        for index in [1, 3] {
            let DataEvent::Data(Data::InstrumentStatus(status)) =
                rx.try_recv().unwrap().dispatch(std::convert::identity)
            else {
                panic!("expected instrument status");
            };
            assert_eq!(status.instrument_id, mappings[index].instrument);
            assert_eq!(status.ts_init, UnixNanos::from(10));
            assert_eq!(status.is_trading, Some(true));
        }
        assert!(rx.try_recv().is_err());
        let (member, mapping) = missing[0];
        assert!(member.publish(
            mapping.instrument,
            Some(Observation::Status(
                "STATUS_UNAVAILABLE".into(),
                11.into(),
                11.into(),
                None,
            )),
            &cancel,
            &sender
        ));
        let DataEvent::Data(Data::InstrumentStatus(unavailable)) =
            rx.try_recv().unwrap().dispatch(std::convert::identity)
        else {
            panic!("expected unavailable status");
        };
        assert_eq!(unavailable.instrument_id, mapping.instrument);
        assert_eq!(unavailable.is_trading, None);
        let routes = status_retry_routes(&members, Kind::Status).unwrap();
        assert_eq!(routes, [1, 2, 3]);
        assert!(!rejoin_status_group(&members, &routes, false));
        assert!(rejoin_status_group(&members, &routes, true));
        assert!(status_retry_routes(&members, Kind::Index).is_none());
        assert_eq!(refresh(20).len(), 2);
        assert!(member.publish(mapping.instrument, open(9), &cancel, &sender));
        assert!(rx.try_recv().is_err());
        assert!(member.publish(mapping.instrument, open(21), &cancel, &sender));
        assert!(rx.try_recv().is_ok());
        assert!(rejoin_status_group(&members, &routes, false));
        assert!(status_retry_routes(&members, Kind::Status).is_none());
        member.publication.lock().unwrap().state = Readiness::Released;
        assert!(!rejoin_status_group(&members, &routes, false));
        assert!(!rejoin_status_group(&members, &routes, true));

        for kind in [Kind::Index, Kind::Close] {
            let retries = publish_snapshot_group(
                members.iter().zip(&mappings),
                vec![None, None, None, None],
                kind,
                &cancel,
                &sender,
            )
            .unwrap();
            assert!(retries.is_empty());
        }
        assert!(rx.try_recv().is_err());
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    fn interrupted_status_stream_requires_reconfirmation_only_for_joined_members(
        #[case] requested: bool,
    ) {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let cancel = CancellationToken::new();
        let mappings = [0, 1, 2].map(|i| MarketMapping {
            instrument: InstrumentId::from(format!("S{i}-TQBR.MOEX").as_str()),
            uid: format!("uid-{i}"),
            lot_size: 10,
            price_precision: 2,
            size_precision: 0,
        });
        let members = mappings.each_ref().map(|_| SnapshotMember {
            publication: Arc::new(Mutex::new(Publication::new(SocketStateSink::new(|_| {})))),
            observer: Mutex::default(),
        });
        let mut sessions = SnapshotSessions::default();
        assert!(sessions.attach(&members, &[0, 2]));
        members[2].publication.lock().unwrap().state = Readiness::Released;
        let id = mappings[0].instrument;
        let open = |at| {
            Some(Observation::Status(
                "SECURITY_TRADING_STATUS_NORMAL_TRADING".into(),
                at,
                at,
                None,
            ))
        };
        assert!(members[0].publish(id, open(1.into()), &cancel, &sender));
        assert!(rx.try_recv().is_ok());
        let revision = members[0].status_revision();

        if requested {
            sessions.reconnect.cancel();
        }
        let interrupt = |kind| interrupt_snapshots(&members, &mappings, kind, &cancel, &sender);
        assert!(interrupt(Kind::Index));
        assert!(rx.try_recv().is_err());
        assert!(interrupt(Kind::Status));
        let DataEvent::Data(Data::InstrumentStatus(loss)) =
            rx.try_recv().unwrap().dispatch(std::convert::identity)
        else {
            panic!("expected loss of status");
        };
        assert_eq!(loss.instrument_id, id);
        assert_eq!(loss.reason.unwrap().as_str(), "STATUS_UNAVAILABLE");
        assert_eq!(loss.ts_init, loss.ts_event);
        let mut gap = TradingStatusGap::default();
        gap.observe(&loss);
        assert!(gap.is_pending());
        assert!(
            members[0]
                .current_status(revision, open(loss.ts_event))
                .is_none()
        );
        assert!(interrupt(Kind::Status));
        assert!(rx.try_recv().is_err());
        drop(sessions);
        assert!(members[0].publish(id, open(1.into()), &cancel, &sender));
        assert!(rx.try_recv().is_err());
        let now = get_atomic_clock_realtime().get_time_ns();
        assert!(members[0].publish(id, open(now), &cancel, &sender));
        let DataEvent::Data(Data::InstrumentStatus(recovered)) =
            rx.try_recv().unwrap().dispatch(std::convert::identity)
        else {
            panic!("expected confirmed trading");
        };
        gap.observe(&recovered);
        assert!(!gap.is_pending());
        assert_eq!(recovered.ts_event, now);
        let mut replacement = SnapshotSessions::default();
        assert!(replacement.attach(&members, &[0]));
        cancel.cancel();
        assert!(!interrupt(Kind::Status));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn status_batch_shares_reconnect_and_fences_only_released_members() {
        let mut streams = Subscriptions::new(ClientId::from("TBANK"));
        let cancel = streams.tasks.cancellation_token();
        let task = streams
            .tasks
            .spawn_named("status", cancel.clone().cancelled_owned())
            .unwrap();
        let reconnect = CancellationToken::new();
        let mut sessions = Vec::new();
        let mut members = Vec::new();

        for index in 0..MAX_STREAMS {
            let id = InstrumentId::from(format!("S{index}.MOEX").as_str());
            let (control, publication) = streams.publication(endpoint("status", id), true);
            sessions.push(Session::join(&publication, reconnect.clone()).unwrap());
            members.push((
                id,
                SnapshotMember {
                    publication: Arc::clone(&publication),
                    observer: Mutex::default(),
                },
            ));
            streams.snapshots.insert(
                (id, Kind::Status),
                OwnedStream {
                    depth: 0,
                    cancel: cancel.clone(),
                    publication,
                    task: task.clone(),
                    control,
                },
            );
        }
        streams.ensure_capacity().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let publish = |i: usize, at: u64| {
            let (id, member) = &members[i];
            assert!(member.publish(
                *id,
                Some(Observation::Status(
                    "SECURITY_TRADING_STATUS_NORMAL_TRADING".into(),
                    at.into(),
                    20.into(),
                    None,
                )),
                &cancel,
                &sender
            ));
        };
        streams.unsubscribe_snapshot(members[0].0, Kind::Status);
        assert!(!cancel.is_cancelled());
        publish(0, 12);
        assert!(rx.try_recv().is_err());
        publish(1, 11);
        assert!(rx.try_recv().is_ok());
        assert_eq!(
            members[1].1.publication.lock().unwrap().request_reconnect(),
            SocketReconnectRequestOutcome::Accepted
        );
        publish(2, 10);
        assert!(rx.try_recv().is_err());
        drop(sessions);
        let _replacement = Session::open(&members[2].1.publication).unwrap();
        publish(2, 10);
        assert!(rx.try_recv().is_ok());

        for (id, _) in &members[1..] {
            streams.unsubscribe_snapshot(*id, Kind::Status);
        }
        assert!(cancel.is_cancelled());
        streams.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn terminal_book_failure_invalidates_health_until_release() {
        let mut streams = Subscriptions::new(ClientId::from("TBANK"));
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let (control, publication) = streams.publication(endpoint("quotes", id), true);
        let cancel = streams.tasks.cancellation_token();
        let task = streams
            .tasks
            .spawn_named("book", cancel.clone().cancelled_owned())
            .unwrap();
        streams.streams.insert(
            (id, Consumer::Quote),
            OwnedStream {
                depth: 1,
                cancel,
                publication: Arc::clone(&publication),
                task,
                control,
            },
        );

        for _ in 0..MAX_RECONNECTS {
            assert!(publication.lock().unwrap().gap().is_some());
            assert!(streams.healthy());
        }
        assert!(publication.lock().unwrap().gap().is_none());
        assert!(!streams.healthy());
        assert!(Session::open(&publication).is_none());
        assert_eq!(
            publication.lock().unwrap().request_reconnect(),
            SocketReconnectRequestOutcome::Closed
        );
        streams.unsubscribe(id, Consumer::Quote);
        assert!(streams.healthy());
        streams.disconnect().await.unwrap();
    }

    #[rstest::rstest]
    fn endpoint_labels_are_stable_bounded_and_distinguish_instruments() {
        assert_eq!(
            endpoint("status", "SBER-TQBR.MOEX"),
            "tbank-status-SBER-TQBR.MOEX"
        );
        let escaped = endpoint("quotes", "symbol/with/slash.MOEX");
        crate::common::segment(&escaped).unwrap();
        assert_eq!(escaped, endpoint("quotes", "symbol/with/slash.MOEX"));
        assert_ne!(escaped, endpoint("quotes", "symbol-with-slash.MOEX"));
        crate::common::segment(&endpoint("bars", "Z".repeat(150))).unwrap();
    }

    #[rstest::rstest]
    fn candle_break_preserves_reconnect_budget_and_requires_overlap() {
        let mut state = CandleReconnect::default();
        assert!(!state.needs_overlap);
        assert_eq!(state.delay(true), Some(Duration::ZERO));
        assert!(state.needs_overlap);
        assert_eq!(state.attempts, 0);

        for attempt in 1..=MAX_RECONNECTS {
            assert_eq!(state.delay(false), Some(Duration::from_secs(1 << attempt)));
            assert_eq!(state.delay(true), Some(Duration::ZERO));
            assert_eq!(state.attempts, attempt);
        }
        assert_eq!(state.delay(false), None);
    }

    #[rstest::rstest]
    fn only_confirmed_exchange_breaks_and_dealer_sessions_pause_snapshot_retries() {
        for status in [
            "DEALER_NORMAL_TRADING",
            "DEALER_BREAK_IN_TRADING",
            "DEALER_NOT_AVAILABLE_FOR_TRADING",
            "BREAK_IN_TRADING",
            "NOT_AVAILABLE_FOR_TRADING",
            "SESSION_CLOSE",
        ] {
            assert!(exchange_paused(&format!(
                "SECURITY_TRADING_STATUS_{status}"
            )));
        }

        for status in ["NORMAL_TRADING", "OPENING_PERIOD", "UNSPECIFIED", "UNKNOWN"] {
            assert!(!exchange_paused(&format!(
                "SECURITY_TRADING_STATUS_{status}"
            )));
        }
    }

    #[rstest::rstest]
    #[case("NORMAL_TRADING", MarketStatusAction::Trading, Some(true))]
    #[case(
        "DEALER_NORMAL_TRADING",
        MarketStatusAction::NotAvailableForTrading,
        Some(false)
    )]
    #[case("BREAK_IN_TRADING", MarketStatusAction::Pause, Some(false))]
    #[case("OPENING_AUCTION_PERIOD", MarketStatusAction::Cross, None)]
    #[case("UNSPECIFIED", MarketStatusAction::None, None)]
    fn exchange_status_preserves_source_and_observation_time(
        #[case] source: &str,
        #[case] action: MarketStatusAction,
        #[case] trading: Option<bool>,
    ) {
        let instrument = InstrumentId::from("SBER-TQBR.MOEX");
        let source = format!("SECURITY_TRADING_STATUS_{source}");
        let at = UnixNanos::from(42_u64);
        let event = status_event(instrument, &source, at, None);
        assert_eq!(event.instrument_id, instrument);
        assert_eq!(event.reason.unwrap().as_str(), source);
        assert_eq!(event.ts_event, at);
        assert_eq!(event.ts_init, at);
        assert_eq!(event.action, action);
        assert_eq!(event.is_trading, trading);
    }

    #[rstest::rstest]
    #[case(Kind::Status)]
    #[case(Kind::Index)]
    #[case(Kind::Close)]
    fn reconnect_discards_old_response_without_suppressing_replacement(#[case] kind: Kind) {
        use nautilus_model::{data::InstrumentClose, enums::InstrumentCloseType, types::Price};

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let publication = Arc::new(Mutex::new(Publication::new(SocketStateSink::new(|_| {}))));
        let cancel = CancellationToken::new();
        let instrument = InstrumentId::from("SBER-TQBR.MOEX");
        let mut observer = snapshot::Observer::default();
        let mut send = |at: u64| {
            let frame = match kind {
                Kind::Close => Observation::Close(InstrumentClose::new(
                    instrument,
                    Price::from("100.01"),
                    InstrumentCloseType::EndOfSession,
                    at.into(),
                    15.into(),
                )),
                Kind::Status => Observation::Status(
                    "SECURITY_TRADING_STATUS_NORMAL_TRADING".to_owned(),
                    at.into(),
                    15.into(),
                    None,
                ),
                Kind::Index => Observation::Index(crate::market::MarketLastPrice {
                    instrument,
                    price: Price::from("100.01"),
                    ts_event: at.into(),
                    ts_init: 15.into(),
                }),
            };
            assert!(publish_snapshot(
                || observer.apply(instrument, frame),
                &publication,
                &cancel,
                &sender
            ));
        };
        let old = Session::open(&publication).unwrap();
        assert_eq!(
            publication.lock().unwrap().request_reconnect(),
            SocketReconnectRequestOutcome::Accepted
        );
        send(12);
        assert!(rx.try_recv().is_err());
        drop(old);
        let _current = Session::open(&publication).unwrap();
        send(11);
        rx.try_recv().unwrap();
        send(11);
        assert!(rx.try_recv().is_err());
    }

    #[rstest::rstest]
    fn reconnect_discards_entire_candle_repair_and_keeps_last_published_close() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let publication = Arc::new(Mutex::new(Publication::new(SocketStateSink::new(|_| {}))));
        let bar = |ts: u64| Bar {
            ts_event: ts.into(),
            ts_init: ts.into(),
            ..Bar::default()
        };
        let old = Session::open(&publication).unwrap();
        let send = |bars, at| {
            publication
                .lock()
                .unwrap()
                .publish_feed(bars, Data::Bar(bar(at)), &sender)
                .unwrap()
        };
        assert!(send(vec![], 10));
        rx.try_recv().unwrap();
        assert_eq!(
            publication.lock().unwrap().request_reconnect(),
            SocketReconnectRequestOutcome::Accepted
        );
        assert!(!send(vec![bar(11), bar(12)], 13));
        assert_eq!(publication.lock().unwrap().last_event, Some(10.into()));
        assert!(rx.try_recv().is_err());
        drop(old);
        let _current = Session::open(&publication).unwrap();
        assert!(send(vec![bar(11), bar(12)], 13));

        for at in 11_u64..=13 {
            let DataEvent::Data(Data::Bar(item)) =
                rx.try_recv().unwrap().dispatch(std::convert::identity)
            else {
                panic!("expected candle");
            };
            assert_eq!(item.ts_event, UnixNanos::from(at));
        }
        assert_eq!(publication.lock().unwrap().last_event, Some(13.into()));
        assert!(rx.try_recv().is_err());
    }

    #[rstest::rstest]
    fn candle_repair_becomes_available_only_after_full_reconciliation() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let mut publication = Publication::new(SocketStateSink::new(|_| {}));
        let bar = |close: u64, received: u64| Bar {
            ts_event: close.into(),
            ts_init: received.into(),
            ..Bar::default()
        };
        let pending = Data::Bar(bar(13, 30));
        assert!(
            publication
                .publish_feed(vec![bar(11, 20), bar(12, 25)], pending.clone(), &sender)
                .unwrap()
        );

        for close in 11..=13 {
            let DataEvent::Data(Data::Bar(item)) =
                rx.try_recv().unwrap().dispatch(std::convert::identity)
            else {
                panic!("expected candle");
            };
            assert_eq!(item, bar(close, 30));
            assert_eq!(item.ts_init, UnixNanos::from(30_u64));
        }
        assert!(rx.try_recv().is_err());

        let mut publication = Publication::new(SocketStateSink::new(|_| {}));

        for invalid in [
            vec![bar(11, 20), bar(12, 31)],
            vec![bar(11, 20), bar(11, 21)],
            vec![bar(11, 20), bar(13, 22)],
            vec![bar(11, 20), bar(12, 11)],
        ] {
            assert!(
                publication
                    .publish_feed(invalid, pending.clone(), &sender)
                    .is_err()
            );
            assert!(rx.try_recv().is_err());
            assert!(publication.last_event.is_none());
        }
    }

    #[rstest::rstest]
    fn released_or_cancelled_status_observer_cannot_publish() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let cancel = CancellationToken::new();
        let publication = Mutex::new(Publication::new(SocketStateSink::new(|_| {})));
        let event = status_event(
            InstrumentId::from("SBER-TQBR.MOEX"),
            "SECURITY_TRADING_STATUS_NORMAL_TRADING",
            UnixNanos::from(1_u64),
            None,
        );
        assert!(publish_snapshot(
            || Some(Data::InstrumentStatus(event)),
            &publication,
            &cancel,
            &sender
        ));
        assert!(rx.try_recv().is_ok());
        publication.lock().unwrap().state = Readiness::Released;
        assert!(!publish_snapshot(
            || Some(Data::InstrumentStatus(event)),
            &publication,
            &cancel,
            &sender
        ));
        cancel.cancel();
        let fresh = Mutex::new(Publication::new(SocketStateSink::new(|_| {})));
        assert!(!publish_snapshot(
            || Some(Data::InstrumentStatus(event)),
            &fresh,
            &cancel,
            &sender
        ));
        assert!(rx.try_recv().is_err());
    }

    fn snapshot(at: u64) -> MarketSnapshot {
        MarketSnapshot {
            depth: OrderBookDepth::new_checked(
                "SBER.MOEX".parse().unwrap(),
                Vec::<BookOrder>::new(),
                Vec::<BookOrder>::new(),
                Vec::<u32>::new(),
                Vec::<u32>::new(),
                RecordFlag::F_SNAPSHOT as u8 | RecordFlag::F_LAST as u8,
                0,
                at.into(),
                at.into(),
            )
            .unwrap(),
            quote: None,
        }
    }

    #[rstest::rstest]
    fn delta_stream_replaces_every_level_and_clears_an_empty_book() {
        use nautilus_model::{
            enums::{BookAction, BookType, OrderSide},
            orderbook::OrderBook,
            types::{Price, Quantity},
        };

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let cancel = CancellationToken::new();
        let publication = Mutex::new(Publication::new(SocketStateSink::new(|_| {})));
        let mapping = MarketMapping {
            instrument: InstrumentId::from("SBER-TQBR.MOEX"),
            uid: "verified-uid".into(),
            price_precision: 2,
            size_precision: 0,
            lot_size: 10,
        };
        let order =
            |side, price: &str| BookOrder::new(side, Price::from(price), Quantity::from(30), 0);
        let mut book = OrderBook::new(mapping.instrument, BookType::L2_MBP);

        let mut last = None;

        for (at, bids, asks) in [
            (
                10_u64,
                vec![
                    order(OrderSide::Buy, "99.00"),
                    order(OrderSide::Buy, "98.00"),
                ],
                vec![order(OrderSide::Sell, "100.00")],
            ),
            (11, vec![], vec![order(OrderSide::Sell, "101.00")]),
            (12, vec![order(OrderSide::Buy, "98.00")], vec![]),
            (13, vec![], vec![]),
        ] {
            let count = bids.len() + asks.len();
            let snapshot = crate::market::native_snapshot(
                &mapping,
                bids,
                asks,
                10,
                at.into(),
                (at + 3).into(),
            )
            .unwrap();
            let mut expected = OrderBook::new(mapping.instrument, BookType::L2_MBP);
            expected.apply_depth(&snapshot.depth).unwrap();
            publish(
                snapshot,
                &mut last,
                Consumer::Deltas,
                &sender,
                &publication,
                &cancel,
            )
            .unwrap();
            let DataEvent::Data(Data::BookDeltas(batch)) =
                rx.try_recv().unwrap().dispatch(std::convert::identity)
            else {
                panic!("expected a snapshot batch");
            };
            assert_eq!(batch.instrument_id, mapping.instrument);
            assert_eq!(batch.deltas.len(), count + 1);
            for (index, delta) in batch.deltas.iter().enumerate() {
                assert_eq!(
                    delta.action,
                    if index == 0 {
                        BookAction::Clear
                    } else {
                        BookAction::Add
                    }
                );
                assert_eq!(delta.sequence, 0);
                assert_eq!(delta.ts_event, UnixNanos::from(at));
                assert_eq!(delta.ts_init, UnixNanos::from(at + 3));
                assert_ne!(delta.flags & RecordFlag::F_SNAPSHOT as u8, 0);
                assert_eq!(delta.flags & RecordFlag::F_LAST as u8 != 0, index == count);
            }
            book.apply_deltas(&batch).unwrap();
            assert_eq!(book.bids_as_map(None), expected.bids_as_map(None));
            assert_eq!(book.asks_as_map(None), expected.asks_as_map(None));
            assert_eq!(publication.lock().unwrap().state, Readiness::Ready);
            assert!(rx.try_recv().is_err());
        }

        assert!(
            publish(
                snapshot(12),
                &mut last,
                Consumer::Deltas,
                &sender,
                &publication,
                &cancel
            )
            .is_err()
        );
        cancel.cancel();
        publish(
            snapshot(14),
            &mut last,
            Consumer::Deltas,
            &sender,
            &publication,
            &cancel,
        )
        .unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[rstest::rstest]
    #[case(Consumer::Quote)]
    #[case(Consumer::Deltas)]
    #[case(Consumer::Depth)]
    fn reconnect_fences_old_frames_and_replays_only_l2_resets(#[case] consumer: Consumer) {
        use nautilus_model::{
            enums::OrderSide,
            types::{Price, Quantity},
        };

        let mapping = MarketMapping {
            instrument: InstrumentId::from("SBER-TQBR.MOEX"),
            uid: "verified-uid".into(),
            price_precision: 2,
            size_precision: 0,
            lot_size: 10,
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let cancel = CancellationToken::new();
        let publication = Arc::new(Mutex::new(Publication::new(SocketStateSink::new(|_| {}))));
        let mut last = None;
        let mut send = |at: u64, received: u64, size: u64| {
            let book = crate::market::native_snapshot(
                &mapping,
                vec![BookOrder::new(
                    OrderSide::Buy,
                    Price::from("99.00"),
                    Quantity::from(size),
                    0,
                )],
                vec![BookOrder::new(
                    OrderSide::Sell,
                    Price::from("100.00"),
                    Quantity::from(30),
                    0,
                )],
                1,
                at.into(),
                received.into(),
            )
            .unwrap();
            publish(book, &mut last, consumer, &sender, &publication, &cancel)
        };
        let first = Session::open(&publication).unwrap();
        send(10, 11, 30).unwrap();
        rx.try_recv().unwrap();
        assert_eq!(
            publication.lock().unwrap().request_reconnect(),
            SocketReconnectRequestOutcome::Accepted
        );
        send(20, 21, 40).unwrap();
        assert!(rx.try_recv().is_err());
        drop(first);
        assert!(publication.lock().unwrap().gap().is_some());
        let _second = Session::open(&publication).unwrap();
        assert!(send(9, 22, 30).is_err());
        assert!(rx.try_recv().is_err());
        send(10, 23, 30).unwrap();
        assert_eq!(rx.try_recv().is_ok(), consumer != Consumer::Quote);
        send(10, 24, 30).unwrap();
        assert!(rx.try_recv().is_err());
        send(10, 25, 40).unwrap();
        rx.try_recv().unwrap();
        assert_eq!(publication.lock().unwrap().reconnects, 1);
        send(11, 26, 40).unwrap();
        rx.try_recv().unwrap();
        assert_eq!(publication.lock().unwrap().reconnects, 0);
        assert!(rx.try_recv().is_err());
    }

    #[rstest::rstest]
    fn repeated_book_identity_includes_all_levels_but_not_receipt_time() {
        use nautilus_model::{
            enums::OrderSide,
            types::{Price, Quantity},
        };

        let mut first = snapshot(10);
        for price in ["99.00", "98.00"] {
            first.depth.bids.push(BookOrder::new(
                OrderSide::Buy,
                Price::from(price),
                Quantity::from(20),
                0,
            ));
        }
        let mut next = first.clone();
        next.depth.ts_init = 11.into();
        assert!(same_book(&first, &next));
        next.depth.bids[1].size = Quantity::from(30);
        assert!(!same_book(&first, &next));
        next.depth.bids.pop();
        assert!(!same_book(&first, &next));
        next = first.clone();
        next.depth.ts_event = 11.into();
        assert!(!same_book(&first, &next));
    }

    #[rstest::rstest]
    fn idle_book_requires_an_unchanged_exchange_view_and_never_renews_a_quote() {
        let last = snapshot(10);
        let confirms = |previous, book: &MarketSnapshot| {
            unchanged_book(previous, book, Consumer::Depth, 11.into(), Some(9.into()))
        };
        assert!(confirms(None, &last));
        assert!(!confirms(None, &snapshot(8)));
        assert!(!confirms(None, &snapshot(12)));
        let mut current = last.clone();
        current.depth.ts_init = 15.into();
        assert!(confirms(Some(&last), &current));
        assert!(!unchanged_book(
            Some(&last),
            &current,
            Consumer::Quote,
            11.into(),
            None
        ));
        assert!(!confirms(Some(&last), &snapshot(11)));
        current.depth.instrument_id = "OTHER.MOEX".parse().unwrap();
        assert!(!confirms(Some(&last), &current));
    }

    #[rstest::rstest]
    fn unchanged_idle_image_can_confirm_continuity_without_renewing_price_age() {
        let last = snapshot(10);
        let mut current = last.clone();
        current.depth.ts_init = 100.into();
        let limit = std::num::NonZeroU64::new(5);
        assert!(current.check_age(limit).is_err());
        let confirms = |previous, book: &MarketSnapshot| {
            unchanged_book(previous, book, Consumer::Deltas, 11.into(), Some(9.into()))
        };
        assert!(confirms(None, &current));
        assert!(confirms(Some(&last), &current));
        assert!(current.check_age(limit).is_err());
        current.depth.ts_event = 12.into();
        assert!(!confirms(None, &current));
        assert!(!confirms(Some(&last), &current));
    }

    #[rstest::rstest]
    fn idle_quote_rejects_changed_levels_even_at_the_same_timestamp() {
        use nautilus_model::{
            data::QuoteTick,
            enums::OrderSide,
            types::{Price, Quantity},
        };

        let mut current = snapshot(10);
        let price = Price::from("99.00");
        let ask = Price::from("100.00");
        let size = Quantity::from(2);
        current
            .depth
            .bids
            .push(BookOrder::new(OrderSide::Buy, price, size, 0));
        current
            .depth
            .asks
            .push(BookOrder::new(OrderSide::Sell, ask, size, 0));
        current.quote = Some(
            QuoteTick::new_checked(
                current.depth.instrument_id,
                price,
                ask,
                size,
                size,
                10.into(),
                15.into(),
            )
            .unwrap(),
        );
        let last = current.clone();
        let same = |book: &MarketSnapshot| {
            unchanged_book(Some(&last), book, Consumer::Quote, 11.into(), None)
        };
        assert!(same(&current));
        current.depth.bids[0].size = Quantity::from(3);
        assert!(!same(&current));
        current.depth.bids[0].size = size;
        current.depth.asks[0].price = Price::from("100.01");
        assert!(!same(&current));
    }

    #[rstest::rstest]
    fn one_sided_book_does_not_create_quote_and_reconnect_cannot_regress() {
        let mut state = Publication::new(SocketStateSink::new(|_| {}));
        assert!(!state.admit(&snapshot(10), Consumer::Quote).unwrap());
        assert_eq!(state.state, Readiness::AwaitingSnapshot);
        assert!(state.admit(&snapshot(11), Consumer::Depth).unwrap());
        assert_eq!(state.gap(), Some(Duration::from_secs(1)));
        assert_eq!(state.state, Readiness::AwaitingSnapshot);
        assert!(state.admit(&snapshot(10), Consumer::Depth).is_err());
        assert!(state.admit(&snapshot(12), Consumer::Depth).unwrap());
        state.state = Readiness::Released;
        assert!(state.admit(&snapshot(13), Consumer::Depth).is_err());
    }

    #[rstest::rstest]
    fn book_gap_waits_only_for_confirmed_auction_or_exchange_pause() {
        for phase in [
            "OPENING_AUCTION_PERIOD",
            "CLOSING_AUCTION",
            "DISCRETE_AUCTION",
            "DARK_POOL_AUCTION",
        ] {
            let status = format!("SECURITY_TRADING_STATUS_{phase}");
            assert!(PausePolicy::Book.paused(&status));
            assert!(!PausePolicy::Candles.paused(&status));
        }

        for policy in [PausePolicy::Candles, PausePolicy::Book] {
            assert!(policy.paused("SECURITY_TRADING_STATUS_BREAK_IN_TRADING"));
            for phase in [
                "NORMAL_TRADING",
                "TRADING_AT_CLOSING_AUCTION_PRICE",
                "OPENING_PERIOD",
                "UNSPECIFIED",
                "UNKNOWN",
            ] {
                assert!(!policy.paused(&format!("SECURITY_TRADING_STATUS_{phase}")));
            }
        }
    }

    #[rstest::rstest]
    fn exchange_pause_preserves_watermark_retry_budget_and_terminal_states() {
        let mut state = Publication::new(SocketStateSink::new(|_| {}));
        assert_eq!(state.gap(), Some(Duration::from_secs(1)));
        assert!(state.admit(&snapshot(10), Consumer::Depth).unwrap());
        assert!(state.await_snapshot());
        assert_eq!(state.state, Readiness::AwaitingSnapshot);
        assert!(state.admit(&snapshot(9), Consumer::Depth).is_err());
        assert!(state.admit(&snapshot(11), Consumer::Depth).unwrap());
        assert_eq!(state.gap(), Some(Duration::from_secs(2)));

        for terminal in [Readiness::Released, Readiness::Failed] {
            state.state = terminal;
            assert!(!state.await_snapshot());
            assert_eq!(state.state, terminal);
        }
    }

    #[rstest::rstest]
    fn immediate_book_retry_is_shared_and_preserves_exhaustion() {
        let pacer = crate::common::RequestPacer::new(Duration::from_secs(5));
        let peer = pacer.clone();
        let mut first = Publication::new(SocketStateSink::new(|_| {}));
        let mut second = Publication::new(SocketStateSink::new(|_| {}));
        let lag = Some(Duration::from_millis(1));
        first.admit(&snapshot(10), Consumer::Depth).unwrap();
        second.admit(&snapshot(10), Consumer::Depth).unwrap();
        assert_eq!(first.book_gap(lag, &pacer), Some(Duration::ZERO));
        assert_eq!(first.state, Readiness::AwaitingSnapshot);
        assert!(first.admit(&snapshot(9), Consumer::Depth).is_err());
        assert_eq!(second.book_gap(lag, &peer), Some(Duration::from_secs(1)));

        for delay in [2, 4] {
            first.admit(&snapshot(10), Consumer::Depth).unwrap();
            let available = crate::common::RequestPacer::new(Duration::from_secs(5));
            assert_eq!(
                first.book_gap(lag, &available),
                Some(Duration::from_secs(delay))
            );
            assert!(available.try_acquire());
        }
        assert!(first.book_gap(lag, &pacer).is_none());
        assert_eq!(first.state, Readiness::Failed);
    }

    #[rstest::rstest]
    #[case(Consumer::Quote, Some(10))]
    #[case(Consumer::Depth, None)]
    #[case(Consumer::Depth, Some(1001))]
    fn ordinary_book_gaps_do_not_consume_immediate_retry(
        #[case] consumer: Consumer,
        #[case] millis: Option<u64>,
    ) {
        let pacer = crate::common::RequestPacer::new(Duration::from_secs(5));
        let mut state = Publication::new(SocketStateSink::new(|_| {}));
        state.admit(&snapshot(10), consumer).unwrap();
        assert_eq!(
            state.book_gap(millis.map(Duration::from_millis), &pacer),
            Some(Duration::from_secs(1))
        );
        assert!(pacer.try_acquire());
    }

    #[rstest::rstest]
    fn advancing_books_restore_budget_across_independent_gaps() {
        let mut state = Publication::new(SocketStateSink::new(|_| {}));

        for session in 1..=u64::from(MAX_RECONNECTS) + 2 {
            assert!(
                state
                    .admit(&snapshot(session * 2), Consumer::Depth)
                    .unwrap()
            );
            assert!(
                state
                    .admit(&snapshot(session * 2 + 1), Consumer::Depth)
                    .unwrap()
            );
            assert_eq!(state.gap(), Some(Duration::from_secs(1)));
        }
        state.state = Readiness::Released;
        assert!(state.gap().is_none());
        assert_eq!(state.state, Readiness::Released);
    }

    #[rstest::rstest]
    fn repeated_books_and_unusable_quotes_cannot_extend_reconnects() {
        let mut state = Publication::new(SocketStateSink::new(|_| {}));
        for delay in [1, 2, 4] {
            assert_eq!(state.gap(), Some(Duration::from_secs(delay)));
            assert!(state.admit(&snapshot(10), Consumer::Depth).unwrap());
            assert!(state.admit(&snapshot(10), Consumer::Depth).unwrap());
        }
        assert!(state.gap().is_none());
        assert!(state.admit(&snapshot(11), Consumer::Depth).is_err());
        let mut state = Publication::new(SocketStateSink::new(|_| {}));
        for event in 1..=u64::from(MAX_RECONNECTS) {
            assert!(state.gap().is_some());
            assert!(!state.admit(&snapshot(event), Consumer::Quote).unwrap());
        }
        assert!(state.gap().is_none());
    }
}

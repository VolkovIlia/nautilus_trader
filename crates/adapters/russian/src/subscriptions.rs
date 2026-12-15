//! Owned, bounded T-Bank exchange snapshot subscriptions.
//!
//! Each book consumer owns one fixed-depth server stream. Reconnect starts a new
//! acknowledgement generation, never claims trade or book history recovery.
//! Cancellation fences all subsequent publication for the released consumer.

pub(crate) mod candles;
pub(crate) mod snapshot;

mod definitions;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context;
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::task::{TaskGroup, TaskRef};
use nautilus_model::{
    data::{BarType, Data, InstrumentStatus},
    enums::MarketStatusAction,
    identifiers::InstrumentId,
};
use tokio_util::sync::CancellationToken;

use self::snapshot::{Kind, Observation};
use crate::{
    BarMapping,
    grpc::SnapshotTimeout,
    market::{MarketMapping, MarketSnapshot},
    market_stream::{Interrupted, MarketObservation, Selection, interval},
    tbank::TBankClient,
};

const MAX_STREAMS: usize = 16;
const MAX_RECONNECTS: u32 = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum Consumer {
    Quote,
    Depth,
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
}

impl Publication {
    fn new() -> Self {
        Self {
            state: Readiness::AwaitingSnapshot,
            last_event: None,
            reconnects: 0,
        }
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
        let ready = consumer == Consumer::Depth || snapshot.quote.is_some();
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

#[derive(Debug)]
struct OwnedStream {
    depth: usize,
    cancel: CancellationToken,
    publication: Arc<Mutex<Publication>>,
    task: TaskRef,
}

impl OwnedStream {
    fn release(&self) {
        // The worker holds the same lock while sending. Once release returns,
        // it cannot enqueue another message from this stream.
        let mut state = self
            .publication
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.state = Readiness::Released;
        self.cancel.cancel();
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Feed {
    Bars(BarType),
    Trades(InstrumentId),
}

#[derive(Debug, Default)]
pub(crate) struct Subscriptions {
    tasks: TaskGroup,
    streams: HashMap<(InstrumentId, Consumer), OwnedStream>,
    feeds: HashMap<Feed, OwnedStream>,
    snapshots: HashMap<(InstrumentId, Kind), OwnedStream>,
    definitions: Option<tokio::sync::watch::Sender<Arc<definitions::Selection>>>,
}

impl Subscriptions {
    fn ensure_capacity(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.streams.len() + self.feeds.len() + self.snapshots.len() < MAX_STREAMS
                && self.tasks.len() < MAX_STREAMS,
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
        self.ensure_capacity()?;
        let cancel = self.tasks.cancellation_token();
        let publication = Arc::new(Mutex::new(Publication::new()));
        let task = self.tasks.spawn_named(
            match kind {
                Kind::Status => "tbank-instrument-status",
                Kind::Index => "tbank-index-price",
            },
            run_snapshot(
                client,
                mapping,
                kind,
                sender,
                cancel.clone(),
                Arc::clone(&publication),
            ),
        )?;
        self.snapshots.insert(
            id,
            OwnedStream {
                depth: 0,
                cancel,
                publication,
                task,
            },
        );
        Ok(())
    }

    pub(crate) fn unsubscribe_snapshot(&mut self, instrument: InstrumentId, kind: Kind) {
        if let Some(stream) = self.snapshots.remove(&(instrument, kind)) {
            stream.release();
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
        let publication = Arc::new(Mutex::new(Publication::new()));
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

    pub(crate) fn subscribe_trades(
        &mut self,
        client: TBankClient,
        mapping: MarketMapping,
        sender: EventSender<DataEvent>,
    ) -> anyhow::Result<()> {
        mapping.validate()?;
        self.subscribe_feed(
            client,
            Selection::Trades(mapping),
            candles::Recovery::default(),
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
        let publication = Arc::new(Mutex::new(Publication::new()));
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
            stream.release();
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
        let mut retries = 0_u32;

        'session: loop {
            let opened = match selection.clone() {
                Selection::Candles(mapping, uid) => client.candle_stream(mapping, uid).await,
                Selection::Trades(mapping) => client.trade_stream(mapping).await,
            };
            let mut stream = match opened {
                Ok(stream) => stream,
                Err(e) if retries > 0 && retries < MAX_RECONNECTS => {
                    log::warn!("T-Bank candle reconnect failed: {e:#}");
                    retries += 1;
                    tokio::time::sleep(Duration::from_secs(1 << retries)).await;
                    continue;
                }
                Err(e) => return Err(e),
            };

            loop {
                let next = match stream.next_live_observation().await {
                    Ok(next) => next,
                    Err(e)
                        if matches!(selection, Selection::Candles(..))
                            && e.is::<Interrupted>()
                            && retries < MAX_RECONNECTS =>
                    {
                        if previous.is_none() {
                            recovery.start.get_or_insert(joined);
                        }
                        retries += 1;
                        log::warn!("T-Bank candle stream interrupted, reconnect {retries}: {e:#}");
                        drop(stream);
                        tokio::time::sleep(Duration::from_secs(1 << retries)).await;
                        continue 'session;
                    }
                    Err(e) => return Err(e),
                };
                let mut repaired = Vec::new();
                let (data, at, equal_allowed) = match next {
                    MarketObservation::Candle(mut bar) => {
                        let Selection::Candles(mapping, uid) = &selection else {
                            anyhow::bail!("unexpected candle on trade feed");
                        };

                        if let Some(last) = &previous
                            && candles::same_bar(last, &bar)
                        {
                            continue;
                        }

                        if previous.is_none()
                            && recovery.start.is_some_and(|start| bar.ts_event < start)
                        {
                            continue;
                        }
                        repaired = recovery
                            .reconcile(&client, *mapping, uid, previous, &mut bar, retries > 0)
                            .await?;
                        previous = Some(bar);
                        retries = 0;
                        (Data::Bar(bar), bar.ts_event, false)
                    }
                    MarketObservation::Trade(trade) => {
                        let identity = stream.identity().context("missing trade subscription")?;
                        sequence = sequence
                            .checked_add(1)
                            .context("trade sequence exhausted")?;
                        let tick = trade.to_tick(identity, sequence)?;
                        (Data::Trade(tick), tick.ts_event, true)
                    }
                };
                let mut state = publication
                    .lock()
                    .map_err(|_| anyhow::anyhow!("publication lock poisoned"))?;
                if cancel.is_cancelled() || state.state == Readiness::Released {
                    return Ok::<(), anyhow::Error>(());
                }
                anyhow::ensure!(
                    state
                        .last_event
                        .is_none_or(|last| at > last || (equal_allowed && at == last)),
                    "duplicate candle or regressing market event"
                );

                for bar in repaired {
                    sender
                        .send(DataEvent::Data(Data::Bar(bar)))
                        .map_err(|_| anyhow::anyhow!("market data receiver closed"))?;
                }
                state.last_event = Some(at);
                state.state = Readiness::Ready;
                sender
                    .send(DataEvent::Data(data))
                    .map_err(|_| anyhow::anyhow!("market data receiver closed"))?;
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
    consumer: Consumer,
    sender: &EventSender<DataEvent>,
    publication: &Mutex<Publication>,
    cancel: &CancellationToken,
) -> anyhow::Result<()> {
    let mut state = publication
        .lock()
        .map_err(|_| anyhow::anyhow!("publication lock poisoned"))?;

    if cancel.is_cancelled() || state.state == Readiness::Released {
        return Ok(());
    }

    if !state.admit(&snapshot, consumer)? {
        return Ok(());
    }
    let data = match consumer {
        Consumer::Quote => Data::Quote(snapshot.quote.context("missing quote")?),
        Consumer::Depth => Data::BookDepth(Box::new(snapshot.depth)),
    };
    sender
        .send(DataEvent::Data(data))
        .map_err(|_| anyhow::anyhow!("market data receiver closed"))?;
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

fn status_event(
    instrument: InstrumentId,
    source: &str,
    observed_at: UnixNanos,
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
        None,
        trading,
        None,
        None,
    )
}

async fn run_snapshot(
    client: TBankClient,
    mapping: MarketMapping,
    kind: Kind,
    sender: EventSender<DataEvent>,
    cancel: CancellationToken,
    publication: Arc<Mutex<Publication>>,
) {
    let mut observer = snapshot::Observer::default();
    let observe = async {
        let retry = Duration::from_secs(30);

        loop {
            let event = observer.snapshot(&client, &mapping, kind).await;

            if !publish_snapshot(event, &publication, &cancel, &sender) {
                return;
            }
            let mut stream = match client.snapshot_stream(&mapping, kind).await {
                Ok(stream) => stream,
                Err(e) => {
                    log::warn!(
                        "T-Bank {kind:?} subscription failed for {}: {e:#}",
                        mapping.instrument
                    );
                    tokio::time::sleep(retry).await;
                    continue;
                }
            };
            // Reconcile changes between the initial read and acknowledgement.
            let event = observer.snapshot(&client, &mapping, kind).await;

            if !publish_snapshot(event, &publication, &cancel, &sender) {
                return;
            }
            let mut refresh = tokio::time::interval_at(tokio::time::Instant::now() + retry, retry);
            refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

            loop {
                // A frame may already have been read while waiting for the
                // exchange clock. Keep it alive across periodic reconciliation.
                let next = stream.next(&mapping);
                tokio::pin!(next);
                let result = loop {
                    tokio::select! {
                        result = &mut next => break result,
                        _ = refresh.tick() => {
                            let event = observer.snapshot(&client, &mapping, kind).await;

                            if !publish_snapshot(event, &publication, &cancel, &sender) {
                                return;
                            }
                        },
                    }
                };
                let event = match result {
                    Ok(Observation::Index(price)) => observer.index(price),
                    Ok(Observation::Status(source, at)) => observer
                        .update(
                            mapping.instrument,
                            source,
                            at,
                            get_atomic_clock_realtime().get_time_ns(),
                        )
                        .map(Data::InstrumentStatus),
                    Err(e) => {
                        log::warn!(
                            "T-Bank {kind:?} stream interrupted for {}: {e:#}",
                            mapping.instrument
                        );
                        break;
                    }
                };

                if !publish_snapshot(event, &publication, &cancel, &sender) {
                    return;
                }
            }
            let event = observer.snapshot(&client, &mapping, kind).await;

            if !publish_snapshot(event, &publication, &cancel, &sender) {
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
    event: Option<Data>,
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

    if let Some(event) = event
        && sender.send(DataEvent::Data(event)).is_err()
    {
        log::error!("T-Bank snapshot receiver closed");
        return false;
    }
    true
}

async fn wait_for_exchange(client: &TBankClient, mapping: &MarketMapping) -> anyhow::Result<bool> {
    let mut paused = false;

    loop {
        let status = client.trading_status(mapping).await?;

        if !exchange_paused(&status.source_status) {
            return Ok(paused);
        }

        if !paused {
            log::info!(
                "T-Bank exchange book paused for {} ({})",
                mapping.instrument,
                status.source_status
            );
            paused = true;
        }
        tokio::time::sleep(Duration::from_secs(30)).await;
    }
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
    'session: loop {
        let session = tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            result = client.book_stream(mapping.clone(), depth) => result,
        };

        match session {
            Ok(mut stream) => loop {
                let snapshot = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    result = stream.next_snapshot() => result,
                };

                match snapshot {
                    Ok(snapshot) => {
                        if let Err(e) = publish(snapshot, consumer, &sender, &publication, &cancel)
                        {
                            log::warn!("T-Bank snapshot publication stopped: {e:#}");
                            break;
                        }
                    }
                    Err(e) if e.is::<SnapshotTimeout>() => {
                        drop(stream);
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
                            result = wait_for_exchange(&client, &mapping) => result,
                        };

                        match result {
                            Ok(true) => continue 'session,
                            Ok(false) => log::warn!("T-Bank subscription gap: {e}"),
                            Err(status_error) => {
                                log::warn!(
                                    "T-Bank subscription gap: {e}, status failed: {status_error:#}"
                                );
                            }
                        }
                        break;
                    }
                    Err(e) => {
                        log::warn!("T-Bank subscription gap: {e:#}");
                        break;
                    }
                }
            },
            Err(e) => log::warn!("T-Bank subscription connection failed: {e:#}"),
        }
        let delay = {
            let Ok(mut state) = publication.lock() else {
                return;
            };

            if state.state == Readiness::Released {
                return;
            }
            let Some(delay) = state.gap() else {
                log::error!("T-Bank subscription exhausted bounded reconnect attempts");
                return;
            };
            delay
        };
        tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(delay) => {},
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        data::{BookOrder, OrderBookDepth},
        enums::RecordFlag,
    };

    use super::*;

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
        let event = status_event(instrument, &source, at);
        assert_eq!(event.instrument_id, instrument);
        assert_eq!(event.reason.unwrap().as_str(), source);
        assert_eq!(event.ts_event, at);
        assert_eq!(event.ts_init, at);
        assert_eq!(event.action, action);
        assert_eq!(event.is_trading, trading);
    }

    #[rstest::rstest]
    fn released_or_cancelled_status_observer_cannot_publish() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let cancel = CancellationToken::new();
        let publication = Mutex::new(Publication::new());
        let event = status_event(
            InstrumentId::from("SBER-TQBR.MOEX"),
            "SECURITY_TRADING_STATUS_NORMAL_TRADING",
            UnixNanos::from(1_u64),
        );
        assert!(publish_snapshot(
            Some(Data::InstrumentStatus(event)),
            &publication,
            &cancel,
            &sender
        ));
        assert!(rx.try_recv().is_ok());
        publication.lock().unwrap().state = Readiness::Released;
        assert!(!publish_snapshot(
            Some(Data::InstrumentStatus(event)),
            &publication,
            &cancel,
            &sender
        ));
        cancel.cancel();
        let fresh = Mutex::new(Publication::new());
        assert!(!publish_snapshot(
            Some(Data::InstrumentStatus(event)),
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
    fn one_sided_book_does_not_create_quote_and_reconnect_cannot_regress() {
        let mut state = Publication::new();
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
    fn exchange_pause_preserves_watermark_retry_budget_and_terminal_states() {
        let mut state = Publication::new();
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
    fn advancing_books_restore_budget_across_independent_gaps() {
        let mut state = Publication::new();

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
        let mut state = Publication::new();
        for delay in [1, 2, 4] {
            assert_eq!(state.gap(), Some(Duration::from_secs(delay)));
            assert!(state.admit(&snapshot(10), Consumer::Depth).unwrap());
            assert!(state.admit(&snapshot(10), Consumer::Depth).unwrap());
        }
        assert!(state.gap().is_none());
        assert!(state.admit(&snapshot(11), Consumer::Depth).is_err());
        let mut state = Publication::new();
        for event in 1..=u64::from(MAX_RECONNECTS) {
            assert!(state.gap().is_some());
            assert!(!state.admit(&snapshot(event), Consumer::Quote).unwrap());
        }
        assert!(state.gap().is_none());
    }
}

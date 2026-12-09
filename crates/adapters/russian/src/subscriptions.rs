//! Owned, bounded T-Bank exchange snapshot subscriptions.
//!
//! Each consumer owns one fixed-depth server stream. Reconnect starts a new
//! acknowledgement generation, never claims trade or book history recovery.
//! Cancellation fences all subsequent publication for the released consumer.

use std::{collections::HashMap, sync::{Arc, Mutex}, time::Duration};

use anyhow::{Context, ensure};
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::UnixNanos;
use nautilus_live::task::{TaskGroup, TaskRef};
use nautilus_model::{data::Data, identifiers::InstrumentId};
use tokio_util::sync::CancellationToken;

use crate::{market::{MarketMapping, MarketSnapshot}, tbank::TBankClient};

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
}

impl Publication {
    fn new() -> Self {
        Self { state: Readiness::AwaitingSnapshot, last_event: None }
    }

    fn gap(&mut self) {
        if self.state != Readiness::Released {
            self.state = Readiness::AwaitingSnapshot;
        }
    }

    fn admit(&mut self, snapshot: &MarketSnapshot, consumer: Consumer) -> anyhow::Result<bool> {
        ensure!(!matches!(self.state, Readiness::Released | Readiness::Failed), "subscription not active");
        let event = snapshot.depth.ts_event;
        ensure!(self.last_event.is_none_or(|last| event >= last), "snapshot regressed across sessions");
        self.last_event = Some(event);
        let ready = consumer == Consumer::Depth || snapshot.quote.is_some();
        self.state = if ready { Readiness::Ready } else { Readiness::AwaitingSnapshot };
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
        let mut state = self.publication.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.state = Readiness::Released;
        self.cancel.cancel();
    }
}

#[derive(Debug, Default)]
pub(crate) struct Subscriptions {
    tasks: TaskGroup,
    streams: HashMap<(InstrumentId, Consumer), OwnedStream>,
}

impl Subscriptions {
    pub(crate) fn subscribe(&mut self, client: TBankClient, mapping: MarketMapping,
        consumer: Consumer, depth: usize, sender: EventSender<DataEvent>) -> anyhow::Result<()> {
        mapping.validate()?;
        ensure!(matches!(depth, 1 | 10 | 20 | 30 | 40 | 50), "unsupported stream depth");
        ensure!(consumer != Consumer::Quote || depth == 1, "quotes require depth one");
        let key = (mapping.instrument, consumer);
        if let Some(prior) = self.streams.get(&key) {
            ensure!(prior.depth == depth, "release previous depth before changing it");
            if prior.task.is_active() {
                return Ok(());
            }
            prior.release();
            self.streams.remove(&key);
        }
        ensure!(self.streams.len() < MAX_STREAMS, "stream capacity exhausted");
        let cancel = self.tasks.cancellation_token();
        let publication = Arc::new(Mutex::new(Publication::new()));
        let task = self.tasks.spawn_named("tbank-book-stream", run(client, mapping, consumer, depth,
            sender, cancel.clone(), Arc::clone(&publication)))?;
        self.streams.insert(key, OwnedStream { depth, cancel, publication, task });
        Ok(())
    }

    pub(crate) fn unsubscribe(&mut self, instrument: InstrumentId, consumer: Consumer) -> anyhow::Result<()> {
        if let Some(stream) = self.streams.remove(&(instrument, consumer)) {
            stream.release();
        }
        Ok(())
    }

    pub(crate) fn stop(&mut self) {
        for stream in self.streams.values() {
            stream.release();
        }
        self.streams.clear();
        self.tasks.abort();
    }

    pub(crate) async fn connect(&mut self) -> anyhow::Result<()> {
        if !self.tasks.is_open() {
            self.tasks.finish_shutdown(Duration::from_secs(1), Duration::from_secs(2)).await?;
            self.tasks.start_generation()?;
        }
        Ok(())
    }

    pub(crate) async fn disconnect(&mut self) -> anyhow::Result<()> {
        for stream in self.streams.values() {
            stream.release();
        }
        self.streams.clear();
        self.tasks.begin_shutdown();
        self.tasks.finish_shutdown(Duration::from_secs(1), Duration::from_secs(2)).await?;
        Ok(())
    }
}

impl Drop for Subscriptions {
    fn drop(&mut self) {
        self.stop();
    }
}

fn publish(snapshot: MarketSnapshot, consumer: Consumer, sender: &EventSender<DataEvent>,
    publication: &Mutex<Publication>, cancel: &CancellationToken) -> anyhow::Result<()> {
    let mut state = publication.lock().map_err(|_| anyhow::anyhow!("publication lock poisoned"))?;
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
    sender.send(DataEvent::Data(data)).map_err(|_| anyhow::anyhow!("market data receiver closed"))?;
    Ok(())
}

#[expect(clippy::too_many_arguments)]
async fn run(client: TBankClient, mapping: MarketMapping, consumer: Consumer, depth: usize,
    sender: EventSender<DataEvent>, cancel: CancellationToken, publication: Arc<Mutex<Publication>>) {
    for attempt in 0..=MAX_RECONNECTS {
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
                        if let Err(error) = publish(snapshot, consumer, &sender, &publication, &cancel) {
                            log::warn!("T-Bank snapshot publication stopped: {error:#}");
                            break;
                        }
                    }
                    Err(error) => {
                        log::warn!("T-Bank subscription gap: {error:#}");
                        break;
                    }
                }
            },
            Err(error) => log::warn!("T-Bank subscription connection failed: {error:#}"),
        }
        {
            let Ok(mut state) = publication.lock() else { return };
            if state.state == Readiness::Released { return; }
            state.gap();
            if attempt == MAX_RECONNECTS {
                state.state = Readiness::Failed;
                log::error!("T-Bank subscription exhausted bounded reconnect attempts");
                return;
            }
        }
        tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(Duration::from_secs(1_u64 << attempt)) => {},
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::data::{BookOrder, OrderBookDepth};
    use nautilus_model::enums::RecordFlag;

    fn snapshot(at: u64) -> MarketSnapshot {
        MarketSnapshot { depth: OrderBookDepth::new_checked("SBER.MOEX".parse().unwrap(),
            Vec::<BookOrder>::new(), Vec::<BookOrder>::new(), Vec::<u32>::new(), Vec::<u32>::new(),
            RecordFlag::F_SNAPSHOT as u8 | RecordFlag::F_LAST as u8, 0,
            at.into(), at.into()).unwrap(), quote: None }
    }

    #[test]
    fn one_sided_book_does_not_create_quote_and_reconnect_cannot_regress() {
        let mut state = Publication::new();
        assert!(!state.admit(&snapshot(10), Consumer::Quote).unwrap());
        assert_eq!(state.state, Readiness::AwaitingSnapshot);
        assert!(state.admit(&snapshot(11), Consumer::Depth).unwrap());
        state.gap();
        assert_eq!(state.state, Readiness::AwaitingSnapshot);
        assert!(state.admit(&snapshot(10), Consumer::Depth).is_err());
        assert!(state.admit(&snapshot(12), Consumer::Depth).unwrap());
        state.state = Readiness::Released;
        assert!(state.admit(&snapshot(13), Consumer::Depth).is_err());
    }
}

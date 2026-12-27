//! One serial definition refresh per connected provider, shared across subscriptions.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use nautilus_common::{live::sender::EventSender, messages::DataEvent, providers::InstrumentStore};
use nautilus_model::{data::Data, identifiers::InstrumentId};

use super::Subscriptions;
use crate::provider::TBankInstrumentProvider;

type Store = Arc<Mutex<InstrumentStore>>;

#[derive(Debug, Default, PartialEq, Eq, Clone)]
pub(super) struct Selection {
    all: bool,
    ids: HashSet<InstrumentId>,
}

impl Selection {
    fn update(&mut self, ids: Option<&[InstrumentId]>, subscribe: bool) {
        match ids {
            None => self.all = subscribe,
            Some(ids) if subscribe => self.ids.extend(ids.iter().copied()),
            Some(ids) => self.ids.retain(|id| !ids.contains(id)),
        }
    }

    fn selected(&self, store: &InstrumentStore) -> Vec<InstrumentId> {
        store
            .get_all()
            .keys()
            .copied()
            .filter(|id| self.all || self.ids.contains(id))
            .collect()
    }
}

impl Subscriptions {
    pub(crate) fn update_definitions(
        &mut self,
        ids: Option<&[InstrumentId]>,
        subscribe: bool,
        store: Store,
        sender: EventSender<DataEvent>,
        provider: impl FnOnce() -> TBankInstrumentProvider,
    ) -> anyhow::Result<()> {
        if let Some(tx) = &self.definitions {
            anyhow::ensure!(!tx.is_closed(), "instrument refresh worker unavailable");
            let prior = Arc::clone(&tx.borrow());
            let mut next = (*prior).clone();
            next.update(ids, subscribe);

            if next != *prior {
                tx.send_replace(Arc::new(next));
            }
        } else if subscribe {
            self.ensure_capacity()?;
            let mut selection = Selection::default();
            selection.update(ids, true);
            let (tx, rx) = tokio::sync::watch::channel(Arc::new(selection));
            self.tasks.spawn_named(
                "tbank-instrument-refresh",
                run(provider(), store, sender, rx),
            )?;
            self.definitions = Some(tx);
        }
        Ok(())
    }

    pub(super) fn release_definitions(&mut self) {
        if let Some(tx) = self.definitions.take() {
            tx.send_replace(Arc::default());
        }
    }
}

fn publish(
    rx: &tokio::sync::watch::Receiver<Arc<Selection>>,
    selection: &Arc<Selection>,
    store: &Store,
    refreshed: &InstrumentStore,
    sender: &EventSender<DataEvent>,
    commit: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    // The watch read guard fences publication against unsubscribe and disconnect.
    // Identity also rejects a release followed by a resubscription to identical IDs.
    let active = rx.borrow();

    if !Arc::ptr_eq(&active, selection) {
        return Ok(());
    }
    let mut store = store
        .lock()
        .map_err(|_| anyhow::anyhow!("instrument store poisoned"))?;

    anyhow::ensure!(!sender.is_closed(), "instrument event receiver closed");

    if let Err(e) = crate::provider::validate_refresh(&store, refreshed.get_all().values())
        .and_then(|()| commit())
    {
        log::warn!("T-Bank instrument refresh withheld: {e:#}");
        return Ok(());
    }

    for item in refreshed.get_all().values() {
        store.add(item.clone());
    }
    drop(store);

    for item in refreshed.get_all().values() {
        sender
            .send(DataEvent::Data(Data::Instrument(Box::new(item.clone()))))
            .map_err(|_| anyhow::anyhow!("instrument event receiver closed"))?;
    }
    Ok(())
}

async fn run(
    provider: TBankInstrumentProvider,
    store: Store,
    sender: EventSender<DataEvent>,
    mut rx: tokio::sync::watch::Receiver<Arc<Selection>>,
) {
    loop {
        let selection = Arc::clone(&rx.borrow_and_update());
        let ids = match store.lock() {
            Ok(current) => selection.selected(&current),
            Err(_) => {
                log::error!("T-Bank instrument store poisoned");
                return;
            }
        };

        if !ids.is_empty() {
            let result = tokio::select! {
                biased;
                changed = rx.changed() => {
                    if changed.is_err() { return; }
                    continue;
                }
                result = provider.stage_refresh(Some(&ids), None) => result,
            };

            match result {
                Err(e) => log::warn!("T-Bank instrument refresh withheld: {e:#}"),
                Ok((items, pending)) => {
                    if let Err(e) = publish(&rx, &selection, &store, &items, &sender, || {
                        pending.commit(provider.universe())
                    }) {
                        log::error!("T-Bank instrument publication stopped: {e:#}");
                        return;
                    }
                }
            }
        }

        tokio::select! {
            changed = rx.changed() => {
                if changed.is_err() { return; }
            }
            () = tokio::time::sleep(Duration::from_secs(60)), if !ids.is_empty() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::instruments::{Instrument, InstrumentAny};

    use super::*;
    use crate::provider::{TBankInstrumentUniverse, tests::listing};

    #[rstest::rstest]
    #[case(19, 30)]
    #[case(20, 20)]
    #[case(19, 19)]
    fn stale_definition_withholds_the_whole_refresh_and_allows_retry(
        #[case] event: u64,
        #[case] init: u64,
    ) {
        let (_, mut equities) =
            TBankInstrumentUniverse::from_shares(vec![listing()], 20_u64.into()).unwrap();
        let mut first = equities.remove(0);
        let id = first.id;
        let mut second = first.clone();
        second.id = InstrumentId::from("SECOND.MOEX");
        let mut initial = InstrumentStore::new();
        initial.add(InstrumentAny::Equity(first.clone()));
        initial.add(InstrumentAny::Equity(second.clone()));
        let store = Arc::new(Mutex::new(initial));
        let active = Arc::new(Selection {
            all: true,
            ..Default::default()
        });
        let (_tx, watch) = tokio::sync::watch::channel(Arc::clone(&active));
        let (events, mut rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        let sender = EventSender::from(events);
        let mut refreshed = InstrumentStore::new();
        first.ts_init = 30_u64.into();
        second.ts_event = event.into();
        second.ts_init = init.into();
        refreshed.add(InstrumentAny::Equity(first));
        refreshed.add(InstrumentAny::Equity(second.clone()));
        publish(&watch, &active, &store, &refreshed, &sender, || {
            panic!("discarded reference committed")
        })
        .unwrap();
        assert!(rx.try_recv().is_err());
        assert_eq!(
            store.lock().unwrap().find(&id).unwrap().ts_init().as_u64(),
            20
        );
        second.ts_event = 25_u64.into();
        second.ts_init = 30_u64.into();
        refreshed.add(InstrumentAny::Equity(second));
        publish(&watch, &active, &store, &refreshed, &sender, || {
            anyhow::bail!("concurrent bond FX refresh")
        })
        .unwrap();
        assert!(rx.try_recv().is_err());
        assert_eq!(
            store.lock().unwrap().find(&id).unwrap().ts_init().as_u64(),
            20
        );
        publish(&watch, &active, &store, &refreshed, &sender, || Ok(())).unwrap();
        assert_eq!(rx.len(), 2);
        assert_eq!(
            store.lock().unwrap().find(&id).unwrap().ts_init().as_u64(),
            30
        );
    }

    #[rstest::rstest]
    fn closed_receiver_leaves_pending_references_and_store_untouched() {
        let (_, equities) =
            TBankInstrumentUniverse::from_shares(vec![listing()], 20_u64.into()).unwrap();
        let mut refreshed = InstrumentStore::new();
        refreshed.add(InstrumentAny::Equity(equities[0].clone()));
        let store = Arc::new(Mutex::new(InstrumentStore::new()));
        let active = Arc::new(Selection {
            all: true,
            ..Default::default()
        });
        let (_tx, watch) = tokio::sync::watch::channel(Arc::clone(&active));
        let (events, rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        drop(rx);
        let sender = EventSender::from(events);
        assert!(
            publish(&watch, &active, &store, &refreshed, &sender, || {
                panic!("published after receiver closed")
            })
            .is_err()
        );
        assert!(store.lock().unwrap().is_empty());
    }

    #[rstest::rstest]
    fn overlapping_definition_subscriptions_preserve_list_order_and_reject_late_results() {
        let (_, mut equities) =
            TBankInstrumentUniverse::from_shares(vec![listing()], 20_u64.into()).unwrap();
        let first = equities.remove(0);
        let id = first.id;
        let mut second = first.clone();
        let other = InstrumentId::from("SECOND.MOEX");
        second.id = other;
        let mut initial = InstrumentStore::new();
        initial.add(InstrumentAny::Equity(first.clone()));
        initial.add(InstrumentAny::Equity(second));
        initial.set_initialized();
        let mut selection = Selection::default();
        selection.update(Some(&[other, id, id]), true);
        assert_eq!(selection.selected(&initial), vec![id, other]);
        selection.update(None, true);
        selection.update(Some(&[other]), false);
        assert_eq!(selection.selected(&initial), vec![id, other]);
        selection.update(None, false);
        assert_eq!(selection.selected(&initial), vec![id]);

        let store = Arc::new(Mutex::new(initial));
        let mut updated = first;
        updated.ts_init = 30_u64.into();
        let mut refreshed = InstrumentStore::new();
        refreshed.add(InstrumentAny::Equity(updated));
        let (events, mut rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        let sender = EventSender::from(events);
        let active = Arc::new(selection);
        let (tx, watch) = tokio::sync::watch::channel(Arc::clone(&active));
        tx.send_replace(Arc::default());
        let next = Arc::new((*active).clone());
        tx.send_replace(Arc::clone(&next));
        publish(&watch, &active, &store, &refreshed, &sender, || {
            panic!("discarded reference committed")
        })
        .unwrap();
        assert!(rx.try_recv().is_err());
        assert_eq!(
            store.lock().unwrap().find(&id).unwrap().ts_init().as_u64(),
            20
        );
        publish(&watch, &next, &store, &refreshed, &sender, || Ok(())).unwrap();
        let DataEvent::Data(Data::Instrument(item)) = rx.try_recv().unwrap() else {
            panic!("expected instrument");
        };
        assert_eq!(item.ts_init().as_u64(), 30);
        assert_eq!(
            store.lock().unwrap().find(&id).unwrap().ts_init(),
            item.ts_init()
        );
        tx.send_replace(Arc::default());
        publish(&watch, &next, &store, &refreshed, &sender, || {
            panic!("discarded reference committed")
        })
        .unwrap();
        assert!(rx.try_recv().is_err());
    }
}

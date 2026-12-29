//! Current definition requests share the connection and subscription store.

use std::collections::HashSet;

use nautilus_core::UUID4;

use super::*;

struct DefinitionRequest {
    request_id: UUID4,
    client_id: ClientId,
    single: Option<InstrumentId>,
    ids: Vec<InstrumentId>,
    params: Option<Params>,
}

impl DefinitionRequest {
    fn response(&self, store: &InstrumentStore) -> anyhow::Result<DataResponse> {
        let find = |id: &InstrumentId| {
            store
                .find(id)
                .cloned()
                .context("missing selected instrument definition")
        };
        let now = get_atomic_clock_realtime().get_time_ns();

        if let Some(id) = self.single {
            Ok(DataResponse::Instrument(Box::new(InstrumentResponse::new(
                self.request_id,
                self.client_id,
                id,
                find(&id)?,
                None,
                None,
                now,
                self.params.clone(),
            ))))
        } else {
            Ok(DataResponse::Instruments(InstrumentsResponse::new(
                self.request_id,
                self.client_id,
                Venue::from("MOEX"),
                self.ids.iter().map(find).collect::<anyhow::Result<_>>()?,
                None,
                None,
                now,
                self.params.clone(),
            )))
        }
    }
}

impl RussianHistoryDataClient {
    pub(super) fn request_definitions(
        &self,
        request_id: UUID4,
        client: Option<ClientId>,
        explicit: Option<Vec<InstrumentId>>,
        params: Option<Params>,
    ) -> anyhow::Result<()> {
        let selected = self.request_selection(params.as_ref())?;
        let store = self.instrument_store(client)?;
        let single = explicit.as_deref().and_then(|ids| match ids {
            [id] => Some(*id),
            _ => None,
        });
        let ids = if let Some(ids) = explicit {
            let allowed = selected.map(|ids| ids.into_iter().collect::<HashSet<_>>());
            let mut seen = HashSet::new();
            anyhow::ensure!(
                !ids.is_empty()
                    && ids.iter().all(|id| seen.insert(*id)
                        && allowed.as_ref().is_none_or(|filter| filter.contains(id))),
                "duplicate, empty or excluded instrument selection"
            );
            ids
        } else {
            selected.unwrap_or_else(|| store.get_all().keys().copied().collect())
        };
        anyhow::ensure!(
            ids.iter().all(|id| store.contains(id)),
            "unconfigured T-Bank instrument"
        );
        let refresh = params
            .as_ref()
            .and_then(|p| p.get_bool("refresh_instruments"))
            == Some(true);
        let request = DefinitionRequest {
            request_id,
            client_id: self.id,
            single,
            ids,
            params,
        };

        if !refresh || request.ids.is_empty() {
            return self.send_instrument_response(request.response(&store)?);
        }
        drop(store);
        self.refresh_definitions(request)
    }

    fn refresh_definitions(&self, request: DefinitionRequest) -> anyhow::Result<()> {
        let slot = Arc::clone(&self.request_slots)
            .try_acquire_owned()
            .context("instrument request admission exhausted")?;
        let source = self
            .instruments
            .as_ref()
            .context("missing instrument provider")?;
        let Provider::TBank(client) = &self.provider else {
            anyhow::bail!("T-Bank instrument provider required");
        };
        let provider = TBankInstrumentProvider::new(client.clone(), source.universe().clone());
        let definitions = Arc::clone(&self.definitions);
        let sender = self.sender.clone();
        let cancel = self.tasks.cancellation_token();
        self.tasks
            .spawn_named("tbank-instrument-request", async move {
                let _slot = slot;
                let result = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    result = provider.stage_refresh(Some(&request.ids), None) => result,
                };
                let result = result.and_then(|(items, pending)| {
                    let mut store = definitions
                        .lock()
                        .map_err(|_| anyhow::anyhow!("instrument store poisoned"))?;
                    anyhow::ensure!(
                        !cancel.is_cancelled() && !sender.is_closed(),
                        "instrument request cancelled"
                    );
                    crate::provider::validate_refresh(&store, items.get_all().values())?;
                    let response = request.response(&items)?;
                    pending.commit(provider.universe())?;

                    for item in items.get_all().values() {
                        store.add(item.clone());
                    }
                    // Queue while holding the same store lock as subscription publications.
                    sender
                        .send(completed_history(response))
                        .map_err(|_| anyhow::anyhow!("instrument receiver closed"))
                });

                if let Err(e) = result
                    && !cancel.is_cancelled()
                {
                    let _ = sender.send(DataEvent::RequestFailed(DataRequestFailed {
                        request_id: request.request_id,
                        reason: format!("T-Bank instrument refresh failed: {e:#}"),
                        response: None,
                    }));
                }
            })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_common::live::runner::set_data_event_sender;
    use nautilus_model::instruments::{Instrument, InstrumentAny};
    use serde_json::json;

    use super::*;
    use crate::provider::tests::listing;

    #[rstest::rstest]
    fn instrument_list_snapshot_validates_all_members_before_responding() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        set_data_event_sender(tx);
        let mut other = listing();
        other["ticker"] = json!("OTHER");
        other["uid"] = json!("second");
        other["positionUid"] = json!("position-two");
        let (universe, equities) =
            TBankInstrumentUniverse::from_shares(vec![listing(), other], 20_u64.into()).unwrap();
        let first = equities[0].id;
        let second = equities[1].id;
        let transport = TBankClient::new(Environment::Sandbox, "test-token".into(), 1).unwrap();
        let mut source = TBankInstrumentProvider::new(transport.clone(), universe);
        for item in equities {
            source.store_mut().add(InstrumentAny::Equity(item));
        }
        source.store_mut().set_initialized();
        let client_id = ClientId::from("TBANK");
        let mut client = RussianHistoryDataClient::new(
            client_id,
            Provider::TBank(transport),
            vec![],
            Some(source),
        )
        .unwrap();
        client.connected = true;
        let request = RequestInstrument::new(
            vec![second, first],
            None,
            None,
            Some(client_id),
            UUID4::new(),
            25_u64.into(),
            Some(
                serde_json::from_value(json!({"family":"share","refresh_instruments":false}))
                    .unwrap(),
            ),
        );
        client.request_instrument(request.clone()).unwrap();
        let DataEvent::ResponseEnvelope(envelope) = rx.try_recv().unwrap() else {
            panic!("missing response");
        };
        assert!(envelope.completed());
        let Some(DataResponse::Instruments(response)) = envelope.response() else {
            panic!("expected instrument collection");
        };
        assert_eq!(response.correlation_id, request.request_id);
        assert_eq!(response.params, request.params);
        assert_eq!(
            response.data.iter().map(Instrument::id).collect::<Vec<_>>(),
            request.instrument_ids
        );

        for invalid in [
            vec![],
            vec![first, first],
            vec![first, InstrumentId::from("OTHER-TQTF.MOEX")],
        ] {
            let mut query = request.clone();
            query.instrument_ids = invalid;
            assert!(client.request_instrument(query).is_err());
        }

        for params in [
            json!({"ticker":"SBER","refresh_instruments":true}),
            json!({"refresh_instruments":"true"}),
        ] {
            let mut query = request.clone();
            query.params = Some(serde_json::from_value(params).unwrap());
            assert!(client.request_instrument(query).is_err());
        }
        assert!(rx.try_recv().is_err());
        let empty = RequestInstruments::new(
            None,
            None,
            Some(client_id),
            None,
            UUID4::new(),
            25_u64.into(),
            Some(
                serde_json::from_value(json!({"family":"fund","refresh_instruments":true}))
                    .unwrap(),
            ),
        );
        client.request_instruments(empty).unwrap();
        let DataEvent::ResponseEnvelope(envelope) = rx.try_recv().unwrap() else {
            panic!("missing empty response");
        };
        assert!(
            matches!(envelope.response(), Some(DataResponse::Instruments(r)) if r.data.is_empty())
        );
    }
}

//! Point-in-time L2 requests backed by a single validated T-Bank book image.

use nautilus_core::UUID4;
use nautilus_model::orderbook::OrderBook;

use super::*;
use crate::market::MarketSnapshot;

#[derive(Clone, Copy, Debug)]
enum Format {
    Book,
    Depth,
    Deltas,
}

#[derive(Debug)]
pub(super) struct Read {
    format: Format,
    instrument: InstrumentId,
    client: Option<ClientId>,
    request_id: UUID4,
    depth: usize,
    params: Option<Params>,
}

impl TryFrom<RequestBookSnapshot> for Read {
    type Error = anyhow::Error;

    fn try_from(request: RequestBookSnapshot) -> anyhow::Result<Self> {
        anyhow::ensure!(
            request.params.is_none(),
            "provider-specific request params are unsupported"
        );
        Ok(Self {
            format: Format::Book,
            instrument: request.single_instrument_id()?,
            client: request.client_id,
            request_id: request.request_id,
            depth: request.depth.map_or(10, |n| n.get()),
            params: None,
        })
    }
}

impl TryFrom<RequestBookDepth> for Read {
    type Error = anyhow::Error;

    fn try_from(request: RequestBookDepth) -> anyhow::Result<Self> {
        anyhow::ensure!(
            request.start.is_none()
                && request.end.is_none()
                && request.limit.is_none_or(|n| n.get() == 1),
            "expected one current T-Bank depth image without historical bounds"
        );
        snapshot_params(request.params.as_ref(), false)?;
        Ok(Self {
            format: Format::Depth,
            instrument: request.single_instrument_id()?,
            client: request.client_id,
            request_id: request.request_id,
            depth: request.depth.map_or(10, |n| n.get()),
            params: request.params,
        })
    }
}

impl TryFrom<RequestBookDeltas> for Read {
    type Error = anyhow::Error;

    fn try_from(request: RequestBookDeltas) -> anyhow::Result<Self> {
        anyhow::ensure!(
            request.start.is_none() && request.end.is_none() && request.limit.is_none(),
            "a T-Bank L2 snapshot cannot be truncated or requested for historical bounds"
        );
        Ok(Self {
            format: Format::Deltas,
            instrument: request.single_instrument_id()?,
            client: request.client_id,
            request_id: request.request_id,
            depth: snapshot_params(request.params.as_ref(), true)?.unwrap_or(10),
            params: request.params,
        })
    }
}

fn snapshot_params(params: Option<&Params>, deltas: bool) -> anyhow::Result<Option<usize>> {
    let mut depth = None;

    for (key, value) in params.into_iter().flatten() {
        match key.as_str() {
            "schema" if value.as_str() == Some("mbp") => {}
            "depth" if deltas => {
                let levels = value.as_u64().context("expected integer snapshot depth")?;
                depth = Some(usize::try_from(levels)?);
            }
            "update_catalog" if value.as_bool() == Some(false) => {}
            _ => anyhow::bail!("unsupported book snapshot parameter: {key}"),
        }
    }
    Ok(depth)
}

impl Read {
    fn response(self, client: ClientId, snapshot: MarketSnapshot) -> anyhow::Result<DataEvent> {
        let id = self.instrument;
        let init = snapshot.depth.ts_init;
        anyhow::ensure!(
            id == snapshot.depth.instrument_id,
            "unexpected book instrument"
        );
        let response = match self.format {
            Format::Book => {
                let mut book = OrderBook::new(id, BookType::L2_MBP);
                book.apply_depth(&snapshot.depth)?;
                return Ok(DataEvent::Response(DataResponse::Book(BookResponse::new(
                    self.request_id,
                    client,
                    id,
                    book,
                    None,
                    None,
                    init,
                    self.params,
                ))));
            }
            Format::Depth => DataResponse::BookDepth(BookDepthResponse::new(
                self.request_id,
                client,
                id,
                vec![snapshot.depth],
                None,
                None,
                init,
                self.params,
            )),
            Format::Deltas => DataResponse::BookDeltas(BookDeltasResponse::new(
                self.request_id,
                client,
                id,
                snapshot.to_deltas()?.deltas,
                None,
                None,
                init,
                self.params,
            )),
        };
        Ok(completed_history(response))
    }
}

impl RussianHistoryDataClient {
    pub(super) fn request_current_book(&self, request: Read) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.connected && request.client.is_none_or(|id| id == self.id),
            "invalid market snapshot routing"
        );
        let slot = Arc::clone(&self.request_slots)
            .try_acquire_owned()
            .context("market request admission exhausted")?;
        anyhow::ensure!(
            (1..=50).contains(&request.depth),
            "snapshot depth must be 1..=50"
        );
        let Provider::TBank(client) = &self.provider else {
            anyhow::bail!("MOEX ISS current book is unsupported");
        };
        let mapping = self.market_mapping(request.instrument)?;
        let client = client.clone();
        let cancel = self.tasks.cancellation_token();
        let client_id = self.id;
        let request_id = request.request_id;

        self.spawn_request(
            request_id,
            Some("tbank-book-request"),
            |sender| async move {
                let _slot = slot;
                let result = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    result = client.order_book(&mapping, request.depth) => result,
                };

                if cancel.is_cancelled() {
                    return;
                }
                let event = result
                    .and_then(|image| request.response(client_id, image))
                    .unwrap_or_else(|e| {
                        DataEvent::RequestFailed(DataRequestFailed {
                            request_id,
                            reason: format!("T-Bank snapshot failed: {e:#}"),
                            response: None,
                        })
                    });

                if sender.send(event).is_err() {
                    log::error!("market data receiver closed");
                }
            },
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use nautilus_model::{
        data::{BookOrder, OrderBookDeltas},
        enums::{BookAction, OrderSide, RecordFlag},
        types::{Price, Quantity},
    };
    use serde_json::json;

    use super::*;

    #[rstest::rstest]
    fn current_book_requests_reject_history_and_partial_snapshots() {
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let mut deltas =
            RequestBookDeltas::new(id, None, None, None, None, UUID4::new(), 5.into(), None);
        assert_eq!(Read::try_from(deltas.clone()).unwrap().depth, 10);
        deltas.limit = NonZeroUsize::new(1);
        assert!(Read::try_from(deltas.clone()).is_err());
        deltas.limit = None;
        deltas.end = Some(Timestamp::UNIX_EPOCH);
        assert!(Read::try_from(deltas.clone()).is_err());
        deltas.end = None;
        for params in [
            json!({"schema":"bbo"}),
            json!({"depth":-1}),
            json!({"depth":"10"}),
            json!({"update_catalog":true}),
            json!({"unknown":true}),
        ] {
            deltas.params = Some(serde_json::from_value(params).unwrap());
            assert!(Read::try_from(deltas.clone()).is_err());
        }
        let mut depth = RequestBookDepth::new(
            id,
            None,
            None,
            NonZeroUsize::new(1),
            NonZeroUsize::new(20),
            None,
            UUID4::new(),
            6.into(),
            None,
        );
        assert_eq!(Read::try_from(depth.clone()).unwrap().depth, 20);
        depth.limit = NonZeroUsize::new(2);
        assert!(Read::try_from(depth.clone()).is_err());
        depth.limit = None;
        depth.start = Some(Timestamp::UNIX_EPOCH);
        assert!(Read::try_from(depth.clone()).is_err());
        depth.start = None;
        depth.params = Some(serde_json::from_value(json!({"depth":10})).unwrap());
        assert!(Read::try_from(depth).is_err());
    }

    #[rstest::rstest]
    fn current_book_depth_and_deltas_rebuild_the_same_native_book() {
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let client = ClientId::from("TBANK");
        let mapping = MarketMapping {
            instrument: id,
            uid: "verified-uid".into(),
            price_precision: 2,
            size_precision: 0,
            lot_size: 10,
        };
        let order =
            |side, price: &str| BookOrder::new(side, Price::from(price), Quantity::from(30), 0);
        let mut replay = OrderBook::new(id, BookType::L2_MBP);

        for (at, bids, asks) in [
            (
                10_u64,
                vec![order(OrderSide::Buy, "99.00")],
                vec![order(OrderSide::Sell, "100.00")],
            ),
            (11, vec![], vec![order(OrderSide::Sell, "101.00")]),
            (12, vec![order(OrderSide::Buy, "98.00")], vec![]),
            (13, vec![], vec![]),
        ] {
            let count = bids.len() + asks.len();
            let image = crate::market::native_snapshot(
                &mapping,
                bids,
                asks,
                10,
                at.into(),
                (at + 3).into(),
            )
            .unwrap();
            let root = UUID4::new();
            let depth = RequestBookDepth::new(
                id,
                None,
                None,
                None,
                None,
                Some(client),
                root,
                1.into(),
                None,
            );
            let DataEvent::ResponseEnvelope(envelope) = Read::try_from(depth)
                .unwrap()
                .response(client, image.clone())
                .unwrap()
            else {
                panic!("missing depth response");
            };
            assert!(envelope.completed());
            let Some(DataResponse::BookDepth(r)) = envelope.response() else {
                panic!("missing depth");
            };
            assert_eq!(r.data.len(), 1);
            assert_eq!(r.correlation_id, root);
            let mut expected = OrderBook::new(id, BookType::L2_MBP);
            expected.apply_depth(&r.data[0]).unwrap();

            let params = Some(serde_json::from_value(json!({"schema":"mbp","depth":10})).unwrap());
            let deltas = RequestBookDeltas::new(
                id,
                None,
                None,
                None,
                Some(client),
                root,
                1.into(),
                params.clone(),
            );
            let DataEvent::ResponseEnvelope(envelope) = Read::try_from(deltas)
                .unwrap()
                .response(client, image)
                .unwrap()
            else {
                panic!("missing delta response");
            };
            assert!(envelope.completed());
            let Some(DataResponse::BookDeltas(r)) = envelope.response() else {
                panic!("missing deltas");
            };
            assert_eq!(r.correlation_id, root);
            assert_eq!(r.params, params);
            assert_eq!(r.data.len(), count + 1);
            assert_eq!(r.data[0].action, BookAction::Clear);
            for (index, delta) in r.data.iter().enumerate() {
                assert!(RecordFlag::F_SNAPSHOT.matches(delta.flags));
                assert_eq!(RecordFlag::F_LAST.matches(delta.flags), index == count);
                assert_eq!(delta.ts_event.as_u64(), at);
                assert_eq!(delta.ts_init.as_u64(), at + 3);
                assert_eq!(delta.sequence, 0);
            }
            replay
                .apply_deltas(&OrderBookDeltas::new(id, r.data.to_vec()))
                .unwrap();
            assert_eq!(replay.bids_as_map(None), expected.bids_as_map(None));
            assert_eq!(replay.asks_as_map(None), expected.asks_as_map(None));
        }
    }
}

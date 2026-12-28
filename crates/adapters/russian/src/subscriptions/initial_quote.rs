//! Optional first exchange quote for a quiet subscription.

use std::num::NonZeroU64;

use nautilus_core::UnixNanos;

use crate::{
    grpc::BookStream,
    market::{MarketMapping, MarketSnapshot},
    tbank::TBankClient,
};

pub(super) async fn read_window(
    stream: &mut BookStream,
    client: &TBankClient,
    mapping: &MarketMapping,
    opened: UnixNanos,
    limit: Option<NonZeroU64>,
    publish: impl FnOnce(MarketSnapshot) -> anyhow::Result<()>,
) -> anyhow::Result<Option<MarketSnapshot>> {
    let Some(limit) = limit else {
        return stream.read_window(true, None).await;
    };
    let (ack, acknowledged) = tokio::sync::oneshot::channel();
    let initial = async {
        acknowledged.await.ok()?;

        match client.order_book(mapping, 1).await {
            Ok(book) => eligible(book, opened, limit),
            Err(e) => {
                log::warn!(
                    "Initial T-Bank quote unavailable for {}: {e}",
                    mapping.instrument
                );
                None
            }
        }
    };
    first_window(stream.read_window(true, Some(ack)), initial, publish).await
}

// Keep the original stream deadline and pending read alive after REST completion.
// A ready stream image, protocol failure or timeout always wins the race.
async fn first_window(
    read: impl Future<Output = anyhow::Result<Option<MarketSnapshot>>>,
    initial: impl Future<Output = Option<MarketSnapshot>>,
    publish: impl FnOnce(MarketSnapshot) -> anyhow::Result<()>,
) -> anyhow::Result<Option<MarketSnapshot>> {
    tokio::pin!(read);
    tokio::select! {
        biased;
        result = &mut read => return result,
        image = initial => {
            if let Some(image) = image {
                publish(image)?;
            }
        }
    }
    read.await
}

fn eligible(book: MarketSnapshot, opened: UnixNanos, limit: NonZeroU64) -> Option<MarketSnapshot> {
    // A newer REST observation could overtake a pending stream update.
    if book.quote.is_none() || book.depth.ts_event > opened || book.check_age(Some(limit)).is_err()
    {
        return None;
    }
    Some(book)
}

#[cfg(test)]
mod tests {
    use std::{future, sync::Mutex};

    use nautilus_common::{live::sender::EventSender, messages::DataEvent};
    use nautilus_model::{
        data::{BookOrder, Data},
        enums::OrderSide,
        identifiers::InstrumentId,
        types::{Price, Quantity},
    };
    use nautilus_network::SocketStateSink;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        market::native_snapshot,
        subscriptions::{Consumer, Publication, publish},
    };

    fn image(event: u64, received: u64, two_sided: bool) -> MarketSnapshot {
        let mapping = MarketMapping {
            instrument: InstrumentId::from("SBER-TQBR.MOEX"),
            uid: "uid".into(),
            price_precision: 2,
            size_precision: 0,
            lot_size: 10,
        };
        let level =
            |side, price: &str| BookOrder::new(side, Price::from(price), Quantity::from(10), 0);
        native_snapshot(
            &mapping,
            vec![level(OrderSide::Buy, "99.00")],
            two_sided
                .then(|| level(OrderSide::Sell, "100.00"))
                .into_iter()
                .collect(),
            1,
            event.into(),
            received.into(),
        )
        .unwrap()
    }

    #[rstest::rstest]
    fn initial_quote_requires_both_sides_and_cannot_overtake_the_stream() {
        let limit = NonZeroU64::new(5).unwrap();
        assert!(eligible(image(10, 15, true), 10.into(), limit).is_some());
        assert!(eligible(image(10, 16, true), 11.into(), limit).is_none());
        assert!(eligible(image(10, 15, false), 11.into(), limit).is_none());
        assert!(eligible(image(12, 15, true), 11.into(), limit).is_none());
    }

    #[tokio::test]
    async fn ready_stream_or_error_preempts_the_initial_quote() {
        for failed in [false, true] {
            let read = async {
                anyhow::ensure!(!failed, "invalid acknowledgement");
                Ok(Some(image(11, 12, true)))
            };
            let result = first_window(read, async { panic!("unexpected REST read") }, |_| {
                panic!("unexpected REST publication")
            })
            .await;

            if failed {
                assert!(result.is_err());
            } else {
                assert_eq!(
                    result.unwrap().unwrap().depth.ts_event,
                    UnixNanos::from(11_u64)
                );
            }
        }
    }

    #[tokio::test]
    async fn initial_quote_preserves_event_time_and_deduplicates_first_stream_image() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sender = EventSender::new(tx);
        let cancel = CancellationToken::new();
        let publication = Mutex::new(Publication::new(SocketStateSink::new(|_| {})));
        let mut last = None;
        let mut send = |book| {
            publish(
                book,
                &mut last,
                Consumer::Quote,
                &sender,
                &publication,
                &cancel,
            )
        };
        let (tx, ready) = tokio::sync::oneshot::channel();
        let read = async {
            ready.await.unwrap();
            Ok(Some(image(10, 20, true)))
        };
        let first = first_window(read, future::ready(Some(image(10, 15, true))), |book| {
            send(book)?;
            tx.send(()).unwrap();
            Ok(())
        })
        .await
        .unwrap()
        .unwrap();
        send(first).unwrap();
        let DataEvent::Data(Data::Quote(quote)) =
            rx.try_recv().unwrap().dispatch(std::convert::identity)
        else {
            panic!("expected an initial quote");
        };
        assert_eq!(quote.ts_event, UnixNanos::from(10_u64));
        assert_eq!(quote.ts_init, UnixNanos::from(15_u64));
        assert!(rx.try_recv().is_err());
        assert!(send(image(9, 20, true)).is_err());
        send(image(11, 21, true)).unwrap();
        assert!(matches!(
            rx.try_recv().unwrap().dispatch(std::convert::identity),
            DataEvent::Data(Data::Quote(_))
        ));
        cancel.cancel();
        send(image(12, 22, true)).unwrap();
        assert!(rx.try_recv().is_err());
    }
}

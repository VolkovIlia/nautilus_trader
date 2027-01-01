//! Sample the native order book after complete exchange-time buckets.
use std::collections::HashMap;

use anyhow::Context;
use jiff::civil::Date;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{BookOrder, OrderBookDelta, OrderBookDepth, QuoteTick, TradeTick},
    enums::{BookAction, BookType, OrderSide, RecordFlag},
    identifiers::InstrumentId,
    orderbook::{BookLevel, OrderBook},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

use super::{Action, Row, decode};

/// Sampling policy for one Moscow trading day.
#[derive(Clone, Copy, Debug)]
pub struct FullOrderLogSampling {
    /// Bucket length in seconds, aligned to the Unix epoch (1 to 3600).
    pub interval_secs: u32,
    /// Maximum number of price levels on each side (1 to 50).
    pub levels: usize,
    /// Modeled delay after a print or the end of a sampled bucket.
    pub assumed_delay_ns: u64,
    /// Permit prints larger than displayed size, removing only the visible order.
    pub allow_excess_executions: bool,
}

/// Paired prints and sampled visible liquidity. Session completeness is unverified.
#[derive(Debug)]
pub struct FullOrderLog {
    /// One trade per exchange print.
    pub trades: Vec<TradeTick>,
    /// Depth from nonempty, completed time buckets, including one-sided books.
    pub depths: Vec<OrderBookDepth>,
    /// Best prices and aggregated sizes when both sides were present.
    pub quotes: Vec<QuoteTick>,
    /// Execution rows larger than their remaining visible order.
    pub excess_executions: usize,
}

/// Replay one instrument's session through a native L3 book.
///
/// A later event must establish that a bucket has closed. Empty intervals and the
/// final incomplete interval are omitted. Snapshots carry the last exchange row's
/// sequence (zero for FORTS) and time. Their availability is the bucket end plus the modeled delay.
/// Market orders consume liquidity without posting a zero-price level.
///
/// # Errors
///
/// Returns an error if the log is inconsistent, timestamps regress, a sampled
/// book is crossed or locked, or an excess execution violates the sampling policy.
pub fn full_order_log(
    archive: &[u8],
    instrument_id: InstrumentId,
    day: Date,
    price_increment: Price,
    sampling: FullOrderLogSampling,
) -> anyhow::Result<FullOrderLog> {
    replay_log(archive, instrument_id, day, price_increment, sampling, None)
}

/// Replay a single session and retain every displayed L3 order change.
///
/// The sequence is a local, one-based visible change index. The final change
/// at each exchange timestamp carries `F_LAST`. Zero-price market orders never
/// enter the book. Feed delay applies to the actual change, not the sample end.
///
/// # Errors
///
/// Returns an error if the log is inconsistent, execution exceeds size or time overflows.
pub fn full_order_log_l3(
    archive: &[u8],
    instrument_id: InstrumentId,
    day: Date,
    price_increment: Price,
    sampling: FullOrderLogSampling,
) -> anyhow::Result<(FullOrderLog, Vec<OrderBookDelta>)> {
    anyhow::ensure!(
        !sampling.allow_excess_executions,
        "L3 requires strict execution sizes"
    );
    let mut deltas = Vec::new();
    let result = replay_log(
        archive,
        instrument_id,
        day,
        price_increment,
        sampling,
        Some(&mut deltas),
    )?;
    let last = deltas.last_mut().context("missing displayed orders")?;
    last.flags = RecordFlag::F_LAST as u8;
    Ok((result, deltas))
}

fn replay_log(
    archive: &[u8],
    instrument_id: InstrumentId,
    day: Date,
    price_increment: Price,
    sampling: FullOrderLogSampling,
    deltas: Option<&mut Vec<OrderBookDelta>>,
) -> anyhow::Result<FullOrderLog> {
    anyhow::ensure!(
        (1..=3600).contains(&sampling.interval_secs),
        "invalid sample interval"
    );
    anyhow::ensure!((1..=50).contains(&sampling.levels), "invalid depth limit");
    let mut replay = Replay {
        deltas,
        book: OrderBook::new(instrument_id, BookType::L3_MBO),
        active: HashMap::new(),
        sampling,
        precision: price_increment.precision,
        last: None,
        result: FullOrderLog {
            trades: Vec::new(),
            depths: Vec::new(),
            quotes: Vec::new(),
            excess_executions: 0,
        },
    };
    replay.result.trades = decode(
        archive,
        instrument_id,
        day,
        price_increment,
        sampling.assumed_delay_ns,
        |row| replay.apply(row),
    )?;
    Ok(replay.result)
}

struct Replay<'a> {
    deltas: Option<&'a mut Vec<OrderBookDelta>>,
    book: OrderBook,
    active: HashMap<u64, BookOrder>,
    sampling: FullOrderLogSampling,
    precision: u8,
    last: Option<(u64, u64)>,
    result: FullOrderLog,
}

impl Replay<'_> {
    fn record(
        &mut self,
        action: BookAction,
        order: BookOrder,
        event: UnixNanos,
    ) -> anyhow::Result<()> {
        if let Some(deltas) = &mut self.deltas {
            if let Some(last) = deltas.last_mut()
                && last.ts_event != event
            {
                last.flags = RecordFlag::F_LAST as u8;
            }
            let init = event
                .as_u64()
                .checked_add(self.sampling.assumed_delay_ns)
                .context("delay overflow")?;
            deltas.push(OrderBookDelta::new_checked(
                self.book.instrument_id,
                action,
                order,
                0,
                u64::try_from(deltas.len())? + 1,
                event,
                init.into(),
            )?);
        }
        Ok(())
    }

    fn apply(&mut self, row: &Row) -> anyhow::Result<()> {
        if let Some((time, sequence)) = self.last {
            anyhow::ensure!(row.time >= time, "unordered order log");
            let period = u64::from(self.sampling.interval_secs) * 1_000_000_000;
            if row.time / period != time / period {
                let end = (time / period + 1)
                    .checked_mul(period)
                    .context("bucket overflow")?;
                let init = end
                    .checked_add(self.sampling.assumed_delay_ns)
                    .context("delay overflow")?;
                self.snapshot(time.into(), init.into(), sequence)?;
            }
        }
        self.last = Some((row.time, row.sequence));
        let side = if row.buy {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let price = Price::from_decimal_dp(row.limit, self.precision)?;
        let volume = Decimal::from(row.volume);
        let event = UnixNanos::from(row.time);

        if matches!(row.action, Action::Add) {
            let size = Quantity::from_decimal_dp(volume, 0)?;
            let order = BookOrder::new(side, price, size, row.order);
            anyhow::ensure!(
                self.active.insert(row.order, order).is_none(),
                "duplicate active order"
            );

            if !price.is_zero() {
                self.book.add(order, 0, row.sequence, event);
                self.record(BookAction::Add, order, event)?;
            }
            return Ok(());
        }
        let order = self.active.get_mut(&row.order).context("unknown order")?;
        anyhow::ensure!(
            order.price == price && order.side == Some(side),
            "order identity changed"
        );
        let remaining = order.size.as_decimal();
        if matches!(row.action, Action::Cancel) {
            anyhow::ensure!(volume == remaining, "incorrect cancel volume");
        } else if volume > remaining {
            anyhow::ensure!(
                self.sampling.allow_excess_executions,
                "execution exceeds visible size"
            );
            self.result.excess_executions += 1;
        }

        if volume < remaining {
            order.size = Quantity::from_decimal_dp(remaining - volume, 0)?;
            if !price.is_zero() {
                let updated = *order;
                self.book.update(updated, 0, row.sequence, event);
                self.record(BookAction::Update, updated, event)?;
            }
        } else {
            if !price.is_zero() {
                let mut removed = *order;
                self.book.delete(removed, 0, row.sequence, event);
                removed.size = Quantity::zero(0);
                self.record(BookAction::Delete, removed, event)?;
            }
            self.active.remove(&row.order);
        }
        Ok(())
    }

    fn snapshot(&mut self, event: UnixNanos, init: UnixNanos, sequence: u64) -> anyhow::Result<()> {
        let levels = Some(self.sampling.levels);
        let (bids, bid_counts) = aggregate(self.book.bids(levels), OrderSide::Buy)?;
        let (asks, ask_counts) = aggregate(self.book.asks(levels), OrderSide::Sell)?;
        let id = self.book.instrument_id;

        if let (Some(bid), Some(ask)) = (bids.first(), asks.first()) {
            anyhow::ensure!(bid.price < ask.price, "crossed or locked snapshot");
            self.result.quotes.push(QuoteTick::new_checked(
                id, bid.price, ask.price, bid.size, ask.size, event, init,
            )?);
        }
        self.result.depths.push(OrderBookDepth::new_checked(
            id,
            bids,
            asks,
            bid_counts,
            ask_counts,
            RecordFlag::F_SNAPSHOT as u8 | RecordFlag::F_LAST as u8,
            sequence,
            event,
            init,
        )?);
        Ok(())
    }
}

fn aggregate<'a>(
    levels: impl Iterator<Item = &'a BookLevel>,
    side: OrderSide,
) -> anyhow::Result<(Vec<BookOrder>, Vec<u32>)> {
    let mut orders = Vec::new();
    let mut counts = Vec::new();

    for level in levels {
        let size = Quantity::from_decimal_dp(level.size_decimal(), 0)?;
        orders.push(BookOrder::new(side, level.price.value, size, 0));
        counts.push(u32::try_from(level.len())?);
    }
    Ok((orders, counts))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::moex::full_orders::HEADER;

    const ROWS: &str = "1,SBER,B,100000000,10,1,71.25,40,,
2,SBER,B,100000000,11,1,71.25,30,,
4,SBER,B,100000010,13,1,71.20,20,,
6,SBER,S,100000100,14,1,71.30,50,,
7,SBER,S,100001000,15,1,0,10,,
8,SBER,S,100001000,15,2,0,10,1729,71.25
9,SBER,B,100001000,10,2,71.25,10,1729,71.25
11,SBER,B,100002000,10,0,71.25,30,,
12,SBER,B,100002500,11,0,71.25,30,,
13,SBER,S,100005000,14,0,71.30,50,,
15,SBER,B,100006000,13,0,71.20,20,,";

    fn sample(rows: &str, allow: bool) -> anyhow::Result<FullOrderLog> {
        full_order_log(
            format!("{HEADER}\n{rows}").as_bytes(),
            InstrumentId::from("SBER-TQBR.MOEX"),
            jiff::civil::date(2014, 9, 1),
            Price::from("0.01"),
            FullOrderLogSampling {
                interval_secs: 1,
                levels: 1,
                assumed_delay_ns: 127,
                allow_excess_executions: allow,
            },
        )
    }

    #[rstest]
    fn l3_changes_keep_exchange_identity_volume_and_batch_end() {
        let sampling = FullOrderLogSampling {
            interval_secs: 1,
            levels: 1,
            assumed_delay_ns: 127,
            allow_excess_executions: false,
        };
        let (log, changes) = full_order_log_l3(
            format!("{HEADER}\n{ROWS}").as_bytes(),
            InstrumentId::from("SBER-TQBR.MOEX"),
            jiff::civil::date(2014, 9, 1),
            Price::from("0.01"),
            sampling,
        )
        .unwrap();
        assert_eq!(log.trades.len(), 1);
        assert_eq!(changes.len(), 9);
        assert_eq!(changes[0].flags, 0);
        assert_eq!(changes[1].flags, RecordFlag::F_LAST as u8);
        assert_eq!(changes[4].action, BookAction::Update);
        assert_eq!(changes[4].order.order_id, 10);
        assert_eq!(changes[4].order.size, Quantity::from(30_u64));
        assert_eq!(changes[5].action, BookAction::Delete);
        assert!(changes[5].order.size.is_zero());
        assert_eq!(changes[8].flags, RecordFlag::F_LAST as u8);
        for (i, delta) in changes.iter().enumerate() {
            assert_eq!(delta.sequence, i as u64 + 1);
            assert_eq!(delta.ts_init.as_u64(), delta.ts_event.as_u64() + 127);
            assert_ne!(delta.order.order_id, 15);
        }
    }

    #[rstest]
    fn aggregates_visible_orders_on_completed_buckets() {
        let log = sample(ROWS, false).unwrap();
        assert_eq!(log.excess_executions, 0);
        assert_eq!(log.trades.len(), 1);
        assert_eq!(log.quotes.len(), 3);
        assert_eq!(log.depths.len(), 4);
        let first = &log.depths[0];
        assert_eq!(first.ts_event.as_u64(), 1_409_551_200_100_000_000);
        assert_eq!(first.ts_init.as_u64(), 1_409_551_201_000_000_127);
        assert_eq!(first.sequence, 6);
        assert_eq!(first.bids.len(), 1);
        assert_eq!(first.bid_counts[0], 2);
        assert_eq!(first.bids[0].size.to_string(), "70");
        assert_eq!(log.quotes[0].bid_size, first.bids[0].size);
        assert_eq!(log.quotes[0].ts_init, first.ts_init);
        assert_eq!(log.depths[1].sequence, 9);
        assert_eq!(log.depths[1].bids[0].size.to_string(), "60");
        assert_eq!(log.depths[1].asks[0].price.to_string(), "71.30");
        assert_eq!(log.depths[2].bids[0].price.to_string(), "71.20");
        assert_eq!(log.depths[2].bid_counts[0], 1);
        assert_eq!(log.depths[3].sequence, 13);
        assert!(log.depths[3].asks.is_empty());
    }

    #[rstest]
    fn excess_execution_requires_explicit_consent_and_never_adds_liquidity() {
        let rows = ROWS
            .replace("71.25,40,,", "71.25,5,,")
            .replace("11,SBER,B,100002000,10,0,71.25,30,,\n", "");
        assert!(sample(&rows, false).is_err());
        let log = sample(&rows, true).unwrap();
        assert_eq!(log.excess_executions, 1);
        assert_eq!(log.trades[0].size.to_string(), "10");
        assert_eq!(log.depths[1].bids[0].size.to_string(), "30");
        assert_eq!(log.depths[1].bid_counts[0], 1);
    }

    #[rstest]
    #[case("100002500", "100001999")]
    #[case("100000000,11", "100000000,10")]
    #[case("100002000,10", "100002000,12")]
    #[case("100002000,10,0,71.25,30", "100002000,10,0,71.25,29")]
    #[case("100002000,10,0,71.25", "100002000,10,0,71.24")]
    #[case("B,100002000", "S,100002000")]
    #[case("71.30", "71.25")]
    #[case("71.30", "71.15")]
    fn rejects_inconsistent_books_even_in_visible_only_mode(
        #[case] before: &str,
        #[case] after: &str,
    ) {
        assert!(sample(&ROWS.replace(before, after), true).is_err());
    }
}

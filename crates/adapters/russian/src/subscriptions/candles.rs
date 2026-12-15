//! Reconcile closed exchange bars against a bounded historical window.
//! Only a fully validated interval may advance the live publication cursor.

use std::sync::Arc;

use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::{Params, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{data::Bar, financial::TermsBook};

use crate::{BarMapping, calendar::HistoricalCalendar, tbank::TBankClient};

// One exchange-only GetCandles window, including any overlap.
const MAX_WINDOW_NS: u64 = 43_200_000_000_000;
// Allow a published week of sessions and closures, with two extra calls
// for dated term changes. The broker still receives at most 12h per call.
const SCHEDULED_WINDOW_NS: u64 = 14 * MAX_WINDOW_NS;
const SCHEDULED_REQUESTS: usize = 16;

// Unsubscribe retains the original subscription params even after the
// cursor has aged out. Releasing a feed validates shape only.
pub(crate) fn cursor(params: Option<&Params>) -> anyhow::Result<Option<u64>> {
    let Some(params) = params else {
        return Ok(None);
    };
    anyhow::ensure!(
        params.keys().all(|key| key == "start_ns"),
        "unsupported candle parameters"
    );
    let Some(value) = params.get("start_ns").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let start = value
        .as_u64()
        .context("expected an unsigned candle start_ns")?;
    anyhow::ensure!(start > 0, "invalid zero candle start_ns");
    Ok(Some(start))
}

pub(crate) fn resume_start(
    params: Option<&Params>,
    now: UnixNanos,
    calendar: Option<&HistoricalCalendar>,
) -> anyhow::Result<Option<UnixNanos>> {
    let Some(start) = cursor(params)? else {
        return Ok(None);
    };
    anyhow::ensure!(
        start <= now.as_u64()
            && (now.as_u64() - start < MAX_WINDOW_NS
                || calendar.is_some_and(|schedule| start > schedule.from.as_u64()
                    && now <= schedule.to
                    && now.as_u64() - start < SCHEDULED_WINDOW_NS)),
        "candle start_ns outside the live recovery window"
    );
    Ok(Some(start.into()))
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Recovery {
    pub(crate) start: Option<UnixNanos>,
    pub(crate) terms: Option<Arc<TermsBook>>,
    pub(crate) calendar: Option<HistoricalCalendar>,
}

#[derive(Debug)]
struct Window {
    from: u64,
    to: u64,
    step: u64,
    anchor: Option<Bar>,
}

impl Window {
    fn plan(
        mapping: BarMapping,
        start: Option<UnixNanos>,
        previous: Option<Bar>,
        current: &Bar,
        reconnect: bool,
        calendar: Option<&HistoricalCalendar>,
    ) -> anyhow::Result<Option<Self>> {
        let step = u64::try_from(mapping.minutes()?)?
            .checked_mul(60_000_000_000)
            .context("candle interval overflow")?;
        let close = current.ts_event.as_u64();
        let to = close.checked_sub(step).context("invalid candle close")?;
        let from = if let Some(last) = previous {
            let at = last.ts_event.as_u64();
            anyhow::ensure!(
                at <= to && (to - at).is_multiple_of(step),
                "overlapping or unaligned candle"
            );

            if at == to && !reconnect {
                return Ok(None);
            }
            at.checked_sub(step).context("invalid overlap start")?
        } else if let Some(start) = start {
            // start_ns is inclusive. Use the actual exchange grid, including
            // sessions whose multi-hour bars do not start on an epoch boundary.
            let distance = close
                .checked_sub(start.as_u64())
                .context("candle precedes resume point")?;
            let slots = distance / step;
            if slots == 0 {
                return Ok(None);
            }
            to.checked_sub(slots * step)
                .context("invalid resume start")?
        } else {
            return Ok(None);
        };

        if let Some(schedule) = calendar {
            anyhow::ensure!(
                mapping.bar_type.instrument_id() == schedule.instrument
                    && schedule.from.as_u64() <= from
                    && to <= schedule.to.as_u64(),
                "calendar does not cover candle repair"
            );
            anyhow::ensure!(
                to - from <= SCHEDULED_WINDOW_NS,
                "scheduled candle repair exceeds one week"
            );
        } else {
            anyhow::ensure!(
                to - from <= MAX_WINDOW_NS,
                "candle repair window exceeds 12 hours"
            );
        }
        Ok(Some(Self {
            from,
            to,
            step,
            anchor: previous,
        }))
    }

    fn verify(
        &self,
        mapping: BarMapping,
        calendar: Option<&HistoricalCalendar>,
        mut rows: Vec<Bar>,
        now: UnixNanos,
    ) -> anyhow::Result<Vec<Bar>> {
        crate::common::ordered(&rows)?;

        for bar in &rows {
            let at = bar.ts_event.as_u64();
            anyhow::ensure!(
                bar.bar_type == mapping.bar_type
                    && self.from < at
                    && at <= self.to
                    && (self.to - at).is_multiple_of(self.step)
                    && bar.ts_event <= bar.ts_init
                    && bar.ts_init <= now,
                "invalid repair candle"
            );
        }

        if let Some(calendar) = calendar {
            let report = calendar.assess(
                mapping,
                &calendar.board,
                self.from.into(),
                self.to.into(),
                now,
                &rows,
            )?;
            anyhow::ensure!(
                report.missing_full_slots.is_empty()
                    && report.outside_session.is_empty()
                    && report.partial_or_unaligned.is_empty(),
                "candle repair inconsistent with trading sessions"
            );
        } else {
            anyhow::ensure!(
                u64::try_from(rows.len())? == (self.to - self.from) / self.step,
                "incomplete candle repair without verified session coverage"
            );
        }

        if let Some(anchor) = self.anchor {
            let first = rows.first().context("missing overlap candle")?;
            anyhow::ensure!(
                same_bar(&anchor, first),
                "candle history conflicts with published bar"
            );
            rows.remove(0);
        }
        Ok(rows)
    }
}

pub(super) fn same_bar(a: &Bar, b: &Bar) -> bool {
    a.bar_type == b.bar_type
        && a.ts_event == b.ts_event
        && a.open == b.open
        && a.high == b.high
        && a.low == b.low
        && a.close == b.close
        && a.volume == b.volume
}

impl Recovery {
    pub(super) async fn reconcile(
        &self,
        client: &TBankClient,
        mapping: BarMapping,
        uid: &str,
        previous: Option<Bar>,
        current: &mut Bar,
        reconnect: bool,
    ) -> anyhow::Result<Vec<Bar>> {
        let Some(window) = Window::plan(
            mapping,
            self.start,
            previous,
            current,
            reconnect,
            self.calendar.as_ref(),
        )?
        else {
            return Ok(Vec::new());
        };
        let from = Timestamp::from_nanosecond(i128::from(window.from))?;
        let to = Timestamp::from_nanosecond(i128::from(window.to))?;
        let budget = if let Some(schedule) = &self.calendar {
            schedule.validate_schedule(get_atomic_clock_realtime().get_time_ns())?;
            SCHEDULED_REQUESTS
        } else {
            1
        };
        let rows = if let Some(book) = &self.terms {
            client
                .dated_history(uid, mapping, book, from, to, budget)
                .await?
                .into_iter()
                .flat_map(|(_, segment)| segment.bars)
                .collect()
        } else {
            client.bars_range(uid, mapping, from, to, budget).await?
        };
        let now = get_atomic_clock_realtime().get_time_ns();
        let repaired = window.verify(mapping, self.calendar.as_ref(), rows, now)?;
        // The pending live bar only becomes usable after reconciliation.
        current.ts_init = now.max(current.ts_init);
        log::info!(
            "T-Bank reconciled {} closed bars for {}",
            repaired.len(),
            mapping.bar_type
        );
        Ok(repaired)
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal::Decimal;
    use serde_json::json;

    use super::*;
    use crate::calendar::TradingSession;

    const STEP: u64 = 60_000_000_000;

    fn mapping() -> BarMapping {
        BarMapping {
            bar_type: "SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap(),
            price_precision: 2,
            size_precision: 0,
            volume_multiplier: Decimal::from(10),
        }
    }

    fn bar(slot: u64) -> Bar {
        mapping()
            .convert(
                [Decimal::from(123); 4],
                Decimal::from(7),
                Timestamp::from_nanosecond(i128::from(STEP * slot)).unwrap(),
                (STEP * slot + 1).into(),
            )
            .unwrap()
    }

    #[rstest::rstest]
    fn catalog_cursor_is_an_inclusive_lower_bound_on_bar_close() {
        let now = UnixNanos::from(12 * STEP);
        let params = |value| Params::new([("start_ns".to_owned(), value)].into_iter().collect());
        assert_eq!(resume_start(None, now, None).unwrap(), None);
        assert_eq!(
            resume_start(Some(&params(json!(null))), now, None).unwrap(),
            None
        );

        for value in [
            json!(-1),
            json!(0),
            json!(12 * STEP + 1),
            json!("5"),
            json!(1.5),
        ] {
            assert!(resume_start(Some(&params(value)), now, None).is_err());
        }
        let retained = params(json!(1));
        assert_eq!(cursor(Some(&retained)).unwrap(), Some(1));
        assert!(resume_start(Some(&retained), (MAX_WINDOW_NS + 1).into(), None).is_err());
        let start = resume_start(Some(&params(json!(STEP * 8 + 1))), now, None).unwrap();
        let range = Window::plan(mapping(), start, None, &bar(12), false, None)
            .unwrap()
            .unwrap();
        assert_eq!(range.from, 8 * STEP);
        assert_eq!(range.to, 11 * STEP);
        let exact = Window::plan(
            mapping(),
            Some((STEP * 8).into()),
            None,
            &bar(12),
            false,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(exact.from, 7 * STEP);
        assert!(
            Window::plan(
                mapping(),
                Some((STEP * 11 + 1).into()),
                None,
                &bar(12),
                false,
                None
            )
            .unwrap()
            .is_none()
        );
        assert!(Window::plan(mapping(), Some(STEP.into()), None, &bar(724), false, None).is_err());
    }

    #[rstest::rstest]
    fn published_weekend_repairs_only_verified_trading_slots() {
        let session = |open: u64, close: u64| TradingSession {
            open: (open * STEP).into(),
            close: (close * STEP).into(),
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
        };
        let calendar = HistoricalCalendar {
            instrument: mapping().bar_type.instrument_id(),
            board: "TQBR".into(),
            from: STEP.into(),
            to: (4400 * STEP).into(),
            sessions: vec![session(1, 3), session(4321, 4400)],
        };
        let now = UnixNanos::from(4325 * STEP);
        let params = Params::new(
            [("start_ns".to_owned(), json!(2 * STEP))]
                .into_iter()
                .collect(),
        );
        assert!(resume_start(Some(&params), now, None).is_err());
        assert_eq!(
            resume_start(Some(&params), now, Some(&calendar)).unwrap(),
            Some((2 * STEP).into())
        );
        let current = bar(4324);
        let range = Window::plan(
            mapping(),
            None,
            Some(bar(2)),
            &current,
            true,
            Some(&calendar),
        )
        .unwrap()
        .unwrap();
        let rows = vec![bar(2), bar(3), bar(4322), bar(4323)];
        assert_eq!(
            range
                .verify(mapping(), Some(&calendar), rows.clone(), now)
                .unwrap(),
            rows[1..]
        );
        let mut missing = rows.clone();
        missing.remove(1);
        assert!(
            range
                .verify(mapping(), Some(&calendar), missing, now)
                .is_err()
        );
        let mut unexpected = rows;
        unexpected.insert(2, bar(40));
        assert!(
            range
                .verify(mapping(), Some(&calendar), unexpected, now)
                .is_err()
        );
        assert!(Window::plan(mapping(), None, Some(bar(2)), &current, true, None).is_err());
        let mut short = calendar.clone();
        short.from = (2 * STEP).into();
        assert!(Window::plan(mapping(), None, Some(bar(2)), &current, true, Some(&short)).is_err());
        let mut long = calendar;
        long.to = (12000 * STEP).into();
        assert!(
            Window::plan(
                mapping(),
                None,
                Some(bar(2)),
                &bar(11000),
                true,
                Some(&long)
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    fn reconnect_requires_overlap_even_when_the_next_close_is_adjacent() {
        let last = bar(3);
        assert!(
            Window::plan(mapping(), None, Some(last), &bar(4), false, None)
                .unwrap()
                .is_none()
        );
        let range = Window::plan(mapping(), None, Some(last), &bar(4), true, None)
            .unwrap()
            .unwrap();
        let mut replay = last;
        replay.ts_init = (4 * STEP).into();
        assert!(same_bar(&last, &replay));
        assert!(
            range
                .verify(mapping(), None, vec![replay], replay.ts_init)
                .unwrap()
                .is_empty()
        );
        replay.volume = "80".parse().unwrap();
        assert!(!same_bar(&last, &replay));
        assert!(
            range
                .verify(mapping(), None, vec![replay], replay.ts_init)
                .is_err()
        );
        assert!(Window::plan(mapping(), None, Some(last), &bar(2), true, None).is_err());
    }

    #[rstest::rstest]
    fn gap_must_be_complete_ordered_and_anchored_before_publication() {
        let now = UnixNanos::from(6 * STEP);
        let range = Window::plan(mapping(), None, Some(bar(2)), &bar(6), false, None)
            .unwrap()
            .unwrap();
        let rows = vec![bar(2), bar(3), bar(4), bar(5)];
        let repaired = range.verify(mapping(), None, rows.clone(), now).unwrap();
        assert_eq!(repaired, rows[1..]);
        assert_eq!(repaired[0].volume.to_string(), "70");

        for error in 0..7 {
            let mut bad = rows.clone();

            match error {
                0 => {
                    bad.remove(1);
                }
                1 => bad.swap(1, 2),
                2 => bad[1] = bar(2),
                3 => bad[2].ts_event = (4 * STEP + 1).into(),
                4 => bad[0].close = "122.00".parse().unwrap(),
                5 => bad[2].ts_init = (6 * STEP + 1).into(),
                _ => bad[1].bar_type = "OTHER.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap(),
            }
            assert!(range.verify(mapping(), None, bad, now).is_err());
        }
    }

    #[rstest::rstest]
    fn reconnect_during_a_published_session_checks_only_elapsed_slots() {
        let now = UnixNanos::from(6 * STEP);
        let range = Window::plan(mapping(), None, Some(bar(2)), &bar(6), true, None)
            .unwrap()
            .unwrap();
        let mut schedule = HistoricalCalendar {
            instrument: mapping().bar_type.instrument_id(),
            board: "TQBR".to_owned(),
            from: STEP.into(),
            to: (9 * STEP).into(),
            sessions: vec![TradingSession {
                open: STEP.into(),
                close: (9 * STEP).into(),
                available_at: 1_u64.into(),
                source_sha256: "b".repeat(64),
            }],
        };
        let rows = vec![bar(2), bar(3), bar(4), bar(5)];
        assert_eq!(
            range
                .verify(mapping(), Some(&schedule), rows.clone(), now)
                .unwrap(),
            rows[1..]
        );
        assert!(
            range
                .verify(
                    mapping(),
                    Some(&schedule),
                    vec![bar(2), bar(4), bar(5)],
                    now
                )
                .is_err()
        );
        schedule.sessions[0].available_at = (7 * STEP).into();
        assert!(range.verify(mapping(), Some(&schedule), rows, now).is_err());
    }

    #[rstest::rstest]
    fn a_verified_break_needs_no_synthetic_bars() {
        let now = UnixNanos::from(6 * STEP);
        let range = Window::plan(mapping(), None, Some(bar(2)), &bar(6), false, None)
            .unwrap()
            .unwrap();
        let session = |open: u64, close: u64| TradingSession {
            open: (open * STEP).into(),
            close: (close * STEP).into(),
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
        };
        let calendar = HistoricalCalendar {
            instrument: mapping().bar_type.instrument_id(),
            board: "TQBR".to_owned(),
            from: STEP.into(),
            to: (5 * STEP).into(),
            sessions: vec![session(1, 2), session(4, 5)],
        };
        let rows = vec![bar(2), bar(5)];
        assert!(range.verify(mapping(), None, rows.clone(), now).is_err());
        assert_eq!(
            range.verify(mapping(), Some(&calendar), rows, now).unwrap(),
            vec![bar(5)]
        );
        assert!(
            range
                .verify(mapping(), Some(&calendar), vec![bar(2)], now)
                .is_err()
        );
        assert!(
            range
                .verify(
                    mapping(),
                    Some(&calendar),
                    vec![bar(2), bar(3), bar(5)],
                    now
                )
                .is_err()
        );
    }
}

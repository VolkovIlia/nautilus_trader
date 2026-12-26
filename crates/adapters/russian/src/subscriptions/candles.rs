//! Reconcile closed exchange bars against a bounded historical window.
//! Only a fully validated interval may advance the live publication cursor.

use std::sync::Arc;

use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::{Params, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{data::Bar, financial::TermsBook};

use crate::{
    BarMapping,
    calendar::HistoricalCalendar,
    common::same_bar,
    tbank::{DatedCandleWindow, TBankClient, dated_segments_on_grid},
};

// One exchange-only GetCandles window, including any overlap.
const MAX_WINDOW_NS: u64 = 43_200_000_000_000;
// A scheduled recovery is opt-in beyond the default week.
const DEFAULT_DAYS: u8 = 7;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Cursor {
    start: Option<u64>,
    pub(crate) days: Option<u8>,
}

impl Cursor {
    // Unsubscribe can carry an expired cursor. Check shape independently
    // of calendar coverage and age so callers can always release the feed.
    pub(crate) fn parse(params: Option<&Params>) -> anyhow::Result<Self> {
        let Some(params) = params else {
            return Ok(Self::default());
        };
        anyhow::ensure!(
            params
                .keys()
                .all(|key| key == "start_ns" || key == "recovery_days"),
            "unsupported candle parameters"
        );
        let days = params
            .get("recovery_days")
            .map(|value| {
                value
                    .as_u64()
                    .and_then(|n| u8::try_from(n).ok())
                    .filter(|n| (1..=31).contains(n))
                    .context("recovery_days must be an integer from 1 through 31")
            })
            .transpose()?;
        let start = params
            .get("start_ns")
            .filter(|v| !v.is_null())
            .map(|value| {
                value
                    .as_u64()
                    .filter(|n| *n > 0)
                    .context("expected a positive unsigned candle start_ns")
            })
            .transpose()?;
        Ok(Self { start, days })
    }

    pub(crate) fn resume_start(
        self,
        now: UnixNanos,
        calendar: Option<&HistoricalCalendar>,
    ) -> anyhow::Result<Option<UnixNanos>> {
        if self.days.is_some() {
            let schedule = calendar.context("recovery_days requires a published calendar")?;
            schedule.validate_schedule(now)?;
            anyhow::ensure!(
                schedule.from <= now
                    && now <= schedule.to
                    && self.start.is_none_or(|at| at > schedule.from.as_u64()),
                "calendar does not cover scheduled recovery"
            );
        }
        let Some(start) = self.start else {
            return Ok(None);
        };
        anyhow::ensure!(
            start <= now.as_u64()
                && (now.as_u64() - start < MAX_WINDOW_NS
                    || calendar.is_some_and(|schedule| start > schedule.from.as_u64()
                        && now <= schedule.to
                        && now.as_u64() - start
                            < scheduled_window(self.days.unwrap_or(DEFAULT_DAYS)))),
            "candle start_ns outside the live recovery window"
        );
        Ok(Some(start.into()))
    }
}

fn scheduled_window(days: u8) -> u64 {
    u64::from(days) * 2 * MAX_WINDOW_NS
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Recovery {
    pub(crate) start: Option<UnixNanos>,
    pub(crate) scheduled_days: Option<u8>,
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
        schedule: Option<(&HistoricalCalendar, u8)>,
    ) -> anyhow::Result<Option<Self>> {
        let step = u64::try_from(mapping.minutes()?)?
            .checked_mul(60_000_000_000)
            .context("candle interval overflow")?;
        let close = current.ts_event.as_u64();
        anyhow::ensure!(
            close.is_multiple_of(60_000_000_000),
            "exchange candle close is not on a minute boundary"
        );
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

        if let Some((schedule, days)) = schedule {
            anyhow::ensure!(
                mapping.bar_type.instrument_id() == schedule.instrument
                    && schedule.from.as_u64() <= from
                    && to <= schedule.to.as_u64(),
                "calendar does not cover candle repair"
            );
            anyhow::ensure!(
                to - from <= scheduled_window(days),
                "candle repair exceeds the scheduled recovery window"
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

    fn dated_terms(
        &self,
        mapping: BarMapping,
        book: &TermsBook,
        calendar: Option<&HistoricalCalendar>,
    ) -> anyhow::Result<Vec<DatedCandleWindow>> {
        let origin = Timestamp::from_nanosecond(i128::from(self.from))?;
        let ranges = match calendar {
            Some(schedule) => schedule.full_slot_ranges(
                self.from.into(),
                self.to.into(),
                self.step,
                self.from.into(),
            )?,
            None => vec![(self.from, self.to)],
        };
        let mut segments = Vec::new();

        for (start, end) in ranges {
            segments.extend(dated_segments_on_grid(
                mapping,
                book,
                Timestamp::from_nanosecond(i128::from(start))?,
                Timestamp::from_nanosecond(i128::from(end))?,
                origin,
            )?);
        }
        Ok(segments)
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
            let report = calendar.assess_on_grid(
                mapping,
                self.from.into(),
                self.to.into(),
                now,
                &rows,
                self.from.into(),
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

impl Recovery {
    fn check_live_session(&self, mapping: BarMapping, bar: &Bar) -> anyhow::Result<()> {
        if self.scheduled_days.is_none() {
            return Ok(());
        }
        let schedule = self
            .calendar
            .as_ref()
            .context("missing live candle calendar")?;
        let step = u64::try_from(mapping.minutes()?)?
            .checked_mul(60_000_000_000)
            .context("candle interval overflow")?;
        let open = bar
            .ts_event
            .as_u64()
            .checked_sub(step)
            .context("invalid candle close")?;
        // resume_start validated this immutable schedule before subscription.
        let index = schedule
            .sessions
            .partition_point(|s| s.close.as_u64() <= open);
        anyhow::ensure!(
            schedule.instrument == mapping.bar_type.instrument_id()
                && schedule.sessions.get(index).is_some_and(|session| {
                    session.open.as_u64() <= open
                        && bar.ts_event <= session.close
                        && session.available_at <= bar.ts_init
                }),
            "live candle outside published trading session"
        );
        Ok(())
    }

    pub(super) async fn reconcile(
        &self,
        client: &TBankClient,
        mapping: BarMapping,
        uid: &str,
        previous: Option<Bar>,
        current: &mut Bar,
        reconnect: bool,
    ) -> anyhow::Result<Vec<Bar>> {
        self.check_live_session(mapping, current)?;
        let Some(window) = Window::plan(
            mapping,
            self.start,
            previous,
            current,
            reconnect,
            self.calendar
                .as_ref()
                .map(|calendar| (calendar, self.scheduled_days.unwrap_or(DEFAULT_DAYS))),
        )?
        else {
            return Ok(Vec::new());
        };
        let from = Timestamp::from_nanosecond(i128::from(window.from))?;
        let to = Timestamp::from_nanosecond(i128::from(window.to))?;
        let budget = if let Some(schedule) = &self.calendar {
            schedule.validate_schedule(get_atomic_clock_realtime().get_time_ns())?;
            usize::from(self.scheduled_days.unwrap_or(DEFAULT_DAYS)) * 2
        } else {
            1
        };
        let segments = self
            .terms
            .as_deref()
            .map(|book| window.dated_terms(mapping, book, self.calendar.as_ref()))
            .transpose()?;
        let rows = client
            .repair_bars(uid, mapping, segments.as_deref(), from, to, budget)
            .await?;
        let now = get_atomic_clock_realtime().get_time_ns();
        let repaired = window.verify(mapping, self.calendar.as_ref(), rows, now)?;
        // The pending live bar only becomes usable after reconciliation.
        current.ts_init = get_atomic_clock_realtime()
            .get_time_ns()
            .max(now)
            .max(current.ts_init);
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
    fn scheduled_live_candle_requires_a_complete_published_slot() {
        let session = |open: u64, close: u64| TradingSession {
            open: open.into(),
            close: close.into(),
            available_at: 1_u64.into(),
            source_sha256: "b".repeat(64),
        };
        let mut recovery = Recovery {
            scheduled_days: Some(1),
            calendar: Some(HistoricalCalendar {
                instrument: mapping().bar_type.instrument_id(),
                board: "TQBR".into(),
                from: STEP.into(),
                to: (8 * STEP).into(),
                sessions: vec![session(STEP, 3 * STEP), session(4 * STEP + 1, 7 * STEP - 1)],
            }),
            ..Default::default()
        };

        for slot in [2, 3, 6] {
            recovery.check_live_session(mapping(), &bar(slot)).unwrap();
        }

        for slot in [1, 4, 5, 7, 8, 9] {
            assert!(recovery.check_live_session(mapping(), &bar(slot)).is_err());
        }
        recovery.calendar.as_mut().unwrap().sessions[0].available_at = (3 * STEP).into();
        assert!(recovery.check_live_session(mapping(), &bar(2)).is_err());
        recovery.scheduled_days = None;
        recovery.check_live_session(mapping(), &bar(9)).unwrap();
    }

    fn resume_start(
        params: Option<&Params>,
        now: UnixNanos,
        calendar: Option<&HistoricalCalendar>,
    ) -> anyhow::Result<Option<UnixNanos>> {
        Cursor::parse(params)?.resume_start(now, calendar)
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
        assert_eq!(Cursor::parse(Some(&retained)).unwrap().start, Some(1));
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
    #[case(2)]
    #[case(4)]
    fn shifted_candle_grid_verifies_breaks_and_overlap(#[case] hours: u64) {
        let mapping = BarMapping {
            bar_type: format!("SBER-TQBR.MOEX-{hours}-HOUR-LAST-EXTERNAL")
                .parse()
                .unwrap(),
            ..mapping()
        };
        let hour = 60 * STEP;
        let close = |slot: u64| Bar {
            bar_type: mapping.bar_type,
            ..bar((7 + hours * slot) * 60)
        };
        let session = |open, end| TradingSession {
            open: close(open).ts_event,
            close: close(end).ts_event,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
        };
        let calendar = HistoricalCalendar {
            instrument: mapping.bar_type.instrument_id(),
            board: "TQBR".into(),
            from: hour.into(),
            to: (60 * hour).into(),
            sessions: vec![session(0, 3), session(6, 9)],
        };
        let current = close(9);
        let range = Window::plan(
            mapping,
            None,
            Some(close(1)),
            &current,
            true,
            Some((&calendar, DEFAULT_DAYS)),
        )
        .unwrap()
        .unwrap();
        let rows = vec![close(1), close(2), close(3), close(7), close(8)];
        let verify = |rows| range.verify(mapping, Some(&calendar), rows, current.ts_init);
        assert_eq!(verify(rows.clone()).unwrap(), rows[1..]);
        assert!(verify(rows[1..].to_vec()).is_err());
        let mut missing = rows.clone();
        missing.remove(3);
        assert!(verify(missing).is_err());
        let mut extra = rows;
        extra.insert(3, close(5));
        assert!(verify(extra).is_err());
        let mut shifted = current;
        shifted.ts_event = (current.ts_event.as_u64() + hour).into();
        assert!(Window::plan(mapping, None, Some(close(1)), &shifted, true, None).is_err());
        shifted.ts_event = (current.ts_event.as_u64() + 1).into();
        assert!(Window::plan(mapping, Some(hour.into()), None, &shifted, false, None).is_err());
    }

    #[rstest::rstest]
    fn scheduled_repair_resolves_terms_only_for_complete_trading_slots(
        #[values(1, 120, 240)] minutes: u64,
    ) {
        let mapping = if minutes == 1 {
            mapping()
        } else {
            BarMapping {
                bar_type: format!("SBER-TQBR.MOEX-{}-HOUR-LAST-EXTERNAL", minutes / 60)
                    .parse()
                    .unwrap(),
                ..mapping()
            }
        };
        let step = minutes * STEP;
        let start = 7 * 60 * STEP;
        let at = |n: u64| start + n * step;
        let session = |open: u64, close: u64| TradingSession {
            open: open.into(),
            close: close.into(),
            available_at: 1.into(),
            source_sha256: "a".repeat(64),
        };
        let calendar = HistoricalCalendar {
            instrument: mapping.bar_type.instrument_id(),
            board: "TQBR".into(),
            from: 1.into(),
            to: at(9).into(),
            sessions: vec![session(start, at(2) + 1), session(at(5) - 1, at(9))],
        };
        let window = Window {
            from: start,
            to: at(8),
            step,
            anchor: None,
        };
        let (_, mut first) = crate::orders::tests::fixture();
        first.instrument = calendar.instrument;
        first.available_at = start.into();
        first.effective_from = start.into();
        first.effective_to = Some((at(2) + 1).into());
        first.money.lot_size = Decimal::TEN;
        let mut next = first.clone();
        next.id = "new".into();
        next.money.lot_size = Decimal::ONE;
        next.effective_from = (at(5) - 1).into();
        next.available_at = at(5).into();
        next.effective_to = None;
        let book = TermsBook::new(vec![first.clone(), next.clone()]).unwrap();
        assert!(window.dated_terms(mapping, &book, None).is_err());
        let segments = window.dated_terms(mapping, &book, Some(&calendar)).unwrap();
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[0].to.as_nanosecond(), i128::from(at(2)));
        assert_eq!(segments[1].from.as_nanosecond(), i128::from(at(5)));
        assert_eq!(segments[0].mapping.volume_multiplier, Decimal::TEN);
        assert_eq!(segments[1].mapping.volume_multiplier, Decimal::ONE);
        next.available_at = (at(5) + 1).into();
        let late = TermsBook::new(vec![first.clone(), next.clone()]).unwrap();
        assert!(window.dated_terms(mapping, &late, Some(&calendar)).is_err());
        first.effective_to = Some((at(1) + 1).into());
        next.effective_from = (at(1) + 1).into();
        next.available_at = next.effective_from;
        let changed = TermsBook::new(vec![first, next]).unwrap();
        assert!(
            window
                .dated_terms(mapping, &changed, Some(&calendar))
                .is_err()
        );
    }

    #[rstest::rstest]
    fn tbank_minute_repair_requires_auction_print_and_excludes_overnight_break() {
        use crate::tbank::{ScheduleInterval, ScheduleTimes};
        let phase = |kind: &str, from: u64, to: u64| {
            let interval = ScheduleTimes {
                start_ts: Timestamp::from_nanosecond(i128::from(from * STEP)).unwrap(),
                end_ts: Timestamp::from_nanosecond(i128::from(to * STEP - 1_000_000_000)).unwrap(),
            };
            (
                ScheduleInterval {
                    kind: kind.into(),
                    interval,
                },
                1.into(),
                "a".repeat(64),
            )
        };
        let calendar = HistoricalCalendar::from_tbank_minutes(
            mapping(),
            "TQBR",
            STEP.into(),
            (400 * STEP).into(),
            vec![
                phase("regular_trading_session_evening", 1, 3),
                phase("opening_auction_morning", 303, 313),
                phase("regular_trading_session_morning", 313, 400),
            ],
            (315 * STEP).into(),
        )
        .unwrap();
        let recovery = Recovery {
            calendar: Some(calendar.clone()),
            scheduled_days: Some(1),
            ..Default::default()
        };

        for slot in [2, 3, 313, 314, 315] {
            recovery.check_live_session(mapping(), &bar(slot)).unwrap();
        }

        for slot in [4, 303, 304, 312] {
            assert!(recovery.check_live_session(mapping(), &bar(slot)).is_err());
        }
        let window = Window::plan(
            mapping(),
            None,
            Some(bar(2)),
            &bar(315),
            true,
            Some((&calendar, 1)),
        )
        .unwrap()
        .unwrap();
        let verify = |rows| window.verify(mapping(), Some(&calendar), rows, bar(315).ts_init);
        assert_eq!(
            verify(vec![bar(2), bar(3), bar(313), bar(314)]).unwrap(),
            vec![bar(3), bar(313), bar(314)]
        );
        assert!(verify(vec![bar(2), bar(3), bar(314)]).is_err());
        assert!(verify(vec![bar(2), bar(3), bar(312), bar(313), bar(314)]).is_err());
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
            Some((&calendar, DEFAULT_DAYS)),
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
        assert!(
            Window::plan(
                mapping(),
                None,
                Some(bar(2)),
                &current,
                true,
                Some((&short, DEFAULT_DAYS))
            )
            .is_err()
        );
        let mut long = calendar;
        long.to = (12000 * STEP).into();
        assert!(
            Window::plan(
                mapping(),
                None,
                Some(bar(2)),
                &bar(11000),
                true,
                Some((&long, DEFAULT_DAYS))
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    fn longer_repair_needs_explicit_budget_and_complete_published_sessions() {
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
            to: (15000 * STEP).into(),
            sessions: vec![session(1, 3), session(14401, 14410)],
        };
        let now = UnixNanos::from(14405 * STEP);
        let params = |days| {
            Params::new(
                [
                    ("start_ns".to_owned(), json!(2 * STEP)),
                    ("recovery_days".to_owned(), days),
                ]
                .into_iter()
                .collect(),
            )
        };

        for days in [json!(0), json!(32), json!(10), json!(1.5), json!("11")] {
            assert!(resume_start(Some(&params(days)), now, Some(&calendar)).is_err());
        }
        let params = params(json!(11));
        assert!(resume_start(Some(&params), now, None).is_err());
        let start = resume_start(Some(&params), now, Some(&calendar)).unwrap();
        let days = Cursor::parse(Some(&params)).unwrap().days.unwrap();
        let range = Window::plan(
            mapping(),
            start,
            None,
            &bar(14404),
            false,
            Some((&calendar, days)),
        )
        .unwrap()
        .unwrap();
        let mut rows = vec![bar(2), bar(3), bar(14402), bar(14403)];
        assert_eq!(
            range
                .verify(mapping(), Some(&calendar), rows.clone(), now)
                .unwrap(),
            rows
        );
        rows.remove(1);
        assert!(range.verify(mapping(), Some(&calendar), rows, now).is_err());
    }

    #[rstest::rstest]
    fn scheduled_reconnect_counts_overlap_and_requires_current_coverage() {
        let params = Params::new(
            [("recovery_days".to_owned(), json!(31))]
                .into_iter()
                .collect(),
        );
        let cursor = Cursor::parse(Some(&params)).unwrap();
        let days = cursor.days.unwrap();
        let last = 31 * 1440 + 2;
        let calendar = HistoricalCalendar {
            instrument: mapping().bar_type.instrument_id(),
            board: "TQBR".into(),
            from: STEP.into(),
            to: ((last + 1) * STEP).into(),
            sessions: vec![],
        };
        let schedule = Some((&calendar, days));
        let now = UnixNanos::from(last * STEP);
        assert!(cursor.resume_start(now, None).is_err());
        assert_eq!(cursor.resume_start(now, Some(&calendar)).unwrap(), None);
        let expired = UnixNanos::from((last + 2) * STEP);
        assert!(cursor.resume_start(expired, Some(&calendar)).is_err());

        let range = Window::plan(mapping(), None, Some(bar(2)), &bar(last), true, schedule)
            .unwrap()
            .unwrap();
        assert_eq!(range.to - range.from, 31 * 1440 * STEP);
        assert!(
            Window::plan(
                mapping(),
                None,
                Some(bar(2)),
                &bar(last + 1),
                true,
                schedule
            )
            .is_err()
        );
        assert!(
            Window::plan(
                mapping(),
                None,
                Some(bar(2)),
                &bar(last),
                true,
                Some((&calendar, DEFAULT_DAYS))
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

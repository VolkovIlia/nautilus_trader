//! Explicit sourced historical session coverage for Russian market candles.
//! A missing candle is not automatically a missing trade: illiquid securities
//! can have no trades in an otherwise open session.
use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{data::Bar, identifiers::InstrumentId, types::Quantity};

/// An actual published trading window, excluding breaks and auctions not
/// represented by the chosen candle feed. Half-open UTC nanosecond interval.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TradingSession {
    pub open: UnixNanos,
    pub close: UnixNanos,
    pub available_at: UnixNanos,
    pub source_sha256: String,
}

/// The caller authenticates the source and attests coverage of the full range,
/// including nontrading days. An empty session list is not inferred from API gaps.
#[derive(Clone, Debug)]
pub struct HistoricalCalendar {
    pub instrument: InstrumentId,
    pub board: String,
    pub from: UnixNanos,
    pub to: UnixNanos,
    pub sessions: Vec<TradingSession>,
}

/// Missing full candle slots are candidates for investigation, not proof of
/// lost data. Partial session-edge candles are intentionally not assessed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoverageReport {
    pub expected_full_slots: usize,
    pub observed_full_slots: usize,
    pub missing_full_slots: Vec<UnixNanos>,
    pub outside_session: Vec<UnixNanos>,
    pub partial_or_unaligned: Vec<UnixNanos>,
}

/// Differences at exchange close times. Identical feeds can still share gaps.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BarComparison {
    pub shared: usize,
    pub reference_only: Vec<UnixNanos>,
    pub candidate_only: Vec<UnixNanos>,
    pub price_mismatches: Vec<UnixNanos>,
    pub volume_mismatches: Vec<UnixNanos>,
    pub receipt_mismatches: Vec<UnixNanos>,
}

impl BarComparison {
    /// Require at least one observation and identical close times and OHLCV.
    /// Receipt clocks are reported separately because they affect availability.
    #[must_use]
    pub fn same_values(&self) -> bool {
        self.shared > 0
            && self.reference_only.is_empty()
            && self.candidate_only.is_empty()
            && self.price_mismatches.is_empty()
            && self.volume_mismatches.is_empty()
    }
}

impl crate::BarMapping {
    /// Confirm one intraday reference candle with independent native minute prints.
    ///
    /// The caller selects the missing interval and supplies both sources in the same
    /// instrument units. Sparse minutes are allowed. The output becomes available
    /// only when both the reference and the last constituent have been received.
    ///
    /// # Errors
    /// Returns an error if OHLCV, clocks, instrument terms or minute boundaries disagree.
    pub fn confirm_from_minutes(
        self,
        reference: Bar,
        minutes: &[Bar],
        as_of: UnixNanos,
    ) -> anyhow::Result<Bar> {
        const MINUTE: u64 = 60_000_000_000;
        let width = self.minutes()?;
        anyhow::ensure!(
            (2..=240).contains(&width) && !minutes.is_empty() && minutes.len() <= width,
            "expected minute evidence for one interval of 2 to 240 minutes"
        );
        let close = reference.ts_event.as_u64();
        let start = close
            .checked_sub(u64::try_from(width)? * MINUTE)
            .context("invalid interval start")?;
        anyhow::ensure!(
            reference.bar_type == self.bar_type && close.is_multiple_of(MINUTE),
            "unexpected reference bar type or close"
        );
        let mut previous = start;
        let mut received = reference.ts_init;
        let first = &minutes[0];
        let mut high = first.high;
        let mut low = first.low;
        let mut volume = Quantity::from_raw_checked(0, self.size_precision)?;

        for bar in std::iter::once(&reference).chain(minutes) {
            anyhow::ensure!(
                bar.ts_event <= bar.ts_init && bar.ts_init <= as_of,
                "invalid bar clock or information cutoff"
            );
            anyhow::ensure!(
                [bar.open, bar.high, bar.low, bar.close]
                    .iter()
                    .all(|p| !p.is_sentinel()
                        && p.precision == self.price_precision
                        && bar.low <= *p
                        && *p <= bar.high)
                    && !bar.volume.is_undefined()
                    && !bar.volume.is_zero()
                    && bar.volume.precision == self.size_precision,
                "inconsistent bar values or precision"
            );
        }

        for bar in minutes {
            let at = bar.ts_event.as_u64();
            let minute = Self {
                bar_type: bar.bar_type,
                ..self
            };
            anyhow::ensure!(
                minute.minutes()? == 1
                    && bar.bar_type.instrument_id() == self.bar_type.instrument_id()
                    && at.is_multiple_of(MINUTE)
                    && previous < at
                    && at <= close,
                "unexpected instrument, interval or minute order"
            );
            previous = at;
            received = received.max(bar.ts_init);
            high = high.max(bar.high);
            low = low.min(bar.low);
            volume = volume
                .checked_add(bar.volume)
                .context("minute volume overflow")?;
        }
        let last = minutes.last().context("missing minute evidence")?;
        anyhow::ensure!(
            (first.open, high, low, last.close, volume)
                == (
                    reference.open,
                    reference.high,
                    reference.low,
                    reference.close,
                    reference.volume
                ),
            "minute OHLCV differs from reference"
        );
        Ok(Bar {
            ts_init: received,
            ..reference
        })
    }

    /// Compare two ordered native series by close in (from, to] through an information cutoff.
    /// Each source must already use the same price and volume units.
    ///
    /// # Errors
    /// Returns an error if bars overlap, have invalid clocks or fall outside the requested series or window.
    pub fn compare_bars(
        self,
        reference: &[Bar],
        candidate: &[Bar],
        from: UnixNanos,
        to: UnixNanos,
        as_of: UnixNanos,
    ) -> anyhow::Result<BarComparison> {
        anyhow::ensure!(from < to && to <= as_of, "invalid comparison window");
        let period = u64::try_from(self.minutes()?)?
            .checked_mul(60_000_000_000)
            .context("comparison interval overflow")?;

        for rows in [reference, candidate] {
            anyhow::ensure!(rows.len() <= 1_000_000, "comparison bar budget exceeded");
            let mut previous = 0;

            for bar in rows {
                let close = bar.ts_event;
                anyhow::ensure!(
                    bar.bar_type == self.bar_type
                        && from < close
                        && close <= to
                        && close <= bar.ts_init
                        && bar.ts_init <= as_of,
                    "bar outside comparison scope or information cutoff"
                );
                anyhow::ensure!(
                    close.as_u64().saturating_sub(previous) >= period,
                    "overlapping or unordered comparison bars"
                );
                previous = close.as_u64();
            }
        }

        let mut report = BarComparison::default();
        let mut remaining = candidate.iter().peekable();

        for left in reference {
            let at = left.ts_event;
            while let Some(earlier) = remaining.next_if(|right| right.ts_event < at) {
                report.candidate_only.push(earlier.ts_event);
            }
            let Some(right) = remaining.next_if(|right| right.ts_event == at) else {
                report.reference_only.push(at);
                continue;
            };
            report.shared += 1;

            if (left.open, left.high, left.low, left.close)
                != (right.open, right.high, right.low, right.close)
            {
                report.price_mismatches.push(at);
            }

            if left.volume != right.volume {
                report.volume_mismatches.push(at);
            }

            if left.ts_init != right.ts_init {
                report.receipt_mismatches.push(at);
            }
        }
        report
            .candidate_only
            .extend(remaining.map(|bar| bar.ts_event));
        Ok(report)
    }
}

impl HistoricalCalendar {
    /// Build a TQBR minute calendar from explicitly selected T-Bank phases.
    ///
    /// Supply the phase, publication time and source digest for each interval.
    /// The caller attests complete coverage of the range and selects only
    /// feeds with inclusive final seconds. An evening open one second into a
    /// minute contributes to that minute's candle. Selecting the morning
    /// opening auction requires a print in its final minute.
    ///
    /// # Errors
    /// Returns an error if a phase is unsupported, the board or bounds conflict,
    /// intervals overlap or the source is invalid or unpublished at the cutoff.
    pub fn from_tbank_minutes(
        mapping: crate::BarMapping,
        board: &str,
        from: UnixNanos,
        to: UnixNanos,
        intervals: Vec<(crate::tbank::ScheduleInterval, UnixNanos, String)>,
        as_of: UnixNanos,
    ) -> anyhow::Result<Self> {
        use nautilus_core::datetime::try_datetime_to_unix_nanos;
        const SECOND: u64 = 1_000_000_000;
        const MINUTE: u64 = 60 * SECOND;

        let instrument = mapping.bar_type.instrument_id();
        anyhow::ensure!(
            board == "TQBR"
                && instrument.venue.as_str() == "MOEX"
                && instrument.symbol.as_str().ends_with("-TQBR")
                && mapping.minutes()? == 1
                && !intervals.is_empty()
                && intervals.len() <= 100_000,
            "expected TQBR minute schedule intervals"
        );
        let mut sessions = Vec::with_capacity(intervals.len());
        let mut previous = from;

        for (phase, available_at, source_sha256) in intervals {
            let start = try_datetime_to_unix_nanos(phase.interval.start_ts)?;
            let end = try_datetime_to_unix_nanos(phase.interval.end_ts)?;
            let close = end
                .as_u64()
                .checked_add(SECOND)
                .context("schedule end overflow")?;
            anyhow::ensure!(
                previous <= start
                    && start < end
                    && start.as_u64().is_multiple_of(SECOND)
                    && close.is_multiple_of(MINUTE),
                "expected ordered phases with inclusive final seconds"
            );
            // Candle timestamps label the whole minute. This does not move
            // the permitted order entry time or change the source schedule.
            let offset = start.as_u64() % MINUTE;
            anyhow::ensure!(
                offset == 0 || phase.kind == "regular_trading_session_evening" && offset == SECOND,
                "unsupported T-Bank minute opening offset"
            );
            let open = match phase.kind.as_str() {
                "regular_trading_session_morning"
                | "regular_trading_session_main"
                | "regular_trading_session_evening" => UnixNanos::from(start.as_u64() - offset),
                "opening_auction_morning" => {
                    let print = close.checked_sub(MINUTE).context("invalid auction close")?;
                    anyhow::ensure!(print >= start.as_u64(), "incomplete auction minute");
                    UnixNanos::from(print)
                }
                _ => anyhow::bail!("unsupported T-Bank minute phase"),
            };
            anyhow::ensure!(
                previous <= open,
                "minute slot outside calendar or overlapping phases"
            );
            previous = close.into();
            sessions.push(TradingSession {
                open,
                close: previous,
                available_at,
                source_sha256,
            });
        }
        let calendar = Self {
            instrument,
            board: board.to_owned(),
            from,
            to,
            sessions,
        };
        calendar.validate_schedule(as_of)?;
        Ok(calendar)
    }

    /// Validate an authenticated calendar and reject overlapping or future
    /// publications relative to the supplied information cutoff.
    pub fn validate(&self, as_of: UnixNanos) -> anyhow::Result<()> {
        self.validate_schedule(as_of)?;
        anyhow::ensure!(self.to <= as_of, "invalid historical calendar bounds");
        Ok(())
    }

    /// Validate a published schedule, including sessions that have yet to close.
    ///
    /// # Errors
    ///
    /// Returns an error if bounds are invalid, sessions overlap or evidence is unpublished.
    pub fn validate_schedule(&self, as_of: UnixNanos) -> anyhow::Result<()> {
        crate::common::segment(&self.board)?;
        anyhow::ensure!(
            !self.from.is_zero()
                && self.from < self.to
                && !as_of.is_zero()
                && self.sessions.len() <= 100_000,
            "invalid historical calendar bounds"
        );
        let mut previous = self.from;

        for s in &self.sessions {
            anyhow::ensure!(
                previous <= s.open
                    && s.open < s.close
                    && s.close <= self.to
                    && !s.available_at.is_zero()
                    && s.available_at <= as_of
                    && s.source_sha256.len() == 64
                    && s.source_sha256
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                "invalid or overlapping historical session"
            );
            previous = s.close;
        }
        Ok(())
    }

    /// Assess full fixed-width UTC candle slots within the requested range.
    /// Grid origin is the Unix epoch. Live recovery uses the observed exchange grid.
    /// Complexity: O(number of sessions + expected slots + observed bars).
    pub fn assess(
        &self,
        mapping: crate::BarMapping,
        board: &str,
        from: UnixNanos,
        to: UnixNanos,
        as_of: UnixNanos,
        bars: &[Bar],
    ) -> anyhow::Result<CoverageReport> {
        anyhow::ensure!(
            board == self.board,
            "calendar does not cover historical request"
        );
        self.assess_on_grid(mapping, from, to, as_of, bars, UnixNanos::default())
    }

    // Coverage and dated live repair must agree on every complete slot,
    // including the exchange phase of multi-hour bars. Bounds are half-open.
    pub(crate) fn full_slot_ranges(
        &self,
        from: UnixNanos,
        to: UnixNanos,
        step: u64,
        origin: UnixNanos,
    ) -> anyhow::Result<Vec<(u64, u64)>> {
        anyhow::ensure!(step > 0, "zero calendar candle interval");
        let phase = origin.as_u64() % step;
        let mut ranges = Vec::new();

        for s in &self.sessions {
            let lower = s.open.max(from).as_u64();
            let upper = s.close.min(to).as_u64();
            if lower >= upper {
                continue;
            }
            let remainder = lower % step;
            let offset = if remainder <= phase {
                phase - remainder
            } else {
                step - (remainder - phase)
            };
            let first_start = lower
                .checked_add(offset)
                .context("calendar grid overflow")?;

            if first_start < upper {
                let count = (upper - first_start) / step;
                if count > 0 {
                    ranges.push((first_start, first_start + count * step));
                }
            }
        }
        Ok(ranges)
    }

    pub(crate) fn assess_on_grid(
        &self,
        mapping: crate::BarMapping,
        from: UnixNanos,
        to: UnixNanos,
        as_of: UnixNanos,
        bars: &[Bar],
        origin: UnixNanos,
    ) -> anyhow::Result<CoverageReport> {
        self.validate_schedule(as_of)?;
        anyhow::ensure!(
            mapping.bar_type.instrument_id() == self.instrument
                && self.from <= from
                && from < to
                && to <= as_of
                && to <= self.to
                && bars.len() <= 1_000_000,
            "calendar does not cover historical request"
        );
        let step = u64::try_from(mapping.minutes()?)?
            .checked_mul(60_000_000_000)
            .context("calendar interval overflow")?;
        crate::common::ordered(bars)?;
        let mut report = CoverageReport {
            expected_full_slots: 0,
            observed_full_slots: 0,
            missing_full_slots: Vec::new(),
            outside_session: Vec::new(),
            partial_or_unaligned: Vec::new(),
        };
        let mut i = 0;
        let mut session_index = 0;
        let mut expected = Vec::new();

        for (start, end) in self.full_slot_ranges(from, to, step, origin)? {
            let mut close = start + step;

            loop {
                anyhow::ensure!(expected.len() < 1_000_000, "calendar slot budget exceeded");
                expected.push(UnixNanos::from(close));
                if close == end {
                    break;
                }
                close += step;
            }
        }
        report.expected_full_slots = expected.len();

        for bar in bars {
            anyhow::ensure!(
                bar.bar_type == mapping.bar_type
                    && from < bar.ts_event
                    && bar.ts_event <= to
                    && bar.ts_event <= bar.ts_init
                    && bar.ts_init <= as_of,
                "bar outside requested scope or information cutoff"
            );
            let close = bar.ts_event;
            while i < expected.len() && expected[i] < close {
                report.missing_full_slots.push(expected[i]);
                i += 1;
            }

            if expected.get(i) == Some(&close) {
                report.observed_full_slots += 1;
                i += 1;
            } else {
                // Check whether any part of the nominal bar overlaps a session.
                let start = close.as_u64().saturating_sub(step);

                while session_index < self.sessions.len()
                    && self.sessions[session_index].close.as_u64() <= start
                {
                    session_index += 1;
                }

                if self
                    .sessions
                    .get(session_index)
                    .is_some_and(|s| s.open < close)
                {
                    report.partial_or_unaligned.push(close);
                } else {
                    report.outside_session.push(close);
                }
            }
        }
        report.missing_full_slots.extend_from_slice(&expected[i..]);
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{data::BarType, types::Price};
    use rust_decimal::Decimal;

    use super::*;
    const M: u64 = 60_000_000_000;
    fn mapping() -> crate::BarMapping {
        crate::BarMapping {
            bar_type: "SBER.MOEX-1-MINUTE-LAST-EXTERNAL"
                .parse::<BarType>()
                .unwrap(),
            price_precision: 2,
            size_precision: 0,
            volume_multiplier: Decimal::ONE,
        }
    }

    #[rstest::rstest]
    fn confirms_single_auction_minute_without_backdating() {
        let hourly = crate::BarMapping {
            bar_type: "SBER.MOEX-1-HOUR-LAST-EXTERNAL".parse().unwrap(),
            ..mapping()
        };
        let price = Price::from("100.01");
        let minute = Bar::new_checked(
            mapping().bar_type,
            price,
            price,
            price,
            price,
            Quantity::from(30),
            (60 * M).into(),
            (61 * M).into(),
        )
        .unwrap();
        let reference = Bar {
            bar_type: hourly.bar_type,
            ts_init: (62 * M).into(),
            ..minute
        };
        let confirm = |bar| hourly.confirm_from_minutes(reference, &[bar], (62 * M).into());
        assert_eq!(confirm(minute).unwrap().ts_init, reference.ts_init);
        assert!(
            confirm(Bar {
                open: Price::from("99.99"),
                low: Price::from("99.99"),
                ..minute
            })
            .is_err()
        );
        assert!(
            confirm(Bar {
                volume: Quantity::from(31),
                ..minute
            })
            .is_err()
        );
        assert!(
            confirm(Bar {
                ts_event: (60 * M - 1).into(),
                ..minute
            })
            .is_err()
        );
        assert!(
            confirm(Bar {
                ts_event: (61 * M).into(),
                ..minute
            })
            .is_err()
        );
        assert!(
            confirm(Bar {
                ts_init: (59 * M).into(),
                ..minute
            })
            .is_err()
        );
        assert!(
            confirm(Bar {
                bar_type: "OTHER.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap(),
                ..minute
            })
            .is_err()
        );
    }

    #[rstest::rstest]
    fn compares_closes_without_pairing_across_gaps() {
        let bar = |close: u64| {
            Bar::new_checked(
                mapping().bar_type,
                Price::from("100.00"),
                Price::from("101.00"),
                Price::from("99.00"),
                Price::from("100.00"),
                Quantity::from(1),
                (close * M).into(),
                (close * M).into(),
            )
            .unwrap()
        };
        let compare = |a: &[Bar], b: &[Bar]| {
            mapping().compare_bars(a, b, M.into(), (9 * M).into(), (10 * M).into())
        };
        let reference = [bar(2), bar(4), bar(5), bar(7)];
        let mut candidate = [bar(3), bar(4), bar(5), bar(8)];
        candidate[1].high = Price::from("101.01");
        candidate[1].volume = Quantity::from(2);
        candidate[2].ts_init = (6 * M).into();
        let report = compare(&reference, &candidate).unwrap();
        assert_eq!(report.shared, 2);
        assert_eq!(report.reference_only, [2 * M, 7 * M]);
        assert_eq!(report.candidate_only, [3 * M, 8 * M]);
        assert_eq!(report.price_mismatches, [4 * M]);
        assert_eq!(report.volume_mismatches, [4 * M]);
        assert_eq!(report.receipt_mismatches, [5 * M]);
        assert!(!report.same_values());
        assert!(compare(&reference, &reference).unwrap().same_values());
        assert!(
            compare(&reference[2..3], &candidate[2..3])
                .unwrap()
                .same_values()
        );
        assert!(!compare(&[], &[]).unwrap().same_values());
        assert_eq!(compare(&[], &candidate).unwrap().candidate_only.len(), 4);
        assert!(compare(&[bar(1)], &[]).is_err());
        assert!(compare(&[bar(10)], &[]).is_err());
        assert!(compare(&[], &[bar(2), bar(2)]).is_err());
        assert!(compare(&[bar(4), bar(3)], &[]).is_err());
        let mut invalid = bar(4);
        invalid.ts_init = (11 * M).into();
        assert!(compare(&[], &[invalid]).is_err());
        invalid.ts_init = (3 * M).into();
        assert!(compare(&[], &[invalid]).is_err());
    }

    #[rstest::rstest]
    fn published_schedule_only_assesses_elapsed_windows() {
        let m = mapping();
        let mut calendar = HistoricalCalendar {
            instrument: m.bar_type.instrument_id(),
            board: "TQBR".into(),
            from: M.into(),
            to: (8 * M).into(),
            sessions: vec![TradingSession {
                open: M.into(),
                close: (8 * M).into(),
                available_at: M.into(),
                source_sha256: "a".repeat(64),
            }],
        };
        let now = (3 * M).into();
        assert!(calendar.validate(now).is_err());
        calendar.validate_schedule(now).unwrap();
        let report = calendar.assess(m, "TQBR", M.into(), now, now, &[]).unwrap();
        assert_eq!(report.expected_full_slots, 2);
        assert!(
            calendar
                .assess(m, "TQBR", M.into(), (4 * M).into(), now, &[])
                .is_err()
        );
        calendar.sessions[0].available_at = (4 * M).into();
        assert!(calendar.assess(m, "TQBR", M.into(), now, now, &[]).is_err());
    }

    #[rstest::rstest]
    fn detects_missing_slots_but_not_lunch_break() {
        let m = mapping();
        let session = |open: u64, close: u64| TradingSession {
            open: (open * M).into(),
            close: (close * M).into(),
            available_at: M.into(),
            source_sha256: "a".repeat(64),
        };
        let calendar = HistoricalCalendar {
            instrument: m.bar_type.instrument_id(),
            board: "TQBR".into(),
            from: M.into(),
            to: (8 * M).into(),
            sessions: vec![session(1, 3), session(5, 8)],
        };
        let bar = |close: u64| {
            Bar::new_checked(
                m.bar_type,
                Price::from("100.00"),
                Price::from("100.00"),
                Price::from("100.00"),
                Price::from("100.00"),
                Quantity::from(1),
                (close * M).into(),
                (8 * M).into(),
            )
            .unwrap()
        };
        let bars = vec![bar(2), bar(4), bar(6), bar(8)];
        let report = calendar
            .assess(m, "TQBR", M.into(), (8 * M).into(), (8 * M).into(), &bars)
            .unwrap();
        assert_eq!(report.expected_full_slots, 5);
        assert_eq!(report.observed_full_slots, 3);
        assert_eq!(
            report.missing_full_slots,
            vec![UnixNanos::from(3 * M), UnixNanos::from(7 * M)]
        );
        assert_eq!(report.outside_session, vec![UnixNanos::from(4 * M)]);
        assert!(
            calendar
                .assess(m, "TQTF", M.into(), (8 * M).into(), (8 * M).into(), &bars)
                .is_err()
        );
        let mut invalid = calendar;
        invalid.sessions[1].open = (2 * M).into();
        assert!(invalid.validate((8 * M).into()).is_err());
    }
}

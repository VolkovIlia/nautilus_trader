// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Integer day counts for simple fixed coupon accrual. No float year fractions.

use anyhow::ensure;
use jiff::civil::Date;

/// Explicit supported fixed-coupon day count convention.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DayCount {
    Actual365Fixed,
    Actual360,
    ThirtyEuropean360,
}

// Gregorian ordinal, with March as the start of each computational year.
fn ordinal(date: Date) -> i64 {
    let month = i64::from(date.month());
    let day = i64::from(date.day());
    let year = i64::from(date.year()) - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let march_month = if month > 2 { month - 3 } else { month + 9 };
    let day_of_year = (153 * march_month + 2) / 5 + day - 1;
    era * 146_097 + year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year
}

pub(super) fn count_days(
    convention: DayCount,
    start: Date,
    on: Date,
    end: Date,
) -> anyhow::Result<(i64, i64)> {
    ensure!(
        start < end && start <= on && on <= end,
        "date outside coupon period"
    );
    let (days, denominator) = match convention {
        DayCount::Actual365Fixed => (ordinal(on) - ordinal(start), 365),
        DayCount::Actual360 => (ordinal(on) - ordinal(start), 360),
        DayCount::ThirtyEuropean360 => {
            let day = |date: Date| {
                i64::from(date.year()) * 360
                    + i64::from(date.month()) * 30
                    + i64::from(date.day().min(30))
            };
            (day(on) - day(start), 360)
        }
    };
    Ok((days, denominator))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    fn calendar_boundaries_and_day_counts() {
        let start: Date = "2024-02-28".parse().unwrap();
        let on: Date = "2024-03-01".parse().unwrap();
        let end: Date = "2024-06-01".parse().unwrap();
        assert_eq!(
            count_days(DayCount::Actual365Fixed, start, on, end).unwrap(),
            (2, 365)
        );
        assert_eq!(
            count_days(DayCount::Actual360, start, on, end).unwrap(),
            (2, 360)
        );
        let start: Date = "2026-01-31".parse().unwrap();
        let on: Date = "2026-02-28".parse().unwrap();
        let end: Date = "2026-03-31".parse().unwrap();
        assert_eq!(
            count_days(DayCount::ThirtyEuropean360, start, on, end).unwrap(),
            (28, 360)
        );
        assert!(count_days(DayCount::Actual360, start, end, on).is_err());
    }
}

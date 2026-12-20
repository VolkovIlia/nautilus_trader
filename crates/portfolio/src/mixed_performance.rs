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

//! Sampled economic-equity statistics for a ledger with optional external cash flows.
//! Monetary changes remain exact; statistical ratios use binary64 explicitly.

use anyhow::Context;
use nautilus_core::UnixNanos;

/// Calendar-year annualization (365.25 days), not a guessed trading calendar.
const YEAR_NS: f64 = 365.25 * 86_400.0 * 1_000_000_000.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EquityObservation {
    pub at: UnixNanos,
    pub equity_nanos: i128,
}

/// Returns and drawdown are fractions, not percentages. Drawdown is a
/// nonnegative peak-to-trough loss (possibly above one for negative equity).
/// Sharpe/Sortino use zero risk-free/target return and equally spaced samples.
#[derive(Clone, Debug, PartialEq)]
pub struct MixedPerformance {
    pub observations: usize,
    pub duration_ns: u64,
    pub uniform_period_ns: Option<u64>,
    pub opening_equity_nanos: i128,
    pub closing_equity_nanos: i128,
    pub pnl_nanos: i128,
    pub total_return: f64,
    pub max_drawdown: f64,
    pub max_drawdown_nanos: i128,
    pub drawdown_peak_at: UnixNanos,
    pub drawdown_trough_at: UnixNanos,
    pub cagr: Option<f64>,
    pub annualized_volatility: Option<f64>,
    pub sharpe: Option<f64>,
    pub sortino: Option<f64>,
    pub calmar: Option<f64>,
}

fn finite(value: f64) -> Option<f64> {
    value.is_finite().then_some(value)
}

fn difference(a: i128, b: i128) -> anyhow::Result<i128> {
    a.checked_sub(b).context("mixed equity difference overflow")
}

/// Analyze a complete, flow-free equity series in O(n) time and O(1)
/// auxiliary memory. Uneven clocks suppress period-based statistics rather
/// than silently treating irregular intervals as equally weighted returns.
/// A nonpositive equity observation suppresses compounded and volatility
/// statistics: the multiplicative return process has crossed insolvency.
///
/// # Errors
/// Returns an error if it encounters fewer than two observations, invalid or unordered clocks,
/// nonpositive opening capital, or unrepresentable exact monetary changes.
pub fn analyze(observations: &[EquityObservation]) -> anyhow::Result<MixedPerformance> {
    analyze_with_transfers(observations, &[])
}

/// Analyze actual equity and cumulative external capital at each observation.
/// Flows are booked at the end of the first period that includes them. Ratios
/// link period returns. Monetary drawdown uses the cumulative trading result.
///
/// # Errors
/// Returns an error if observations or transfers are invalid, arithmetic overflows,
/// or a period has no positive base from which to compute a funded return.
#[allow(
    clippy::cast_precision_loss,
    reason = "statistical ratios are intentionally binary64"
)]
pub fn analyze_with_transfers(
    observations: &[EquityObservation],
    transfers: &[i128],
) -> anyhow::Result<MixedPerformance> {
    anyhow::ensure!(
        transfers.is_empty()
            || (transfers.len() == observations.len() && transfers.first() == Some(&0)),
        "invalid mixed funding series"
    );
    let funded = transfers.iter().any(|total| *total != 0);
    let mut growth = 0.0_f64;
    let mut growth_peak = 0.0_f64;
    let mut prior_total = 0;
    let first = observations
        .first()
        .context("missing opening equity observation")?;
    let last = observations
        .last()
        .context("missing closing equity observation")?;
    anyhow::ensure!(
        observations.len() >= 2 && !first.at.is_zero() && first.equity_nanos > 0,
        "performance requires positive opening equity and two observations"
    );
    let mut peak = *first;
    let mut growth_peak_at = first.at;
    let mut drawdown_peak_at = first.at;
    let mut drawdown_trough_at = first.at;
    let mut max_drawdown = 0.0;
    let mut max_drawdown_nanos = 0_i128;
    let mut uniform = true;
    let mut interval = None;
    let mut solvent = true;
    let mut mean = 0.0;
    let mut m2 = 0.0;
    let mut downside_sq = 0.0;
    let mut count = 0_u32;

    for (index, pair) in observations.windows(2).enumerate() {
        let prior = pair[0];
        let current = pair[1];
        anyhow::ensure!(
            prior.at < current.at,
            "equity observation clocks must strictly increase"
        );
        let delta_ns = current.at.as_u64() - prior.at.as_u64();
        if let Some(expected) = interval {
            uniform &= expected == delta_ns;
        } else {
            interval = Some(delta_ns);
        }

        let total = transfers.get(index + 1).copied().unwrap_or_default();
        let flow = difference(total, prior_total)?;
        prior_total = total;
        let adjusted = difference(current.equity_nanos, total)?;
        let before_flow = difference(current.equity_nanos, flow)?;
        let gain = difference(before_flow, prior.equity_nanos)?;
        if adjusted > peak.equity_nanos {
            peak = EquityObservation {
                at: current.at,
                equity_nanos: adjusted,
            };
        }
        let loss = difference(peak.equity_nanos, adjusted)?;
        max_drawdown_nanos = max_drawdown_nanos.max(loss);
        let ret = if prior.equity_nanos > 0 {
            gain as f64 / prior.equity_nanos as f64
        } else {
            anyhow::ensure!(!funded || gain == 0, "funded return has no positive base");
            0.0
        };
        let (drawdown, peak_at) = if funded {
            growth = ret.mul_add(1.0 + growth, growth);
            anyhow::ensure!(growth.is_finite(), "non-finite linked return");
            if growth > growth_peak {
                growth_peak = growth;
                growth_peak_at = current.at;
            }
            ((growth_peak - growth) / (1.0 + growth_peak), growth_peak_at)
        } else {
            (loss as f64 / peak.equity_nanos as f64, peak.at)
        };

        if drawdown > max_drawdown {
            max_drawdown = drawdown;
            drawdown_peak_at = peak_at;
            drawdown_trough_at = current.at;
        }
        solvent &= current.equity_nanos > 0 && before_flow > 0;
        if solvent {
            count = count
                .checked_add(1)
                .context("too many return observations")?;
            let deviation = ret - mean;
            mean += deviation / f64::from(count);
            m2 += deviation * (ret - mean);
            downside_sq += ret.min(0.0).powi(2);
        }
    }
    let duration_ns = last.at.as_u64() - first.at.as_u64();
    let pnl_nanos = difference(
        difference(last.equity_nanos, prior_total)?,
        first.equity_nanos,
    )?;
    let total_return = if funded {
        growth
    } else {
        pnl_nanos as f64 / first.equity_nanos as f64
    };
    let uniform_period_ns = interval.filter(|_| uniform);
    let cagr = if solvent && (!funded || total_return > -1.0) {
        // log1p/expm1 avoid loss of significance close to a flat return.
        // Use the endpoint ratio when total_return rounds to -1.
        let log_growth = if total_return > -1.0 {
            total_return.ln_1p()
        } else {
            (last.equity_nanos as f64 / first.equity_nanos as f64).ln()
        };
        finite((log_growth * YEAR_NS / duration_ns as f64).exp_m1())
    } else {
        None
    };
    let calmar = cagr
        .filter(|_| max_drawdown > 0.0)
        .and_then(|annual| finite(annual / max_drawdown));
    let mut annualized_volatility = None;
    let mut sharpe = None;
    let mut sortino = None;

    if let Some(period) = uniform_period_ns.filter(|_| solvent && count >= 2) {
        let annual = (YEAR_NS / period as f64).sqrt();
        let sigma = (m2.max(0.0) / f64::from(count - 1)).sqrt();
        let downside = (downside_sq / f64::from(count)).sqrt();
        annualized_volatility = finite(sigma * annual);
        // Use a relative threshold, not an absolute unit-return floor.
        if sigma > f64::EPSILON * mean.abs() {
            sharpe = finite(mean / sigma * annual);
        }

        if downside > 0.0 {
            sortino = finite(mean / downside * annual);
        }
    }
    Ok(MixedPerformance {
        observations: observations.len(),
        duration_ns,
        uniform_period_ns,
        opening_equity_nanos: first.equity_nanos,
        closing_equity_nanos: last.equity_nanos,
        pnl_nanos,
        total_return,
        max_drawdown,
        max_drawdown_nanos,
        drawdown_peak_at,
        drawdown_trough_at,
        cagr,
        annualized_volatility,
        sharpe,
        sortino,
        calmar,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    const DAY: u64 = 86_400_000_000_000;
    fn point(day: u64, equity: i128) -> EquityObservation {
        EquityObservation {
            at: UnixNanos::from(1 + day * DAY),
            equity_nanos: equity,
        }
    }
    fn close(a: f64, b: f64) {
        assert!((a - b).abs() < 1e-10, "{a} != {b}");
    }

    #[rstest::rstest]
    fn mixed_performance_neutralizes_cash_flows_and_links_returns() {
        let series = [
            point(0, 1000),
            point(1, 1500),
            point(2, 1450),
            point(3, 1305),
        ];
        let result = analyze_with_transfers(&series, &[0, 500, 300, 300]).unwrap();
        assert_eq!(result.pnl_nanos, 5);
        assert_eq!(result.closing_equity_nanos, 1305);
        close(result.total_return, -0.01);
        close(result.max_drawdown, 0.1);
        assert_eq!(result.max_drawdown_nanos, 145);
        assert_eq!(result.drawdown_peak_at, series[2].at);
        assert_eq!(result.drawdown_trough_at, series[3].at);
        assert!(analyze_with_transfers(&series, &[0, 500]).is_err());
        assert!(analyze_with_transfers(&series, &[1, 500, 300, 300]).is_err());
        assert!(analyze_with_transfers(&series, &[0, i128::MIN, 0, 0]).is_err());
        let flat = analyze_with_transfers(
            &[point(0, 1000), point(1, 500), point(2, 1000)],
            &[0, -500, 0],
        )
        .unwrap();
        assert_eq!(flat.pnl_nanos, 0);
        close(flat.total_return, 0.0);
        close(flat.max_drawdown, 0.0);
    }

    #[rstest::rstest]
    fn mixed_performance_measures_economic_equity_and_sample_risk() {
        let result = analyze(&[
            point(0, 1000),
            point(1, 1200),
            point(2, 900),
            point(3, 1100),
        ])
        .unwrap();
        assert_eq!(result.pnl_nanos, 100);
        close(result.total_return, 0.1);
        close(result.max_drawdown, 0.25);
        assert_eq!(result.max_drawdown_nanos, 300);
        assert_eq!(result.drawdown_peak_at, point(1, 0).at);
        assert_eq!(result.drawdown_trough_at, point(2, 0).at);
        assert_eq!(result.uniform_period_ns, Some(DAY));
        let returns = [0.2_f64, -0.25, 2.0 / 9.0];
        let mean = returns.iter().sum::<f64>() / 3.0;
        let sigma = (returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / 2.0).sqrt();
        let annual = 365.25_f64.sqrt();
        close(result.sharpe.unwrap(), mean / sigma * annual);
        close(
            result.sortino.unwrap(),
            mean / (0.25 / 3.0_f64.sqrt()) * annual,
        );
        close(result.annualized_volatility.unwrap(), sigma * annual);
        close(result.calmar.unwrap(), result.cagr.unwrap() / 0.25);
    }

    #[rstest::rstest]
    fn mixed_performance_preserves_small_nonzero_return_volatility() {
        let capital = 1_000_000_000_000_000_000_i128;
        let result = analyze(&[
            point(0, capital),
            point(1, capital + 1),
            point(2, capital + 3),
        ])
        .unwrap();
        assert_eq!(result.pnl_nanos, 3);
        assert!(result.annualized_volatility.unwrap() > 0.0);
        close(
            result.sharpe.unwrap(),
            3.0 / 2.0_f64.sqrt() * 365.25_f64.sqrt(),
        );
    }

    #[rstest::rstest]
    fn mixed_performance_does_not_invent_regular_periods_or_post_default_returns() {
        let irregular = analyze(&[point(0, 100), point(1, 80), point(3, 110)]).unwrap();
        assert_eq!(irregular.uniform_period_ns, None);
        assert_eq!(irregular.sharpe, None);
        assert_eq!(irregular.sortino, None);
        assert_eq!(irregular.annualized_volatility, None);
        assert!(irregular.cagr.is_some());
        close(irregular.max_drawdown, 0.2);
        let insolvent = analyze(&[point(0, 100), point(1, -20), point(2, 50)]).unwrap();
        close(insolvent.max_drawdown, 1.2);
        assert_eq!(insolvent.cagr, None);
        assert_eq!(insolvent.sharpe, None);
        assert_eq!(insolvent.calmar, None);
        let flat = analyze(&[point(0, 100), point(1, 100), point(2, 100)]).unwrap();
        assert_eq!(flat.annualized_volatility, Some(0.0));
        assert_eq!(flat.sharpe, None);
        assert_eq!(flat.sortino, None);
        assert_eq!(flat.calmar, None);
        assert!(analyze(&[point(0, 100), point(0, 100)]).is_err());
        assert!(analyze(&[point(0, 0), point(1, 100)]).is_err());
        assert!(analyze(&[point(0, 100)]).is_err());
    }
}

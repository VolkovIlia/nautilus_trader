# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Report close-to-close RUB results for independent WeeklyCash backtests.
"""

import math
import re
from datetime import date
from datetime import timedelta
from decimal import Decimal
from decimal import localcontext
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.history import READ
from nautilus_mcp.jobs import MAX_TRIALS
from nautilus_mcp.jobs import JobId
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import Signal
from nautilus_mcp.jobs import WeeklyJob as Job
from nautilus_mcp.jobs import research_principal
from nautilus_trader.analysis import CAGR
from nautilus_trader.analysis import CalmarRatio
from nautilus_trader.analysis import MaxDrawdown
from nautilus_trader.analysis import SharpeRatio
from nautilus_trader.analysis import SortinoRatio


# Accept stored results from either supported native precision mode.
MAX_FRACTION_DIGITS = 16
MAX_WHOLE_DIGITS = 14
MAX_AMOUNT_LENGTH = 40
WEEKS_PER_YEAR = 52
MIN_ANNUALIZED_WEEKS = 2


class WeeklyResult(BaseModel):
    """
    Trace cumulative P&L and its decline from the previous high at weekly closes.
    """

    job_id: JobId
    monday: date
    final_cash_rub: str
    net_pnl_rub: str
    commission_rub: str | None
    gross_pnl_rub: str | None
    max_intraweek_drawdown_fraction: str
    cumulative_net_pnl_rub: str
    drawdown_rub: str
    closed_positions: int


class WeeklyMetrics(BaseModel):
    """
    Summarize net weekly returns and a hypothetical compounded return index.
    """

    observations: int
    weeks_per_year: int = WEEKS_PER_YEAR
    risk_free_rate: Literal[0] = 0
    annualized_sharpe_ratio: float | None
    annualized_sortino_ratio: float | None
    compounded_cagr: float | None
    compounded_calmar_ratio: float | None
    compounded_max_drawdown_fraction: float | None


class CashResults(BaseModel):
    """
    Retain the reset convention and the scope of the drawdown measurement.
    """

    source: Literal["weekly_cash_backtest"] = "weekly_cash_backtest"
    capital_reset_each_week: Literal[True] = True
    instrument_id: str
    signal: Signal
    fast: int
    slow: int
    fee_rate: str
    implied_weekly_starting_cash_rub: str
    total_net_pnl_rub: str
    total_commission_rub: str | None
    total_gross_pnl_rub: str | None
    max_week_end_drawdown_rub: str
    max_intraweek_drawdown_fraction: str
    metrics: WeeklyMetrics
    weeks: list[WeeklyResult]


def _number(raw: str) -> Decimal:
    # Decimal also emits scientific notation for small differences such as 1E-9.
    if len(raw) > MAX_AMOUNT_LENGTH or not re.fullmatch(
        r"-?[0-9]+(?:\.[0-9]+)?(?:[Ee][+-]?[0-9]{1,2})?",
        raw,
    ):
        raise ValueError("Invalid cash result")
    return Decimal(raw)


def _amount(raw: str) -> Decimal:
    value = _number(raw)
    exponent = value.as_tuple().exponent

    if (
        not isinstance(exponent, int)
        or exponent < -MAX_FRACTION_DIGITS
        or value.adjusted() >= MAX_WHOLE_DIGITS
    ):
        raise ValueError("Invalid cash result")
    return value


def _commission(raw: str | None) -> Decimal | None:
    if raw is None:
        return None
    amount = _amount(raw)
    if amount < 0:
        raise ValueError("Invalid weekly commission")
    return amount


def _finite(value: float | None) -> float | None:
    return value if value is not None and math.isfinite(value) else None


def _metrics(weeks: list[WeeklyResult], start: Decimal) -> WeeklyMetrics:
    # Each Monday identifies a distinct return bin in the native statistics
    with localcontext(prec=50):
        returns = {
            (row.monday - date(1970, 1, 1)).days * 86_400_000_000_000: float(
                Decimal(row.net_pnl_rub) / start,
            )
            for row in weeks
        }

    def annualized(
        statistic: SharpeRatio | SortinoRatio | CAGR | CalmarRatio,
    ) -> float | None:
        if len(returns) < MIN_ANNUALIZED_WEEKS:
            return None
        return _finite(statistic.calculate_from_returns(returns))

    drawdown = _finite(MaxDrawdown().calculate_from_returns(returns))

    return WeeklyMetrics(
        observations=len(weeks),
        annualized_sharpe_ratio=annualized(SharpeRatio(WEEKS_PER_YEAR)),
        annualized_sortino_ratio=annualized(SortinoRatio(WEEKS_PER_YEAR)),
        compounded_cagr=annualized(CAGR(WEEKS_PER_YEAR)),
        compounded_calmar_ratio=annualized(CalmarRatio(WEEKS_PER_YEAR)),
        compounded_max_drawdown_fraction=abs(drawdown) if drawdown is not None else None,
    )


def weekly_cash_results(jobs: list[Job]) -> CashResults:
    """
    Validate consecutive weekly trials and report exact RUB and normalized returns.
    """
    if not 1 <= len(jobs) <= MAX_TRIALS:
        raise ValueError("Expected a bounded set of weekly results")
    ordered = sorted(jobs, key=lambda job: job.trial.monday)
    trial = ordered[0].trial
    config = trial.model_dump(exclude={"monday", "fee"})
    start = None
    cumulative = peak = worst = Decimal(0)
    weeks = []
    fees: Decimal | None = Decimal(0)
    intraweek = Decimal(0)
    # Native high-precision money has up to 16 fractional digits. Reserve room
    # for the sum of all 64 bounded amounts regardless of caller precision.
    with localcontext(prec=50):
        for index, job in enumerate(ordered):
            job.trial.window()

            if (
                job.trial.monday != trial.monday + timedelta(weeks=index)
                or job.dataset != ordered[0].dataset
                or config != job.trial.model_dump(exclude={"monday", "fee"})
                or Decimal(job.trial.fee) != Decimal(trial.fee)
            ):
                raise ValueError("Expected one configuration on consecutive weeks")
            result = job.result

            if (
                job.status != "completed"
                or result is None
                or result.denied_orders
                or result.iterations <= 0
                or result.closed_positions < 0
                or result.orders < 0
            ):
                raise ValueError("Expected completed backtests without rejected orders")
            cash = _amount(result.final_cash_rub)
            net = _amount(result.net_pnl_rub)
            implied = cash - net
            if start is None:
                start = implied

            if cash < 0 or implied <= 0 or implied != start:
                raise ValueError("Expected consistent weekly cash resets")
            decline = _number(result.max_drawdown)
            if not 0 <= decline <= 1:
                raise ValueError("Invalid weekly drawdown")
            intraweek = max(intraweek, decline)

            # Older workers stored net cash only, so missing fees stay unknown
            commission = _commission(result.commission_rub)
            fees = fees + commission if fees is not None and commission is not None else None

            cumulative += net
            peak = max(peak, cumulative)
            drawdown = peak - cumulative
            worst = max(worst, drawdown)
            weeks.append(
                WeeklyResult(
                    job_id=job.job_id,
                    monday=job.trial.monday,
                    final_cash_rub=format(cash, "f"),
                    net_pnl_rub=format(net, "f"),
                    commission_rub=format(commission, "f") if commission is not None else None,
                    gross_pnl_rub=format(net + commission, "f") if commission is not None else None,
                    max_intraweek_drawdown_fraction=format(decline, "f"),
                    cumulative_net_pnl_rub=format(cumulative, "f"),
                    drawdown_rub=format(drawdown, "f"),
                    closed_positions=result.closed_positions,
                ),
            )

        gross = cumulative + fees if fees is not None else None

    if start is None:
        raise ValueError("Expected a weekly result")

    return CashResults(
        **config,
        fee_rate=trial.fee,
        implied_weekly_starting_cash_rub=format(start, "f"),
        total_net_pnl_rub=format(cumulative, "f"),
        max_week_end_drawdown_rub=format(worst, "f"),
        total_commission_rub=format(fees, "f") if fees is not None else None,
        total_gross_pnl_rub=format(gross, "f") if gross is not None else None,
        max_intraweek_drawdown_fraction=format(intraweek, "f"),
        metrics=_metrics(weeks, start),
        weeks=weeks,
    )


def register_pnl(server: FastMCP, queue: Queue) -> None:
    """
    Restrict cash results to the same research principal and dataset as backtest jobs.
    """
    remote = server.settings.auth is not None

    @server.tool(name="portfolio.pnl", annotations=READ)
    def pnl(
        job_ids: Annotated[list[JobId], Field(min_length=1, max_length=MAX_TRIALS)],
        dataset: str | None = None,
    ) -> CashResults:
        """
        Sum net RUB P&L for consecutive WeeklyCash backtests with one configuration.

        Cash resets weekly. RUB drawdown uses weekly closes from zero P&L. Intraweek
        drawdown uses strategy equity marks. All drawdowns are positive magnitudes.
        Gross P&L adds back actual commissions, unknown for older jobs. Annualize net
        weekly returns at 52 weeks with zero target and risk-free rate. Sharpe uses
        sample volatility. Sortino uses all periods for downside risk. Calmar uses CAGR
        and maximum drawdown of a hypothetical compounded index. Annualized statistics
        require two weeks. Undefined statistics are null.

        """
        owner = research_principal(remote=remote)
        return weekly_cash_results(queue.revision(dataset).weekly_batch(owner, job_ids))

# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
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
from nautilus_mcp.jobs import Job
from nautilus_mcp.jobs import JobId
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import research_principal


# Accept stored results from either supported native precision mode.
MAX_FRACTION_DIGITS = 16
MAX_WHOLE_DIGITS = 14
MAX_AMOUNT_LENGTH = 40


class WeeklyResult(BaseModel):
    """
    Trace cumulative P&L and its decline from the previous high at weekly closes.
    """

    job_id: JobId
    monday: date
    final_cash_rub: str
    net_pnl_rub: str
    cumulative_net_pnl_rub: str
    drawdown_rub: str
    closed_positions: int


class CashResults(BaseModel):
    """
    Retain the reset convention and the scope of the drawdown measurement.
    """

    source: Literal["weekly_cash_backtest"] = "weekly_cash_backtest"
    capital_reset_each_week: Literal[True] = True
    instrument_id: str
    signal: str
    fast: int
    slow: int
    fee_rate: str
    implied_weekly_starting_cash_rub: str
    total_net_pnl_rub: str
    max_week_end_drawdown_rub: str
    weeks: list[WeeklyResult]


def _amount(raw: str) -> Decimal:
    # Decimal also emits scientific notation for small differences such as 1E-9.
    if len(raw) > MAX_AMOUNT_LENGTH or not re.fullmatch(
        r"-?[0-9]+(?:\.[0-9]+)?(?:[Ee][+-]?[0-9]{1,2})?",
        raw,
    ):
        raise ValueError("Invalid cash result")
    value = Decimal(raw)
    exponent = value.as_tuple().exponent

    if (
        not isinstance(exponent, int)
        or exponent < -MAX_FRACTION_DIGITS
        or value.adjusted() >= MAX_WHOLE_DIGITS
    ):
        raise ValueError("Invalid cash result")
    return value


def _series(jobs: list[Job]) -> CashResults:
    ordered = sorted(jobs, key=lambda job: job.trial.monday)
    trial = ordered[0].trial
    config = trial.model_dump(exclude={"monday", "fee"})
    start = None
    cumulative = peak = worst = Decimal(0)
    weeks = []
    # Native high-precision money has up to 16 fractional digits. Reserve room
    # for the sum of all 64 bounded amounts regardless of caller precision.
    with localcontext(prec=50):
        for index, job in enumerate(ordered):
            job.trial.window()

            if (
                job.trial.monday != trial.monday + timedelta(weeks=index)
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
                    cumulative_net_pnl_rub=format(cumulative, "f"),
                    drawdown_rub=format(drawdown, "f"),
                    closed_positions=result.closed_positions,
                ),
            )

    if start is None:
        raise ValueError("Expected a weekly result")

    return CashResults(
        **config,
        fee_rate=trial.fee,
        implied_weekly_starting_cash_rub=format(start, "f"),
        total_net_pnl_rub=format(cumulative, "f"),
        max_week_end_drawdown_rub=format(worst, "f"),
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
    ) -> CashResults:
        """
        Sum net RUB P&L for consecutive WeeklyCash backtests with one configuration.

        Each flat week resets cash. Drawdown uses only weekly closes from an initial
        zero P&L. No compounding, intraday valuation, paper or live account data.

        """
        owner = research_principal(remote=remote)
        return _series(queue.batch(owner, job_ids))

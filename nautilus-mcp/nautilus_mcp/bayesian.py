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
Select a weekly cash backtest by Gaussian process expected improvement.
"""

import math
from datetime import date
from decimal import Decimal
from decimal import localcontext
from statistics import NormalDist

from pydantic import BaseModel

from nautilus_mcp.jobs import JobId
from nautilus_mcp.jobs import Trial
from nautilus_mcp.jobs import WeeklyJob as Job
from nautilus_mcp.pnl import weekly_cash_results


MIN_SETTINGS = 2
Point = tuple[int, int]


class Proposal(BaseModel):
    """
    Return one unevaluated training candidate and its dimensionless acquisition score.
    """

    dataset: str
    training: list[date]
    evaluation_start: date
    job_ids: list[JobId]
    incumbent: Trial
    incumbent_pnl_rub: str
    candidate: Trial
    standardized_expected_improvement: float
    model: str = "rbf-8-16-v1"


def _kernel(left: Point, right: Point) -> float:
    fast = (left[0] - right[0]) / 8
    slow = (left[1] - right[1]) / 16
    return math.exp(-0.5 * (fast * fast + slow * slow))


def _solve(lower: list[list[float]], values: list[float]) -> list[float]:
    solution: list[float] = []
    for row, value in zip(lower, values, strict=True):
        prior = math.sumprod(row[:-1], solution)
        solution.append((value - prior) / row[-1])
    return solution


def _improvement(points: list[Point], observations: list[float], pool: list[Point]) -> list[float]:
    # Incremental Cholesky factor of the covariance with a fixed diagonal nugget.
    lower: list[list[float]] = []
    for i, point in enumerate(points):
        row = _solve(lower, [_kernel(point, other) for other in points[:i]])
        lower.append([*row, math.sqrt(1.000001 - math.sumprod(row, row))])

    fitted = _solve(lower, observations)
    best = max(observations)
    normal = NormalDist()
    scores = []

    for candidate in pool:
        weights = _solve(lower, [_kernel(candidate, point) for point in points])
        delta = math.sumprod(weights, fitted) - best
        sigma = math.sqrt(max(0.0, 1.0 - math.sumprod(weights, weights)))
        if not sigma:
            scores.append(max(0.0, delta))
            continue
        z = delta / sigma
        scores.append(max(0.0, delta * normal.cdf(z) + sigma * normal.pdf(z)))
    return scores


def propose(
    jobs: list[Job],
    candidates: list[Trial],
    training: list[date],
    evaluation_start: date,
) -> Proposal:
    """
    Compare equal-duration net results from a single signal, instrument and fee.
    """
    reference = jobs[0].trial
    if reference.signal not in ("trend", "reversion", "breakout"):
        raise ValueError("Expected trend, reversion or breakout")

    def point(trial: Trial) -> Point:
        trial.window()

        if (
            trial.signal != reference.signal
            or trial.instrument_id != reference.instrument_id
            or Decimal(trial.fee) != Decimal(reference.fee)
        ):
            raise ValueError("Expected a common signal, instrument and fee")
        return trial.fast, trial.slow

    matrix = {(point(job.trial), job.trial.monday): job for job in jobs}
    points = sorted({key for key, _ in matrix})

    if (
        len(points) < MIN_SETTINGS
        or len(matrix) != len(jobs)
        or len(points) * len(training) != len(jobs)
        or training[-1] >= evaluation_start
    ):
        raise ValueError("Expected a complete grid of at least two settings before evaluation")
    choices = {point(trial): trial for trial in candidates}

    if (
        len(choices) != len(candidates)
        or choices.keys() & set(points)
        or any(trial.monday != training[0] for trial in candidates)
    ):
        raise ValueError("Supply distinct untested settings starting on the first training Monday")

    ordered = [matrix[key, day].job_id for key in points for day in training]
    runs = [weekly_cash_results([matrix[key, day] for day in training]) for key in points]
    if len({Decimal(run.implied_weekly_starting_cash_rub) for run in runs}) != 1:
        raise ValueError("Expected the same starting capital for every setting")
    totals = [Decimal(run.total_net_pnl_rub) for run in runs]

    with localcontext(prec=50):
        # Subtract exact amounts before converting dimensionless differences to floats.
        low = min(totals)
        span = max(totals) - low or Decimal(1)
        scaled = [float((value - low) / span) for value in totals]
    center = math.fsum(scaled) / len(scaled)
    scale = math.sqrt(math.fsum((x - center) ** 2 for x in scaled) / len(scaled)) or 1.0
    pool = sorted(choices)
    scores = _improvement(points, [(x - center) / scale for x in scaled], pool)
    selected = max(range(len(pool)), key=scores.__getitem__)
    winner = totals.index(max(totals))

    return Proposal(
        dataset=jobs[0].dataset,
        training=training,
        evaluation_start=evaluation_start,
        job_ids=ordered,
        incumbent=matrix[points[winner], training[0]].trial,
        incumbent_pnl_rub=format(totals[winner], "f"),
        candidate=choices[pool[selected]],
        standardized_expected_improvement=scores[selected],
    )

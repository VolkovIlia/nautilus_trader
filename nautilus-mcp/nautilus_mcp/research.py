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
Evaluate bounded grids of independently funded weekly cash backtests.
"""

import asyncio
import json
from datetime import date
from datetime import timedelta
from decimal import Decimal
from decimal import localcontext
from random import Random
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.bayesian import Proposal
from nautilus_mcp.bayesian import propose
from nautilus_mcp.history import READ
from nautilus_mcp.jobs import MAX_HYPOTHESES
from nautilus_mcp.jobs import MAX_TRIALS
from nautilus_mcp.jobs import WRITE
from nautilus_mcp.jobs import JobId
from nautilus_mcp.jobs import Key
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import Tickets
from nautilus_mcp.jobs import Trial
from nautilus_mcp.jobs import WeeklyJob as Job
from nautilus_mcp.jobs import research_principal
from nautilus_mcp.pnl import weekly_cash_results


Weeks = Annotated[int, Field(ge=1, le=MAX_TRIALS, strict=True)]
Ids = Annotated[list[JobId], Field(min_length=2, max_length=MAX_TRIALS)]


class PairedWeek(BaseModel):
    """
    Report the candidate and baseline on the same Moscow trading week.
    """

    monday: date
    candidate_job_id: JobId
    baseline_job_id: JobId
    candidate_pnl_rub: str
    baseline_pnl_rub: str
    excess_rub: str
    candidate_closed_positions: int
    baseline_closed_positions: int


class Evaluation(BaseModel):
    """
    Measure a preregistered net RUB difference over independent equal-capital weeks.
    """

    dataset: str
    candidate: Trial
    baseline: Trial
    weeks: list[PairedWeek]
    outperforming_weeks: int
    total_excess_rub: str
    minimum_excess_rub: str
    exceeded_threshold: bool


class HypothesisRecord(BaseModel):
    """
    Summarize a paired experiment against its original threshold.
    """

    dataset: str
    hypothesis_key: Key
    candidate: Trial
    baseline: Trial
    weeks: int
    created_ns: str
    minimum_excess_rub: str
    total_excess_rub: str | None
    status: Literal["pending", "invalid", "exceeded", "not_exceeded"]
    job_ids: list[JobId]


class Split(BaseModel):
    """
    Report consecutive training and evaluation week starts in Moscow.
    """

    training: list[date]
    evaluation: list[date]


class Fold(BaseModel):
    """
    Identify exact training inputs and selected out-of-sample trial.
    """

    training: list[JobId]
    training_pnl_rub: str
    evaluation: JobId
    evaluation_pnl_rub: str


class Stability(BaseModel):
    """
    Aggregate independent equal-capital weeks without compounding.
    """

    weeks: int
    positive_weeks: int
    worst_pnl_rub: str
    best_pnl_rub: str
    total_pnl_rub: str


class MonteCarlo(BaseModel):
    """
    Summarize weekly bootstrap paths and retain their exact replay inputs.
    """

    dataset: str
    job_ids: list[JobId]
    seed: int
    simulations: int
    weeks: int
    observed_total_pnl_rub: str
    loss_paths: int
    total_pnl_p05_rub: str
    total_pnl_p50_rub: str
    total_pnl_p95_rub: str
    max_week_end_drawdown_p95_rub: str


class Sensitivity(BaseModel):
    """
    Compare trials differing in one input with the first as baseline.
    """

    parameter: Literal["fast", "slow", "fee"]
    baseline: JobId
    changes_rub: dict[str, str]


def _weeks(monday: date, count: int) -> list[date]:
    if monday.weekday() or monday.year not in range(2000, 2201) or not 1 <= count <= MAX_TRIALS:
        raise ValueError("Expected a Monday and at most 64 total weeks")
    values = [monday + timedelta(weeks=i) for i in range(count)]
    if values[-1].year not in range(2000, 2201):
        raise ValueError("Dates exceed the supported research range")
    return values


def _pnl(job: Job) -> Decimal:
    if job.status != "completed" or job.result is None:
        raise ValueError("All trials must have completed")
    return Decimal(job.result.net_pnl_rub)


def _identity(trial: Trial) -> tuple[str, int, int, Decimal]:
    if isinstance(trial.signal, str):
        signal = trial.signal
    else:
        # Keep the original payload for replay, but compare commutative groups by content.
        rules = trial.signal.model_dump(mode="json")
        for group in rules.values():
            group["conditions"].sort(key=json.dumps)
            if len(group["conditions"]) == 1:
                group["mode"] = "all"
        signal = json.dumps(rules, sort_keys=True)
    return signal, trial.fast, trial.slow, Decimal(trial.fee)


def _folds(jobs: list[Job], training: int) -> list[Fold]:
    dates = sorted({job.trial.monday for job in jobs})
    if training >= len(dates) or dates != _weeks(dates[0], len(dates)):
        raise ValueError("Expected consecutive training and evaluation weeks")
    candidates = sorted({_identity(job.trial) for job in jobs})
    matrix = {(_identity(job.trial), job.trial.monday): job for job in jobs}
    if len(matrix) != len(jobs) or len(matrix) != len(dates) * len(candidates):
        raise ValueError("Expected one trial per candidate and week")

    if len({key[-1] for key in candidates}) != 1:
        raise ValueError("Walk-forward trials must use a common fee")
    result = []

    for i in range(training, len(dates)):
        history = dates[i - training : i]
        scores = {
            key: sum((_pnl(matrix[key, day]) for day in history), Decimal(0)) for key in candidates
        }
        winner = max(candidates, key=scores.__getitem__)
        test = matrix[winner, dates[i]]
        result.append(
            Fold(
                training=[matrix[winner, day].job_id for day in history],
                training_pnl_rub=format(scores[winner], "f"),
                evaluation=test.job_id,
                evaluation_pnl_rub=format(_pnl(test), "f"),
            ),
        )
    return result


def _bootstrap(jobs: list[Job], seed: int, simulations: int) -> MonteCarlo:
    series = weekly_cash_results(jobs)
    amounts = [Decimal(week.net_pnl_rub) for week in series.weeks]
    count = len(amounts)
    rng = Random(seed)  # noqa: S311 - Reproduce bootstrap samples from the supplied seed
    totals = []
    drawdowns = []

    with localcontext(prec=50):
        for _ in range(simulations):
            total = peak = worst = Decimal(0)
            for _ in range(count):
                total += amounts[rng.randrange(count)]
                peak = max(peak, total)
                worst = max(worst, peak - total)
            totals.append(total)
            drawdowns.append(worst)
    totals.sort()
    drawdowns.sort()

    def percentile(values: list[Decimal], percent: int) -> str:
        # Use the nearest rank so every reported amount belongs to an actual path
        return format(values[(percent * simulations - 1) // 100], "f")

    return MonteCarlo(
        dataset=jobs[0].dataset,
        job_ids=[week.job_id for week in series.weeks],
        seed=seed,
        simulations=simulations,
        weeks=count,
        observed_total_pnl_rub=series.total_net_pnl_rub,
        loss_paths=sum(total < 0 for total in totals),
        total_pnl_p05_rub=percentile(totals, 5),
        total_pnl_p50_rub=percentile(totals, 50),
        total_pnl_p95_rub=percentile(totals, 95),
        max_week_end_drawdown_p95_rub=percentile(drawdowns, 95),
    )


def register_research(server: FastMCP, queue: Queue, instruments: set[str]) -> None:
    """
    Bind the same research permission and owner isolation as the individual job tools.
    """
    remote = server.settings.auth is not None

    _register_grid(server, queue, instruments)
    _register_hypotheses(server, queue, instruments)
    _register_memory(server, queue)

    def completed(job_ids: list[str], dataset: str | None) -> list[Job]:
        owner = research_principal(remote=remote)
        jobs = queue.revision(dataset).weekly_batch(owner, job_ids)
        if len({job.trial.instrument_id for job in jobs}) != 1:
            raise ValueError("Trials must cover one instrument")

        for job in jobs:
            _pnl(job)
        return jobs

    @server.tool(name="research.walk_forward", annotations=READ)
    def walk_forward(job_ids: Ids, training: Weeks, dataset: str | None = None) -> list[Fold]:
        """
        Rank by prior net RUB PnL and evaluate on the following week.
        """
        return _folds(completed(job_ids, dataset), training)

    @server.tool(name="research.monte_carlo", annotations=READ)
    async def monte_carlo(
        job_ids: Ids,
        seed: Annotated[int, Field(ge=0, le=4_294_967_295, strict=True)],
        simulations: Annotated[int, Field(ge=100, le=10_000, strict=True)] = 1000,
        dataset: str | None = None,
    ) -> MonteCarlo:
        """
        Bootstrap consecutive completed weeks of one WeeklyCash configuration.

        Draw equally likely net RUB results with replacement over the original horizon.
        Weeks reset capital and are assumed independent. Report nearest rank percentiles
        and count paths ending below zero. Drawdown uses weekly closes only. The sample
        cannot capture unseen losses or serial dependence.

        """
        owner = research_principal(remote=remote)
        jobs = queue.revision(dataset).weekly_batch(owner, job_ids)
        return await asyncio.to_thread(_bootstrap, jobs, seed, simulations)

    @server.tool(name="optimization.stability", annotations=READ)
    def stability(job_ids: Ids, dataset: str | None = None) -> Stability:
        """
        Aggregate consecutive net RUB results for one parameter set.
        """
        jobs = completed(job_ids, dataset)
        dates = sorted(job.trial.monday for job in jobs)
        if len({_identity(job.trial) for job in jobs}) != 1 or dates != _weeks(dates[0], len(jobs)):
            raise ValueError("Expected one configuration on consecutive weeks")
        pnl = [_pnl(job) for job in jobs]

        return Stability(
            weeks=len(jobs),
            positive_weeks=sum(x > 0 for x in pnl),
            worst_pnl_rub=format(min(pnl), "f"),
            best_pnl_rub=format(max(pnl), "f"),
            total_pnl_rub=format(sum(pnl), "f"),
        )

    @server.tool(name="optimization.sensitivity", annotations=READ)
    def sensitivity(
        job_ids: Ids,
        parameter: Literal["fast", "slow", "fee"],
        dataset: str | None = None,
    ) -> Sensitivity:
        """
        Calculate net RUB changes versus the first job, varying just one parameter.
        """
        jobs = completed(job_ids, dataset)
        values = [job.trial.model_dump(exclude={parameter}) for job in jobs]
        if any(v != values[0] for v in values) or len({_identity(j.trial) for j in jobs}) != len(
            jobs,
        ):
            raise ValueError("Expected distinct values of one parameter")

        return Sensitivity(
            parameter=parameter,
            baseline=jobs[0].job_id,
            changes_rub={j.job_id: format(_pnl(j) - _pnl(jobs[0]), "f") for j in jobs[1:]},
        )


def _register_grid(server: FastMCP, queue: Queue, instruments: set[str]) -> None:
    remote = server.settings.auth is not None

    @server.tool(name="research.split", annotations=READ)
    def split(monday: date, training: Weeks, evaluation: Weeks) -> Split:
        """
        Partition successive Moscow calendar weeks without overlap.
        """
        research_principal(remote=remote)
        dates = _weeks(monday, training + evaluation)
        return Split(training=dates[:training], evaluation=dates[training:])

    @server.tool(name="optimization.bayesian", annotations=READ)
    def bayesian(
        job_ids: Ids,
        candidates: Annotated[list[Trial], Field(min_length=1, max_length=MAX_TRIALS)],
        evaluation_start: date,
        dataset: str | None = None,
    ) -> Proposal:
        """
        Suggest one untested fast/slow pair for consecutive training weeks.

        Provide a complete training grid of at least two period pairs and the first
        held-out Monday. Use one instrument, fee and trend, reversion or breakout
        signal. Candidates start on the first training Monday. The Gaussian process
        score is dimensionless. This does not queue jobs or estimate future PnL.

        """
        owner = research_principal(remote=remote)
        jobs = queue.revision(dataset).weekly_batch(owner, job_ids)
        dates = sorted({job.trial.monday for job in jobs})
        _weeks(evaluation_start, 1)

        if dates != _weeks(dates[0], len(dates)):
            raise ValueError("Expected consecutive training weeks")
        return propose(jobs, candidates, dates, evaluation_start)

    @server.tool(name="optimization.grid", annotations=WRITE)
    def grid(
        candidates: Annotated[list[Trial], Field(min_length=1, max_length=MAX_TRIALS)],
        weeks: Weeks,
        idempotency_key: Key,
    ) -> Tickets:
        """
        Queue all candidate-week combinations in candidate-major order, at most 64 jobs.
        """
        owner = research_principal(remote=remote)
        first = candidates[0]

        if (
            first.instrument_id not in instruments
            or len(candidates) * weeks > MAX_TRIALS
            or len({_identity(t) for t in candidates}) != len(candidates)
            or any(
                t.instrument_id != first.instrument_id or t.monday != first.monday
                for t in candidates
            )
        ):
            raise ValueError("Expected distinct candidates for one instrument and Monday")
        dates = _weeks(first.monday, weeks)

        for trial in candidates:
            trial.window()
        return queue.enqueue(
            owner,
            idempotency_key,
            [trial.model_copy(update={"monday": day}) for trial in candidates for day in dates],
        )


def _paired_week(candidate: Job, baseline: Job) -> PairedWeek:
    left = candidate.result
    right = baseline.result
    if left is None or right is None:
        raise ValueError("Both trials must have completed for every week")

    if any(result.denied_orders or not result.iterations for result in (left, right)):
        raise ValueError("Expected complete runs without denied orders")

    return PairedWeek(
        monday=candidate.trial.monday,
        candidate_job_id=candidate.job_id,
        baseline_job_id=baseline.job_id,
        candidate_pnl_rub=left.net_pnl_rub,
        baseline_pnl_rub=right.net_pnl_rub,
        excess_rub=format(_pnl(candidate) - _pnl(baseline), "f"),
        candidate_closed_positions=left.closed_positions,
        baseline_closed_positions=right.closed_positions,
    )


def _register_hypotheses(server: FastMCP, queue: Queue, instruments: set[str]) -> None:
    remote = server.settings.auth is not None

    @server.tool(name="research.hypothesis", annotations=WRITE)
    def hypothesis(
        candidate: Trial,
        baseline: Trial,
        weeks: Annotated[int, Field(ge=1, le=MAX_TRIALS // 2, strict=True)],
        idempotency_key: Key,
        minimum_excess_rub: Annotated[
            str,
            Field(pattern=r"^(0|[1-9][0-9]{0,17})(\.[0-9]{1,9})?$"),
        ] = "0",
    ) -> Tickets:
        """
        Queue two WeeklyCash rules for 1-32 weeks on the same share, Monday and fee.

        Fix the total net RUB outperformance threshold before the first run. Tickets
        list the candidate weeks followed by the baseline weeks. Poll
        backtest.batch_result and pass the original idempotency key to
        research.evaluate.

        """
        owner = research_principal(remote=remote)

        if (
            candidate.instrument_id not in instruments
            or candidate.instrument_id != baseline.instrument_id
            or candidate.monday != baseline.monday
            or Decimal(candidate.fee) != Decimal(baseline.fee)
            or _identity(candidate) == _identity(baseline)
            or candidate.signal == baseline.signal == "passive"
        ):
            raise ValueError("Expected two distinct rules for one supported share, Monday and fee")

        candidate.window()
        baseline.window()
        dates = _weeks(candidate.monday, weeks)
        return queue.enqueue(
            owner,
            idempotency_key,
            [
                trial.model_copy(update={"monday": day})
                for trial in (candidate, baseline)
                for day in dates
            ],
            minimum_excess_rub=minimum_excess_rub,
        )

    @server.tool(name="research.evaluate", annotations=READ)
    def evaluate(hypothesis_key: Key, dataset: str | None = None) -> Evaluation:
        """
        Compare all weeks with the original baseline and RUB threshold.

        Independent weekly results do not compound. Exceeding the threshold describes
        this sample only and does not authorize trading.

        """
        owner = research_principal(remote=remote)
        history = queue.revision(dataset)
        threshold, jobs = history.hypothesis(owner, hypothesis_key)
        return _evaluate(history.dataset, threshold, jobs)


def _evaluate(dataset: str, threshold: str, jobs: list[Job]) -> Evaluation:
    midpoint = len(jobs) // 2
    candidate = weekly_cash_results(jobs[:midpoint])
    baseline = weekly_cash_results(jobs[midpoint:])

    if (
        candidate.instrument_id != baseline.instrument_id
        or Decimal(candidate.fee_rate) != Decimal(baseline.fee_rate)
        or Decimal(candidate.implied_weekly_starting_cash_rub)
        != Decimal(baseline.implied_weekly_starting_cash_rub)
        or [week.monday for week in candidate.weeks] != [week.monday for week in baseline.weeks]
    ):
        raise ValueError("Expected paired weeks with equal capital, instrument and fee")
    with localcontext(prec=50):
        weeks = [
            _paired_week(candidate, baseline)
            for candidate, baseline in zip(jobs[:midpoint], jobs[midpoint:], strict=True)
        ]
        excess = sum((Decimal(week.excess_rub) for week in weeks), Decimal(0))

    return Evaluation(
        dataset=dataset,
        candidate=jobs[0].trial,
        baseline=jobs[midpoint].trial,
        weeks=weeks,
        outperforming_weeks=sum(Decimal(week.excess_rub) > 0 for week in weeks),
        total_excess_rub=format(excess, "f"),
        minimum_excess_rub=threshold,
        exceeded_threshold=excess > Decimal(threshold),
    )


def _record(key: str, threshold: str, jobs: list[Job]) -> HypothesisRecord:
    midpoint = len(jobs) // 2
    status: Literal["pending", "invalid", "exceeded", "not_exceeded"] = "pending"
    excess = None

    if any(job.status in ("failed", "cancelled") for job in jobs):
        status = "invalid"
    elif all(job.status == "completed" for job in jobs):
        try:
            result = _evaluate(jobs[0].dataset, threshold, jobs)
        except ValueError:
            status = "invalid"
        else:
            status = "exceeded" if result.exceeded_threshold else "not_exceeded"
            excess = result.total_excess_rub

    return HypothesisRecord(
        dataset=jobs[0].dataset,
        hypothesis_key=key,
        candidate=jobs[0].trial,
        baseline=jobs[midpoint].trial,
        weeks=midpoint,
        created_ns=jobs[0].created_ns,
        minimum_excess_rub=threshold,
        total_excess_rub=excess,
        status=status,
        job_ids=[job.job_id for job in jobs],
    )


def _register_memory(server: FastMCP, queue: Queue) -> None:
    remote = server.settings.auth is not None

    @server.tool(name="research.hypotheses", annotations=READ)
    def hypotheses(
        after: Key | None = None,
        limit: Annotated[int, Field(ge=1, le=MAX_HYPOTHESES, strict=True)] = 8,
        dataset: str | None = None,
    ) -> list[HypothesisRecord]:
        """
        List this caller's paired experiments by ascending key within one dataset.

        Use the last hypothesis_key as the exclusive after cursor. Only completed
        comparable runs can exceed the original threshold. An invalid run provides no
        evidence for or against the hypothesis.

        """
        owner = research_principal(remote=remote)
        rows = queue.revision(dataset).hypotheses(owner, after, limit)
        return [_record(key, threshold, jobs) for key, threshold, jobs in rows]

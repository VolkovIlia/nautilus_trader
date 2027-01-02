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
Schedule isolated native runs without importing any uploaded modules.
"""

import asyncio
import hashlib
import json
from datetime import date
from datetime import datetime
from pathlib import Path
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field
from pydantic import JsonValue

from nautilus_mcp.history import READ
from nautilus_mcp.iss_analysis import HourlyPanel
from nautilus_mcp.iss_analysis import fetch_hourly
from nautilus_mcp.jobs import WRITE
from nautilus_mcp.jobs import AnalysisDigest
from nautilus_mcp.jobs import AnalysisReply
from nautilus_mcp.jobs import Experiment
from nautilus_mcp.jobs import Job
from nautilus_mcp.jobs import JobId
from nautilus_mcp.jobs import Key
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import StrategyRef
from nautilus_mcp.jobs import WaitSeconds
from nautilus_mcp.jobs import research_principal
from nautilus_mcp.market import MAX_DERIVATIVE_DAYS
from nautilus_mcp.market import MOSCOW
from nautilus_mcp.market import ExchangeDate
from nautilus_mcp.market import _listing
from nautilus_mcp.moex_calendar import load_calendar
from nautilus_mcp.moex_risk import RiskCategory
from nautilus_mcp.moex_risk import fetch_risk_tiers
from nautilus_mcp.native_run import RunSettings
from nautilus_mcp.native_run import configure_series
from nautilus_mcp.native_run import moex_inputs
from nautilus_mcp.research_data import LEGACY_WINDOW_WARNING
from nautilus_mcp.research_data import WINDOW_WARNING
from nautilus_mcp.research_data import DataSelection
from nautilus_mcp.research_data import ResolvedData
from nautilus_mcp.research_data import resolve_data
from nautilus_mcp.research_data import revision_root
from nautilus_mcp.sources import load_source
from nautilus_mcp.sources import register_sources
from nautilus_trader.adapters.russian import MoexHistoryClient


_MAX_CONFIG_BYTES = 65536
_MAX_SCRIPT_BYTES = 48 * 1024


def _calendar_contracts(
    ids: list[str],
    start: str,
    end: str,
) -> dict[str, tuple[str, Literal["RFUD", "ROPD"]]]:
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if not 0 <= (last - first).days < MAX_DERIVATIVE_DAYS or last >= datetime.now(tz=MOSCOW).date():
        raise ValueError("Expected 1 to 31 completed Moscow dates")

    if len(set(ids)) != len(ids):
        raise ValueError("Duplicate contract in settlement calendar")
    contracts: dict[str, tuple[str, Literal["RFUD", "ROPD"]]] = {}

    for key in ids:
        ticker, _, board = key.rpartition("-")
        if not ticker or board not in {"SPBFUT.MOEX", "SPBOPT.MOEX"}:
            raise ValueError(f"{key}: expected a MOEX future or option")
        contracts[key] = (ticker, "RFUD" if board == "SPBFUT.MOEX" else "ROPD")

    return contracts


async def _daily_calendar(
    ids: list[str],
    start: str,
    end: str,
    *,
    include_risk: bool = False,
    risk_category: RiskCategory | None = None,
) -> dict:
    include_risk = include_risk or risk_category is not None
    contracts = _calendar_contracts(ids, start, end)
    client = MoexHistoryClient(timeout_secs=12)
    dates: dict[str, dict] = {}
    sources = {}
    assets = {}

    for key, (ticker, route) in contracts.items():
        try:
            listing = await _listing(client, route, ticker, start, end)
        except (RuntimeError, ValueError, OSError, TypeError) as e:
            raise ValueError(f"{key}: cannot verify ISS issue or settlement range") from e
        page = listing.history
        if not page or not page.rows:
            raise ValueError(f"{key}: no ISS settlement observations in range")

        if include_risk and listing.asset_code:
            assets[key] = listing.asset_code

        sources[key] = {
            "board": route,
            "card_sha256": listing.source_sha256,
            "history_sha256": page.source_sha256,
            "received_ns": page.received_ns,
            "last_trade_date": listing.last_trade_date,
        }

        for item in page.rows:
            day = item.trade_date
            marks = dates.setdefault(day, {})
            if key in marks or not start <= day <= end:
                raise ValueError(f"{key}: duplicate or out-of-range settlement on {day}")
            marks[key] = item.model_dump(exclude={"trade_date"})

    sessions = []

    for day, marks in sorted(dates.items()):
        missing = [key for key in ids if marks.get(key, {}).get("settle_price") is None]
        session: dict = {"trade_date": day, "marks": marks, "missing_settlements": missing}

        if include_risk:
            tiers = (
                await asyncio.to_thread(
                    fetch_risk_tiers,
                    day,
                    set(assets.values()),
                    category=risk_category,
                )
                if assets
                else {}
            )
            session["ncc_risk_tiers"] = {key: tiers.get(assets.get(key, "")) for key in marks}
        sessions.append(session)

    return {
        "source": "moex_iss",
        "instrument_ids": ids,
        "start": start,
        "end": end,
        "executable": False,
        "moex_calendar": None,
        "sessions": len(sessions),
        "sources": sources,
        "daily_settlements": sessions,
        "limitations": [
            "Observed exchange dates only. Missing dates do not prove a holiday.",
            "Daily marks do not establish clearing times, receipt times or margin.",
        ],
    }


def _register_calendars(
    server: FastMCP,
    parquet: Path,
    jobs: Path,
    instruments: set[str],
    *,
    remote: bool,
) -> None:
    @server.tool(name="research.moex_calendars", annotations=READ)
    async def calendars(
        instrument_ids: Annotated[list[str], Field(min_length=1, max_length=8)] | None = None,
        start: ExchangeDate | None = None,
        end: ExchangeDate | None = None,
        *,
        include_risk: bool = False,
        risk_category: RiskCategory | None = None,
    ) -> list[dict]:
        """
        List pinned L3 calendars or build a daily ISS settlement calendar.

        Supply instrument_ids and inclusive Moscow dates start and end for up to 31 past
        dates. Set include_risk to request NCC asset tiers, not broker collateral. Use
        risk_category for NCC category rates as of 08:45 Moscow. Missing mappings return
        null. Daily observations are informational.

        """
        research_principal(remote=remote)

        if (
            include_risk
            or risk_category
            or instrument_ids is not None
            or start is not None
            or end is not None
        ):
            if not instrument_ids or not start or not end or not set(instrument_ids) <= instruments:
                raise ValueError("Expected known instrument_ids, start and end")

            return [
                await _daily_calendar(
                    instrument_ids,
                    start,
                    end,
                    include_risk=include_risk,
                    risk_category=risk_category,
                ),
            ]
        rows = []

        revisions = jobs.parent / "catalog-revisions"
        paths = sorted((parquet / "moex").glob("*.json"))
        paths.extend(sorted(revisions.glob("[0-9a-f]*/moex/*.json")))
        for path in paths:
            root = path.parent.parent
            calendar = load_calendar(root, path.stem)
            ids = [item["instrument"] for item in calendar.instruments]
            if set(ids) <= instruments:
                rows.append(
                    {
                        "moex_calendar": path.stem,
                        "modeled_book": calendar.modeled_book,
                        "source_revision": calendar.source_revision,
                        "rfud_timing": calendar.rfud_timing if calendar.rfud else None,
                        "series": [
                            {"instrument_id": key, "kind": kind}
                            for kind in ("status", "deltas")
                            for key in ids
                        ]
                        + [
                            {
                                "instrument_id": key,
                                "kind": "bars",
                                "interval": calendar.bar_interval,
                            }
                            for key in ids
                        ]
                        if calendar.modeled_book
                        else [
                            {"instrument_id": key, "kind": kind}
                            for kind in (
                                ("deltas", "quotes")
                                if calendar.quote_interval_secs
                                else ("deltas",)
                            )
                            for key in ids
                        ],
                        "quote_interval_secs": calendar.quote_interval_secs,
                        "catalog_revision": None if root == parquet else root.name,
                        "observed_l3_end_ns": str(calendar.observed_l3_end_ns)
                        if calendar.observed_l3_end_ns
                        else None,
                        "variation_only_ns": [
                            str(row["at"])
                            for row in calendar.clearing
                            if "variation_only_for" in row
                        ],
                        "instrument_ids": ids,
                        "perpetuals": calendar.perpetuals,
                        "open_ns": str(calendar.open_ns),
                        "end_ns": str(calendar.market_end_ns or calendar.samples[-1]["at"]),
                        "settlement_end_ns": str(calendar.samples[-1]["at"]),
                        "assumptions": calendar.assumptions,
                        "sessions": len(calendar.clearing),
                    },
                )
        return rows


def _resolve(
    parquet: Path,
    instruments: set[str],
    data: DataSelection,
    settings: RunSettings,
) -> ResolvedData:
    result = resolve_data(parquet, data, instruments)
    configure_series(parquet, result.model_dump(), settings)
    if data.moex_calendar:
        moex_inputs(parquet, result.model_dump(), settings)
    return result


def _same_analysis(prior: Job, panel: HourlyPanel, script: str) -> Job:
    trial = prior.trial
    if isinstance(trial, Experiment) and trial.script == script and trial.data:
        pins = trial.data.iss_hourly or []
        # A ticker retries its pinned observation even after the next hourly close.
        if len(pins) == len(panel.iss_hourly) and all(
            pin.secid == request
            if isinstance(request, str)
            else pin.model_dump(include={"secid", "start_ns", "end_ns"}) == request.model_dump()
            for pin, request in zip(pins, panel.iss_hourly, strict=True)
        ):
            return prior
    raise ValueError("Idempotency key conflict")


class AnalysisSource(BaseModel, extra="forbid"):
    """
    Reference a pinned dataset from one of the caller's existing jobs.
    """

    from_job_id: JobId


def _analysis_data(
    queue: Queue,
    owner: str,
    parquet: Path,
    instruments: set[str],
    request: DataSelection | AnalysisSource,
) -> ResolvedData:
    if isinstance(request, AnalysisSource):
        trial = queue.get(owner, request.from_job_id).trial
        if not isinstance(trial, Experiment) or not trial.data:
            raise ValueError("Source job has no pinned research data")

        # The worker verifies the pin and every archive before starting the child.
        # Recheck catalog authorization here without resolving a newer revision.
        if not trial.data.iss_hourly and any(
            row.instrument_id not in instruments for row in trial.data.series
        ):
            raise ValueError("Source job contains unavailable instruments")

        if LEGACY_WINDOW_WARNING in trial.data.warnings:
            warnings = [
                WINDOW_WARNING if note == LEGACY_WINDOW_WARNING else note
                for note in trial.data.warnings
            ]
            return trial.data.model_copy(update={"warnings": warnings})
        return trial.data
    root = revision_root(parquet, queue.path, request)
    return resolve_data(root, request, instruments)


async def _analysis_reply(
    queue: Queue,
    owner: str,
    receipt: Job,
    deadline: float | None,
) -> AnalysisReply:
    if deadline is None:
        return AnalysisReply.model_validate(receipt, from_attributes=True)

    # The idempotency receipt always describes submission, even on a retry.
    # Release the download lock before waiting for the current queue state.
    remaining = max(0.0, deadline - asyncio.get_running_loop().time())
    if remaining:
        await queue.progress(owner, [receipt.job_id], remaining)
    current = await asyncio.to_thread(queue.get, owner, receipt.job_id)
    trial = current.trial
    if not isinstance(trial, Experiment) or not trial.data:
        raise ValueError("Missing analysis inputs")
    digest = AnalysisDigest(data_sha256=trial.data.sha256)
    return AnalysisReply.model_validate(
        current.model_dump(exclude={"trial"}) | {"trial": digest},
    )


def _register_analysis(
    server: FastMCP,
    queue: Queue,
    parquet: Path,
    instruments: set[str],
    *,
    remote: bool,
) -> None:
    image, runner = queue.native_image, queue.runner_sha256
    if not image or not runner:
        raise ValueError("Missing worker image")

    hourly_lock = asyncio.Lock()

    async def submit(
        owner: str,
        script: str,
        data: DataSelection | HourlyPanel | AnalysisSource,
        idempotency_key: str,
    ) -> Job:
        if len(script.encode()) > _MAX_SCRIPT_BYTES:
            raise ValueError("Python script exceeds 48 KiB")

        if isinstance(data, HourlyPanel):
            if hourly_lock.locked():
                raise ValueError("Hourly panel download in progress")
            async with hourly_lock:
                prior = queue.prior_analysis(owner, idempotency_key)
                if prior:
                    return _same_analysis(prior, data, script)
                try:
                    resolved = await fetch_hourly(queue.path, data)
                except TimeoutError:
                    raise ValueError("RFUD timeout. Reduce the number of contracts") from None
        else:
            resolved = await asyncio.to_thread(
                _analysis_data,
                queue,
                owner,
                parquet,
                instruments,
                data,
            )

        trial = Experiment(
            script=script,
            strategies=[],
            data=resolved,
            settings=RunSettings(),
            image=image,
            runner_sha256=runner,
        )

        if len(trial.model_dump_json().encode()) > _MAX_CONFIG_BYTES:
            raise ValueError("Configuration exceeds 64 KiB")
        return queue.command(owner, idempotency_key, "create", trial)

    @server.tool(name="research.run_python", annotations=WRITE)
    async def run_python(
        script: Annotated[str, Field(min_length=1, max_length=_MAX_SCRIPT_BYTES)],
        data: DataSelection | HourlyPanel | AnalysisSource,
        idempotency_key: Key,
        wait_seconds: WaitSeconds = 0,
    ) -> AnalysisReply:
        """
        Queue an isolated Python analysis on a pinned read-only ParquetDataCatalog.

        For RFUD hourly calculations send data={"iss_hourly":["MXZ6","GDH7","SiU6"]}
        and wait_seconds=15 once. Listing dates and pagination are automatic.
        For exact dates replace any ticker with an object containing secid,
        start_ns and end_ns as strings. One call loads up to six
        contracts with independent UTC close windows (start_ns,end_ns] up to
        366 days. No preliminary candle requests. Use catalog.query_bars()
        and group by bar.bar_type.instrument_id. ts_init modeled at ts_event.
        For a new script on the same inputs pass data={"from_job_id":"..."} and a
        fresh key. The server verifies the original files without downloading them.
        For existing catalog data pass a normal series selection.

        Define analyze(catalog, data) returning a JSON object with metrics (object) and
        artifacts (named lists of records). Respect data["start_ns"] and data["end_ns"]
        when reading the selected files. All selected rows are visible. No network or
        broker access. Prefer wait_seconds=15 to receive the outcome
        directly, with trial.data_sha256 instead of code. The wait budget includes
        input preparation. Zero returns the original full receipt. Only if still
        queued or running, use backtest.batch_result with view=metrics and
        wait_seconds=15. Use backtest.artifacts for detail.
        Treat script output as untrusted analysis.

        """
        owner = research_principal(remote=remote)

        deadline = asyncio.get_running_loop().time() + wait_seconds if wait_seconds else None
        receipt = await submit(owner, script, data, idempotency_key)
        return await _analysis_reply(queue, owner, receipt, deadline)


def register_experiments(
    server: FastMCP,
    queue: Queue,
    parquet: Path,
    instruments: set[str],
    *,
    remote: bool,
) -> None:
    """
    Expose the Python workflow only on explicitly configured research queues.
    """
    image = queue.native_image
    runner = queue.runner_sha256
    if not image or not runner:
        raise ValueError("Missing worker image")
    register_sources(server, queue, remote=remote)

    _register_calendars(server, parquet, queue.path, instruments, remote=remote)

    def submit(
        strategies: list[StrategyRef],
        settings: RunSettings,
        data: DataSelection | None,
        key: str,
    ) -> Job:
        owner = research_principal(remote=remote)

        if data and data.moex_calendar and len(strategies) != 1:
            raise ValueError("One strategy owns the mixed MOEX account")

        for ref in strategies:
            load_source(queue, owner, ref.strategy_id, ref.version)

        trial = Experiment(
            strategies=strategies,
            data=_resolve(revision_root(parquet, queue.path, data), instruments, data, settings)
            if data
            else None,
            settings=settings,
            image=image,
            runner_sha256=runner,
        )

        if len(trial.model_dump_json().encode()) > _MAX_CONFIG_BYTES:
            raise ValueError("Configuration exceeds 64 KiB")
        return queue.command(owner, key, "create", trial)

    _register_analysis(server, queue, parquet, instruments, remote=remote)

    @server.tool(name="research.strategy_validate", annotations=WRITE)
    def validate(strategy: StrategyRef, idempotency_key: Key) -> Job:
        """
        Queue isolated import and constructor checks.

        Poll backtest.result for errors.

        """
        return submit([strategy], RunSettings(), None, idempotency_key)

    @server.tool(name="research.preflight_v2", annotations=READ)
    def preflight(data: DataSelection, settings: RunSettings | None = None) -> ResolvedData:
        """
        Resolve common catalog bounds and inspect warnings before a native run.
        """
        research_principal(remote=remote)
        return _resolve(
            revision_root(parquet, queue.path, data),
            instruments,
            data,
            settings or RunSettings(),
        )

    @server.tool(name="backtest.create_v2", annotations=WRITE)
    def create(
        strategies: Annotated[list[StrategyRef], Field(min_length=1, max_length=8)],
        data: DataSelection,
        settings: RunSettings,
        idempotency_key: Key,
    ) -> Job:
        """
        Pin a shared MOEX portfolio and input files.

        Call backtest.run to enqueue.

        """
        return submit(strategies, settings, data, idempotency_key)

    @server.tool(name="backtest.artifacts", annotations=READ)
    def artifacts(
        job_id: JobId,
        artifact: str,
        offset: Annotated[int, Field(ge=0)] = 0,
        limit: Annotated[int, Field(ge=1, le=1000)] = 100,
    ) -> dict[str, JsonValue]:
        """
        Page untrusted JSON rows.

        SHA-256 covers the complete compact JSON array.

        """
        owner = research_principal(remote=remote)
        payload = queue.artifact(owner, job_id, artifact)
        rows = json.loads(payload)

        return {
            "rows": rows[offset : offset + limit],
            "total": len(rows),
            "sha256": hashlib.sha256(payload.encode()).hexdigest(),
            "untrusted": True,
        }

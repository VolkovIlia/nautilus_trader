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

import hashlib
import json
from pathlib import Path
from typing import Annotated

from mcp.server.fastmcp import FastMCP
from pydantic import Field
from pydantic import JsonValue

from nautilus_mcp.history import READ
from nautilus_mcp.jobs import WRITE
from nautilus_mcp.jobs import Experiment
from nautilus_mcp.jobs import Job
from nautilus_mcp.jobs import JobId
from nautilus_mcp.jobs import Key
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import StrategyRef
from nautilus_mcp.jobs import research_principal
from nautilus_mcp.moex_calendar import load_calendar
from nautilus_mcp.native_run import RunSettings
from nautilus_mcp.native_run import configure_series
from nautilus_mcp.native_run import moex_inputs
from nautilus_mcp.research_data import DataSelection
from nautilus_mcp.research_data import ResolvedData
from nautilus_mcp.research_data import resolve_data
from nautilus_mcp.research_data import revision_root
from nautilus_mcp.sources import load_source
from nautilus_mcp.sources import register_sources


_MAX_CONFIG_BYTES = 65536


def _register_calendars(
    server: FastMCP,
    parquet: Path,
    instruments: set[str],
    *,
    remote: bool,
) -> None:
    @server.tool(name="research.moex_calendars", annotations=READ)
    def calendars() -> list[dict]:
        """
        List operator-pinned MOEX L3 clearing calendars and contract inventories.
        """
        research_principal(remote=remote)
        rows = []

        for path in sorted((parquet / "moex").glob("*.json")):
            calendar = load_calendar(parquet, path.stem)
            ids = [item["instrument"] for item in calendar.instruments]
            if set(ids) <= instruments:
                rows.append(
                    {
                        "moex_calendar": path.stem,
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

    _register_calendars(server, parquet, instruments, remote=remote)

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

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
Inspect operator-selected MOEX event-store snapshots on disposable LiveNodes.
"""

import asyncio
import json
import os
import sys
import tomllib
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated
from typing import Literal
from typing import Self
from uuid import UUID

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field
from pydantic import model_validator

from nautilus_mcp.history import READ
from nautilus_mcp.monitoring import Alias


_UUID_VERSION = 4
_Instrument = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]{1,128}\.MOEX$")]


class _Run(BaseModel, extra="forbid"):
    base_dir: Path
    instance_id: str
    run_id: str = Field(pattern=r"^[0-9]{1,20}-[a-f0-9]{8}$")
    trader_id: str = Field(pattern=r"^[a-zA-Z0-9_-]+-[a-zA-Z0-9_]+$", max_length=128)
    instruments: list[_Instrument] = Field(min_length=1, max_length=64)
    accounts: list[str] = Field(default_factory=list, max_length=64)
    readers: set[str] = Field(default_factory=set)
    local: bool = Field(default=False, strict=True)

    @model_validator(mode="after")
    def check_scope(self) -> Self:
        instance = UUID(self.instance_id)

        if (
            not self.base_dir.is_absolute()
            or instance.version != _UUID_VERSION
            or str(instance) != self.instance_id
            or not (self.local or self.readers)
            or any(not v.strip() for v in [*self.accounts, *self.readers])
            or len(set(self.instruments)) != len(self.instruments)
            or len(set(self.accounts)) != len(self.accounts)
        ):
            raise ValueError("Invalid snapshot scope")
        return self


class _Settings(BaseModel, extra="forbid"):
    runs: dict[Alias, _Run] = Field(min_length=1, max_length=128)


class _Counts(BaseModel, extra="forbid"):
    instruments: int
    status_gaps: list[_Instrument]
    accounts: int
    orders: int
    open_orders: int
    positions: int
    open_positions: int


class _Projection(_Counts):
    checks: dict[str, str]


class Recovery(_Counts):
    """
    Summarize scoped cache evidence without disclosing account or run identifiers.
    """

    alias: Alias
    broker_checked: Literal[False] = False
    trading_enabled: Literal[False] = False


class Restart(Recovery):
    """
    Compare scoped cache projections after explicit replay and automatic recovery.
    """

    matched: bool
    differences: list[str]


async def _inspect(root: Path, run: _Run, *, replay: bool, compare: bool) -> _Projection:
    request = run.model_dump(mode="json", exclude={"local", "readers"})
    request.update(replay=replay, compare=compare)
    (root / "request.json").write_text(json.dumps(request), encoding="utf-8")
    result = root / "result.json"
    result.unlink(missing_ok=True)
    env = {k: os.environ[k] for k in ("SYSTEMROOT", "WINDIR") if k in os.environ}
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-I",
        str(Path(__file__).with_name("_recover.py").resolve()),
        cwd=root,
        env=env,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        async with asyncio.timeout(45):
            if await process.wait() != 0:
                raise ValueError("Native inspection failed")
    finally:
        if process.returncode is None:
            with suppress(ProcessLookupError):
                process.kill()
            await process.wait()

    return _Projection.model_validate_json(result.read_bytes())


def _compare(alias: str, replay: _Projection, automatic: _Projection | None) -> Restart:
    if automatic is None:
        raise ValueError("Recovery snapshot unavailable")
    differences = [
        key for key, value in replay.checks.items() if automatic.checks.get(key) != value
    ]
    counts = replay.model_dump(exclude={"checks"})
    if counts != automatic.model_dump(exclude={"checks"}):
        differences.append("summary")

    return Restart(
        alias=alias,
        **counts,
        matched=not differences,
        differences=sorted(differences),
    )


def _load(path: Path) -> dict[str, _Run]:
    try:
        return _Settings.model_validate(tomllib.loads(path.read_text(encoding="utf-8"))).runs
    except (OSError, ValueError):
        raise ValueError("Invalid private recovery settings") from None


def register_recovery(server: FastMCP, path: Path) -> Callable[[], list[str]]:
    """
    Restrict offline recovery to private instance snapshots and authorized readers.
    """
    sources = _load(path)
    remote = server.settings.auth is not None
    lock = asyncio.Lock()

    def allowed() -> list[str]:
        if not remote:
            return sorted(k for k, v in sources.items() if v.local)
        token = get_access_token()
        if not token or not token.subject or not {"read", "recovery"} <= set(token.scopes):
            return []
        return sorted(k for k, v in sources.items() if token.subject in v.readers)

    async def inspect(alias: str, *, compare: bool) -> tuple[_Projection, _Projection | None]:
        if alias not in allowed():
            raise ValueError("Recovery access required")

        if lock.locked():
            raise ValueError("Recovery inspection in progress")
        run = sources[alias]
        try:
            async with lock:
                with TemporaryDirectory() as folder:
                    root = Path(folder)
                    replay = await _inspect(root, run, replay=True, compare=compare)
                    restart = (
                        await _inspect(root, run, replay=False, compare=True) if compare else None
                    )
                    return replay, restart
        except (OSError, ValueError, RuntimeError, TypeError):
            raise ValueError("Recovery snapshot unavailable") from None

    @server.tool(name="node.recovery", annotations=READ)
    async def recovery(alias: Alias) -> Recovery:
        """
        Replay a MOEX journal in isolation and report counts and status gaps.

        No strategies run and no broker connection or trading permission is established.

        """
        replay, _ = await inspect(alias, compare=False)
        return Recovery(alias=alias, **replay.model_dump(exclude={"checks"}))

    @server.tool(name="reconciliation.restart", annotations=READ)
    async def restart(alias: Alias) -> Restart:
        """
        Compare replay with a halted sandbox restart on separate copies.

        The requested parent must be selected by LiveNode. Counts and gaps describe
        replay. Matching cache observations do not establish broker agreement or trading
        readiness.

        """
        replay, automatic = await inspect(alias, compare=True)
        return _compare(alias, replay, automatic)

    return allowed

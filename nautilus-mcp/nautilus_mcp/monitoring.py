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
Read bounded, sanitized health events from the native sandbox soak process.
"""

import asyncio
import json
import time
from collections.abc import Callable
from pathlib import Path
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.snapshots import READ


MAX_RECORD = 1024
SAMPLE_TIMEOUT_NS = 60_000_000_000
CHECKPOINT_TIMEOUT_SECS = 960
WINDOW = 256 * 1024
Alias = Annotated[str, Field(pattern=r"^[a-zA-Z][a-zA-Z0-9_-]{0,63}$")]
Kind = Literal["sample", "checkpoint", "resubscribe", "gap", "error", "invalid"]


class Event(BaseModel):
    """
    Expose only recognized numeric fields and fixed event categories.
    """

    kind: Kind
    time_ns: str | None = None
    uptime_secs: int | None = None
    rss_bytes: str | None = None
    quotes: int | None = None
    max_delay_ns: str | None = None
    audit_ns: str | None = None


class Diagnostics(BaseModel):
    """
    Describe the latest sample and warnings within one bounded log window.
    """

    account: Alias
    truncated: bool
    observed_ns: str
    latest: Event | None
    last_checkpoint: Event | None
    warnings: list[str]


def _number(value: object, *, signed: bool = False) -> int:
    if type(value) is not int or abs(value) >= 2**63 or (value < 0 and not signed):
        raise ValueError("Invalid metric")
    return value


def _parse(line: bytes) -> Event | None:
    if b"[ERROR]" in line or b"Traceback (" in line:
        return Event(kind="error")

    if b"subscription gap:" in line:
        return Event(kind="gap")

    if not line.startswith((b'{"sample_ns":', b'{"checkpoint":', b'{"rearm_ns":')):
        return None

    try:
        return _metric(line)
    except (ValueError, KeyError, TypeError, RecursionError):
        return Event(kind="invalid")


def _metric(line: bytes) -> Event:
    if len(line) > MAX_RECORD:
        raise ValueError("Oversized health record")
    row = json.loads(line)
    if "rearm_ns" in row:
        return Event(kind="resubscribe", time_ns=str(_number(row["rearm_ns"])))

    if "checkpoint" in row:
        label = row["checkpoint"]
        if not isinstance(label, str) or not label.startswith("reconcile-soak-"):
            raise ValueError("Invalid checkpoint")
        stamp = label.removeprefix("reconcile-soak-")
        if not stamp.isascii() or not stamp.isdecimal():
            raise ValueError("Invalid timestamp")

        return Event(
            kind="checkpoint",
            time_ns=str(_number(int(stamp))),
            audit_ns=str(_number(row["audit_ns"])),
        )
    delay = row["max_delay_ns"]

    return Event(
        kind="sample",
        time_ns=str(_number(row["sample_ns"])),
        uptime_secs=_number(row["uptime_secs"]),
        rss_bytes=str(_number(row["rss_bytes"])),
        quotes=_number(row["quotes"]),
        max_delay_ns=None if delay is None else str(_number(delay, signed=True)),
    )


def _read(path: Path) -> tuple[bool, list[Event]]:
    try:
        if not path.is_file():
            raise ValueError("Monitor unavailable")
        with path.open("rb") as stream:
            start = max(0, stream.seek(0, 2) - WINDOW)
            stream.seek(start)
            lines = stream.read(WINDOW).split(b"\n")
    except OSError:
        raise ValueError("Monitor unavailable") from None
    # Ignore a possibly clipped prefix and an uncommitted final line.
    complete = lines[1 if start else 0 : -1]
    return bool(start), [event for line in complete if (event := _parse(line)) is not None]


def _diagnose(account: str, events: list[Event], *, truncated: bool) -> Diagnostics:
    now = time.time_ns()
    latest = next((e for e in reversed(events) if e.kind == "sample"), None)
    check = next((e for e in reversed(events) if e.kind == "checkpoint"), None)
    warnings: set[str] = {e.kind for e in events if e.kind not in ("sample", "checkpoint")}
    if latest is None or latest.time_ns is None:
        warnings.add("missing_sample")
    else:
        if not 0 <= now - int(latest.time_ns) <= SAMPLE_TIMEOUT_NS:
            warnings.add("sample_clock_or_timeout")

        if latest.quotes == 0:
            warnings.add("empty_quote_window")

        if (
            latest.uptime_secs is not None
            and latest.uptime_secs > CHECKPOINT_TIMEOUT_SECS
            and check is None
        ):
            warnings.add("missing_checkpoint")

    if (
        check
        and check.time_ns
        and not 0 <= now - int(check.time_ns) <= CHECKPOINT_TIMEOUT_SECS * 10**9
    ):
        warnings.add("checkpoint_clock_or_timeout")

    return Diagnostics(
        account=account,
        truncated=truncated,
        observed_ns=str(now),
        latest=latest,
        last_checkpoint=check,
        warnings=sorted(warnings),
    )


def register_monitoring(server: FastMCP, resolve: Callable[[str], Path]) -> None:
    """
    Authorize the caller before opening an operator-selected file.
    """

    @server.tool(name="node.diagnostics", annotations=READ)
    async def diagnostics(account: Alias) -> Diagnostics:
        """
        Read sandbox process health and the latest visible reconciliation.
        """
        truncated, events = await asyncio.to_thread(_read, resolve(account))
        return _diagnose(account, events, truncated=truncated)

    @server.tool(name="monitoring.logs", annotations=READ)
    async def logs(account: Alias, limit: Annotated[int, Field(ge=1, le=100)] = 20) -> list[Event]:
        """
        Return recent sanitized sandbox events in file order.
        """
        _, events = await asyncio.to_thread(_read, resolve(account))
        return events[-limit:]

    @server.tool(name="monitoring.metrics", annotations=READ)
    async def metrics(account: Alias) -> Event:
        """
        Return the latest visible 30-second sample with its original timestamp.
        """
        latest = (await diagnostics(account)).latest
        if latest is None:
            raise ValueError("No complete sandbox sample")
        return latest

    @server.tool(name="monitoring.alerts", annotations=READ)
    async def alerts(account: Alias) -> list[str]:
        """
        Return warning categories in the last 256 KiB including stale observations.
        """
        return (await diagnostics(account)).warnings

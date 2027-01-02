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
Pin RFUD hourly evidence on the server and reconstruct analysis-only Parquet inputs.
"""

import asyncio
import hashlib
import json
import shutil
import time
from datetime import UTC
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.history import IssueWindow
from nautilus_mcp.market import ISS_BATCH_TIMEOUT_SECS
from nautilus_mcp.market import ISS_WINDOW_CONCURRENCY
from nautilus_mcp.market import MAX_HOURLY_SPAN
from nautilus_mcp.market import SECOND
from nautilus_mcp.market import SummaryRequest
from nautilus_mcp.market import _candle_window
from nautilus_mcp.market import _describe
from nautilus_mcp.market import _issue_history
from nautilus_mcp.market import _listing_window
from nautilus_mcp.moex_archive import read_archive
from nautilus_mcp.research_data import HourlyArchive
from nautilus_mcp.research_data import ResolvedData
from nautilus_mcp.research_data import SeriesSpec
from nautilus_trader.adapters.russian import MoexCandleHistory
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import MoexSecurity
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.model import BarType
from nautilus_trader.persistence import ParquetDataCatalog


_MAX_BYTES = 16 * 1024**2


class HourlyPanel(BaseModel, extra="forbid"):
    """
    Request one independent hourly window per RFUD contract in a single analysis.
    """

    iss_hourly: list[SummaryRequest] = Field(min_length=1, max_length=6)


def _selection(pins: list[HourlyArchive]) -> ResolvedData:
    encoded = json.dumps([pin.model_dump() for pin in pins], sort_keys=True).encode()

    return ResolvedData(
        series=[
            SeriesSpec(kind="bars", instrument_id=f"{pin.secid}-SPBFUT.MOEX", interval="1-HOUR")
            for pin in pins
        ],
        start_ns=str(min(int(pin.start_ns) for pin in pins) + 1),
        end_ns=str(max(int(pin.end_ns) for pin in pins)),
        sha256=hashlib.sha256(encoded).hexdigest(),
        iss_hourly=pins,
        warnings=[
            "RFUD analysis only. ts_init modeled at bar close. No executable prices or terms.",
            "Windows may be disjoint or sparse. Align by ts_event without forward filling.",
        ],
    )


async def _fetch(
    client: MoexHistoryClient,
    slots: asyncio.Semaphore,
    item: SummaryRequest,
    cutoff: int,
) -> tuple[HourlyArchive, bytes]:
    async with slots:
        secid = item if isinstance(item, str) else item.secid
        card, listing = await _describe(client, "RFUD", secid)
        if isinstance(item, str):
            start, end = _listing_window(card, "1-HOUR", cutoff)
            item = IssueWindow(secid=secid, start_ns=str(start), end_ns=str(end))
            _candle_window(item.start_ns, item.end_ns, "1-HOUR", MAX_HOURLY_SPAN)
        window = (int(item.start_ns), int(item.end_ns))
        card.check_bar_window(*window, time.time_ns())
        kind = BarType.from_str(f"{card.instrument_id}-1-HOUR-LAST-EXTERNAL")
        history = await _issue_history(client, listing, kind, window, "1-HOUR")
        rows = history.replay(assumed_delay_ns=0)
        if not rows:
            raise ValueError("Empty hourly history")
        digest, raw = history.to_archive()
        if len(raw) > _MAX_BYTES:
            raise ValueError("Oversized hourly archive")
        return HourlyArchive(**item.model_dump(), archive_sha256=digest, bars=len(rows)), raw


async def fetch_hourly(jobs: Path, panel: HourlyPanel) -> ResolvedData:
    """
    Validate the whole request and persist only complete, bounded sets of archives.
    """
    windows = panel.iss_hourly
    cutoff = time.time_ns()
    secids = [item if isinstance(item, str) else item.secid for item in windows]
    if len(set(secids)) != len(windows):
        raise ValueError("Duplicate RFUD issue")

    for item in windows:
        if isinstance(item, IssueWindow):
            _candle_window(item.start_ns, item.end_ns, "1-HOUR", MAX_HOURLY_SPAN)

    if shutil.disk_usage(jobs.parent).free < 2 * 1024**3:
        raise ValueError("Insufficient research space")
    client = MoexHistoryClient(timeout_secs=8)
    slots = asyncio.Semaphore(ISS_WINDOW_CONCURRENCY)
    async with asyncio.timeout(ISS_BATCH_TIMEOUT_SECS):
        results = await asyncio.gather(
            *(_fetch(client, slots, item, cutoff) for item in windows),
            return_exceptions=True,
        )
    complete = []
    failed = []

    for secid, result in zip(secids, results, strict=True):
        if isinstance(result, BaseException):
            failed.append(secid)
        else:
            complete.append(result)

    if failed:
        names = ", ".join(failed)
        raise ValueError(f"{names}: unavailable or outside RFUD trading dates")
    data = _selection([pin for pin, _ in complete])
    await asyncio.to_thread(_store, jobs, data.sha256, complete)
    return data


def _store(jobs: Path, digest: str, results: list[tuple[HourlyArchive, bytes]]) -> None:
    root = jobs.parent / "iss-analysis"
    if root.is_symlink():
        raise ValueError("Invalid archive root")
    root.mkdir(exist_ok=True, mode=0o700)
    target = root / digest
    with TemporaryDirectory(dir=root) as temp:
        folder = Path(temp) / "panel"
        folder.mkdir(mode=0o700)
        for pin, raw in results:
            (folder / pin.archive_sha256).write_bytes(raw)
        try:
            folder.rename(target)
        except OSError:
            if (
                target.is_symlink()
                or not target.is_dir()
                or any(
                    read_archive(target / pin.archive_sha256, _MAX_BYTES) != raw
                    for pin, raw in results
                )
            ):
                raise


def snapshot_hourly(jobs: Path, data: ResolvedData, destination: Path) -> None:
    """
    Verify each native archive against its pinned mapping before starting the child.
    """
    pins = data.iss_hourly
    root = jobs.parent / "iss-analysis" / data.sha256
    if not pins or _selection(pins) != data or root.is_symlink() or root.parent.is_symlink():
        raise ValueError("Invalid analysis panel")
    catalog = ParquetDataCatalog(str(destination))

    for item, pin in zip(data.series, pins, strict=True):
        history = MoexCandleHistory.from_archive(
            read_archive(root / pin.archive_sha256, _MAX_BYTES),
            pin.archive_sha256,
            security=MoexSecurity("futures", "forts", "RFUD", pin.secid),
            mapping=RussianBarMapping(BarType.from_str(item.identifier), 9, 0, "1"),
            start=datetime.fromtimestamp(int(pin.start_ns) // SECOND, UTC),
            end=datetime.fromtimestamp(int(pin.end_ns) // SECOND, UTC),
        )
        rows = history.replay(assumed_delay_ns=0)
        if len(rows) != pin.bars:
            raise ValueError("Unexpected hourly bar count")
        catalog.write_bars(rows)

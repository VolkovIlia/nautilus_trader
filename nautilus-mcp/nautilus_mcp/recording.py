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
Record T-Bank sandbox depth and public trades in one data-only LiveNode.
"""

import asyncio
import hashlib
import json
import os
import re
import shutil
import threading
import time
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated
from typing import Self

from mcp.server.fastmcp import FastMCP
from pydantic import Field
from pydantic import JsonValue
from pydantic import SecretStr
from pydantic import TypeAdapter

from nautilus_mcp.catalog_write import principal
from nautilus_mcp.history import DATA_TYPES
from nautilus_mcp.history import READ
from nautilus_mcp.history import Nanos
from nautilus_mcp.history import depth_row
from nautilus_mcp.history import trade_row
from nautilus_mcp.jobs import WRITE
from nautilus_mcp.jobs import JobId
from nautilus_mcp.jobs import Key
from nautilus_mcp.jobs import WaitSeconds
from nautilus_mcp.market import MOSCOW
from nautilus_mcp.market import Selection
from nautilus_mcp.moex_archive import MAX_ARCHIVE
from nautilus_mcp.moex_archive import read_archive
from nautilus_mcp.moex_archive import verify_perpetual_archive
from nautilus_mcp.moex_calendar import _payment
from nautilus_mcp.paper_clearing import confirmed_panel
from nautilus_mcp.paper_limits import best_quote
from nautilus_mcp.recorded_margin import margin_at
from nautilus_mcp.recorded_margin import publish_margins
from nautilus_mcp.recorded_margin import record_margin
from nautilus_mcp.research_data import DataSelection
from nautilus_mcp.research_data import SeriesSpec
from nautilus_mcp.research_data import _validate_files
from nautilus_mcp.research_data import resolve_data
from nautilus_trader.adapters.russian import TBANK_CLIENT_ID
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import TBankDataClientConfig
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.common import DataActor
from nautilus_trader.live import LiveNode
from nautilus_trader.model import BookType
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import OrderBookDepth
from nautilus_trader.model import TradeTick
from nautilus_trader.persistence import ParquetDataCatalog


_STATUS_LIMIT = 250_000
_FLUSH_COUNT = 2048
_FLUSH_SECONDS = 30
_LIST_PAGE = 25
_Duration = Annotated[int, Field(ge=1, le=86400, strict=True)]
_Limit = Annotated[int, Field(ge=1, le=250000, strict=True)]
_SAVE_SECONDS = 2
SelectionReader = Callable[[list[str]], Awaitable[tuple[str, list[InstrumentId]]]]
NodeFactory = Callable[
    [TBankInstrumentProvider, SecretStr, list],
    tuple[LiveNode, TBankDataClientConfig],
]


def _save(root: Path, state: dict, name: str = "status") -> None:
    temp = root / f"{name}.tmp"
    with temp.open("wb") as stream:
        stream.write(json.dumps(state, allow_nan=False).encode())
        if name == "checkpoint" or state.get("status") == "published":
            stream.flush()
            os.fsync(stream.fileno())
    temp.replace(root / f"{name}.json")


def _hash(file: Path) -> str:
    with file.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _panel(source: Path, revision: str, specs: list[SeriesSpec]) -> dict | None:
    # A rare trade must not truncate the independently usable depth history.
    catalog = ParquetDataCatalog(str(source))
    coverage = [catalog.get_intervals(DATA_TYPES[item.kind], item.identifier) for item in specs]
    start = max(min(lo for lo, _ in spans) for spans in coverage)
    end = min(max(hi for _, hi in spans) for spans in coverage)
    # A sparse file may span the common window without a single receipt in it.
    # Preserve each verified stream even when the joint panel cannot be built.
    if start > end or (
        len(specs) > 1
        and any(
            not catalog.query_metadata(DATA_TYPES[item.kind], [item.identifier], start, end)
            for item in specs
        )
    ):
        return None
    data = resolve_data(
        source,
        DataSelection(series=specs, catalog_revision=revision),
        {item.instrument_id for item in specs},
    )
    return data.model_dump(exclude={"warnings", "sha256"})


def _publish_capture(source: Path, jobs: Path, state: dict, files: dict[Path, str]) -> None:
    # Address the entire verified capture, including files outside the common
    # window. Each worker still pins and verifies its specific selection.
    manifest = {key.as_posix(): digest for key, digest in files.items()}
    payload = json.dumps(manifest, sort_keys=True).encode()
    revision = hashlib.sha256(payload).hexdigest()
    (source / "recording.json").write_bytes(payload)
    series = state["series"]
    depth = []
    trades = []
    statuses = []
    groups = {"depth": depth, "quotes": depth, "trades": trades, "status": statuses}
    streams = []

    for key, row in series.items():
        for kind in ("depth", "quotes", "trades", "status"):
            if not row.get(kind):
                continue
            spec = SeriesSpec(kind=kind, instrument_id=key)
            groups[kind].append(spec)
            stream = _panel(source, revision, [spec])
            if stream is None:
                raise ValueError("Missing recording series")
            streams.append(stream)

    state["streams"] = streams
    state["status"] = "incomplete"

    if all(row["depth"] for row in series.values()):
        books = [item for item in depth if item.kind == "depth"]
        panel = _panel(source, revision, books)
        if panel:
            state["depth_data"] = panel
            data = panel if books == depth else _panel(source, revision, depth)
            if data:
                state["data"] = data
                state["status"] = "published"
                if len(trades) == len(series):
                    state["joint_data"] = _panel(source, revision, depth + trades)

            if len(statuses) == len(series) and all(
                int(row["first_status_ns"]) < int(row["first_depth_ns"]) for row in series.values()
            ):
                _add_depth_replay(source, revision, state, statuses, depth)
        else:
            state["depth_data"] = None

    _install_revision(source, jobs, revision, files)


def _add_depth_replay(
    source: Path,
    revision: str,
    state: dict,
    statuses: list[SeriesSpec],
    books: list[SeriesSpec],
) -> None:
    # Derived quotes can disappear when one side empties. Retain all depth
    # receipts through the common book end, even if quote windows are disjoint.
    series = state["series"]
    end = int(state["depth_data"]["end_ns"])
    receipts = {
        (item["instrument_id"], item["kind"]): stream
        for stream in state["streams"]
        for item in stream["series"]
    }
    included = [
        item for item in books if int(receipts[item.instrument_id, item.kind]["start_ns"]) <= end
    ]

    replay = DataSelection(
        series=[*statuses, *included],
        catalog_revision=revision,
        start_ns=str(min(int(row["first_status_ns"]) for row in series.values())),
        end_ns=str(end),
    )

    state["replay_data"] = resolve_data(source, replay, set(series)).model_dump(
        exclude={"warnings", "sha256"},
    )


def _install_revision(source: Path, jobs: Path, revision: str, files: dict[Path, str]) -> None:
    revisions = jobs.parent / "catalog-revisions"
    revisions.mkdir(mode=0o700, exist_ok=True)
    target = revisions / revision
    try:
        source.rename(target)
    except OSError:
        if target.is_symlink() or not target.is_dir():
            raise

        if (target / "recording.json").is_file() and _hash(target / "recording.json") != revision:
            raise ValueError("Recording manifest differs from checkpoint") from None
        _validate_files(target, set(files))
        if {path.relative_to(target) for path in target.rglob("*.parquet")} != set(files) or any(
            _hash(target / path) != digest for path, digest in files.items()
        ):
            raise ValueError("Published recording differs from checkpoint") from None


def _publish_checkpoint(root: Path, jobs: Path) -> dict:
    # Ignore all files outside the last atomic checkpoint, including a depth
    # file whose matching quotes were still being written at interruption.
    checkpoint = json.loads((root / "checkpoint.json").read_bytes())
    state = checkpoint["progress"]
    source = (root / "capture").resolve(strict=True)
    files = {Path(key): digest for key, digest in checkpoint["files"].items()}
    _validate_files(source, set(files))
    if source != root.resolve() / "capture" or not files:
        raise ValueError("Invalid recording directory")
    with TemporaryDirectory(dir=root) as directory:
        copy = Path(directory) / "snapshot"
        for relative, digest in files.items():
            dest = copy / relative
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source / relative, dest)
            if _hash(dest) != digest:
                raise ValueError("Recording checksum mismatch")
        observations = state.get("margin_observations", {})
        if observations and all("history_sha256" in row for row in observations.values()):
            parent = root.parent if state.get("source") == "tbank_rest" else root
            for old, new in publish_margins(parent, copy, observations):
                del files[old]
                files[new] = _hash(copy / new)
        _publish_capture(copy, jobs, state, files)
    return state


def _finish(state: dict, fallback: dict) -> None:
    state["stream_status"] = state["status"]
    state["fallback"] = fallback
    if "data" in state:
        state["data_source"] = "tbank_exchange_stream"
    elif "data" in fallback:
        state["data_source"] = "tbank_rest"
        state["data"] = fallback["data"]
        state["status"] = "published"
    elif fallback["status"] == "incomplete" and state["status"] == "empty":
        state["status"] = "incomplete"


def _recover(root: Path, jobs: Path) -> None:
    if (root / "checkpoint.json").is_file():
        state = _publish_checkpoint(root, jobs)
    else:
        state = json.loads((root / "status.json").read_bytes())
        state["series"] = {key: _empty_series() for key in state["series"]}
        state["status"] = "empty"

    if (root / "rest" / "checkpoint.json").is_file():
        _finish(state, _publish_checkpoint(root / "rest", jobs))
    else:
        state.pop("fallback", None)
        if "data" in state:
            state["data_source"] = "tbank_exchange_stream"
    state["recovered"] = True
    state["recovered_ns"] = str(time.time_ns())
    _save(root, state)


def _empty_series() -> dict:
    return {
        "depth": 0,
        "quotes": 0,
        "trades": 0,
        "last_trade_ns": "0",
        "max_trade_gap_ns": "0",
        "last_ns": "0",
        "max_gap_ns": "0",
    }


class _Capture:
    def __init__(self, keys: list[InstrumentId], root: Path, state: dict) -> None:
        super().__init__()
        self.keys = keys
        self.root = root
        self.progress = state
        (root / "capture").mkdir(mode=0o700)
        self.catalog = ParquetDataCatalog(str(root / "capture"))
        self.pending: dict[InstrumentId, list[OrderBookDepth]] = {key: [] for key in keys}
        self.trades: dict[InstrumentId, list[TradeTick]] = {key: [] for key in keys}
        self.statuses: dict[InstrumentId, list[InstrumentStatus]] = {key: [] for key in keys}
        self.status_count = 0
        self.trade_count = 0
        self.started = False
        self.failed = False
        self.count = 0
        self.files: dict[str, str] = {}
        self.flushed = 0
        self.last_flush = time.monotonic()
        self.saved = 0.0

    def at_limit(self) -> bool:
        return max(self.count, self.trade_count) >= self.progress["limit"]

    def on_trade(self, trade: TradeTick) -> None:
        if self.failed or self.at_limit():
            return
        self.failed = True
        key = trade.instrument_id
        if key not in self.trades or not 0 < trade.ts_event <= trade.ts_init <= time.time_ns():
            return
        series = self.progress["series"][str(key)]
        last = int(series.get("last_trade_ns", 0))
        if last and trade.ts_init <= last:
            return

        if last:
            series["max_trade_gap_ns"] = str(
                max(int(series.get("max_trade_gap_ns", 0)), trade.ts_init - last),
            )
        series.setdefault("first_trade_ns", str(trade.ts_init))
        series["last_trade_ns"] = str(trade.ts_init)
        series["latest_trade"] = trade_row(trade).model_dump()
        series["trades"] = series.get("trades", 0) + 1
        self.trades[key].append(trade)
        self.trade_count += 1
        self.failed = False

    def on_book_depth(self, depth: OrderBookDepth) -> None:
        if self.failed or self.at_limit():
            return
        self.failed = True
        key = depth.instrument_id
        now = time.time_ns()
        if key not in self.pending or not 0 < depth.ts_event <= depth.ts_init <= now:
            return
        series = self.progress["series"][str(key)]
        last = int(series["last_ns"])
        if last and depth.ts_init <= last:
            return

        if last:
            series["max_gap_ns"] = str(max(int(series["max_gap_ns"]), depth.ts_init - last))
        series.setdefault("first_depth_ns", str(depth.ts_init))
        series["last_ns"] = str(depth.ts_init)
        series["depth"] += 1
        series["latest"] = depth_row(depth).model_dump()
        self.pending[key].append(depth)
        self.count += 1
        self.failed = False

    def checkpoint(self, now: float) -> None:
        total = self.count + self.trade_count + self.status_count
        if total - self.flushed >= _FLUSH_COUNT or (
            total > self.flushed and now - self.last_flush >= _FLUSH_SECONDS
        ):
            if shutil.disk_usage(self.root).free < 2 * 1024**3:
                raise RuntimeError("Low disk space")
            self.flush()
            self.last_flush = now

        if now - self.saved >= _SAVE_SECONDS:
            _save(self.root, self.progress)
            self.saved = now

    def flush(self) -> None:
        changed = []

        for key, rows in self.pending.items():
            if not rows:
                continue
            changed.append(Path(self.catalog.write_order_book_depths(rows)))
            quotes = []

            for row in rows:
                quote = best_quote(row)
                if quote is not None:
                    quotes.append(quote)

            if quotes:
                changed.append(Path(self.catalog.write_quotes(quotes)))
                series = self.progress["series"][str(key)]
                series.setdefault("first_quote_ns", str(quotes[0].ts_init))
                series["quotes"] += len(quotes)
            rows.clear()

        changed.extend(self._flush_statuses())

        for ticks in self.trades.values():
            if ticks:
                changed.append(Path(self.catalog.write_trades(ticks)))
                ticks.clear()

        if changed:
            self._commit(changed)

    def _flush_statuses(self) -> list[Path]:
        changed = []

        for events in self.statuses.values():
            if events:
                changed.append(Path(self.catalog.write_instrument_statuses(events)))
                events.clear()
        return changed

    def _commit(self, changed: list[Path]) -> None:
        source = (self.root / "capture").resolve()
        if not self.files:
            # Include the instrument definitions on the first successful flush.
            changed = [file.relative_to(source) for file in source.rglob("*.parquet")]
        _validate_files(source, set(changed))
        for relative in changed:
            self.files[relative.as_posix()] = _hash(source / relative)
        self.flushed = self.count + self.trade_count + self.status_count
        self.progress["checkpoint_statuses"] = self.status_count
        self.progress["checkpoint_depth"] = self.count
        self.progress["checkpoint_trades"] = self.trade_count
        _save(self.root, {"progress": self.progress, "files": self.files}, "checkpoint")

    def publish(self, jobs: Path) -> None:
        self.flush()

        if self.flushed:
            published = _publish_checkpoint(self.root, jobs)
            for name in ("data", "depth_data", "streams", "status", "joint_data", "replay_data"):
                if name in published:
                    self.progress[name] = published[name]
        else:
            self.progress["status"] = "empty"


_QUIET_SECONDS = 5
_MAX_AGE_NS = 60_000_000_000


class _Fallback:
    """
    Collect REST snapshots independently of the exchange subscription.
    """

    def __init__(
        self,
        actor: "_DepthRecorder",
        provider: TBankInstrumentProvider,
        client: TBankHistoryClient,
    ) -> None:
        self.provider = provider
        self.client = client
        root = actor.root / "rest"
        root.mkdir(mode=0o700)

        state = {
            "source": "tbank_rest",
            "status": "waiting",
            "limit": actor.progress["limit"],
            "series": {str(key): _empty_series() for key in actor.keys},
        }

        state["margin_observations"] = actor.progress.setdefault("margin_observations", {})
        actor.progress["fallback"] = state
        self.capture = _Capture(actor.keys, root, state)

    async def poll(self, actor: "_DepthRecorder", stop: threading.Event) -> None:
        # Keep the panel's launch rate independent of individual response times.
        # The bounded selection permits at most one outstanding call per listing.
        pending: dict[InstrumentId, asyncio.Task] = {}
        due: dict[InstrumentId, float] = {}
        index = 0

        async with asyncio.TaskGroup() as group:
            while not stop.is_set() and not actor.at_limit():
                now = time.monotonic()

                for _ in actor.keys:
                    key = actor.keys[index]
                    index = (index + 1) % len(actor.keys)

                    if key in pending and not pending[key].done():
                        continue

                    if now >= due.get(key, 0) and actor.quiet(key, now):
                        pending[key] = group.create_task(self.sample(actor, key))
                        # Start spacing after the child has reached the broker await.
                        await asyncio.sleep(0)
                        due[key] = time.monotonic() + _QUIET_SECONDS
                        break
                await asyncio.sleep(0.5)

            for task in pending.values():
                task.cancel()

    async def sample(self, actor: "_DepthRecorder", key: InstrumentId) -> None:
        row = self.capture.progress["series"][str(key)]
        if actor.at_limit() or not actor.quiet(key, time.monotonic()):
            return
        row["requests"] = row.get("requests", 0) + 1
        row["last_request_ns"] = str(time.time_ns())
        self.capture.progress["status"] = "sampling"
        started = time.monotonic_ns()
        try:
            outcome = await self._request(actor, key, row)
        except asyncio.CancelledError:
            self._outcome(row, "cancelled")
            raise
        finally:
            row["last_duration_ns"] = str(time.monotonic_ns() - started)
        self._outcome(row, outcome)

    @staticmethod
    def _outcome(row: dict, outcome: str) -> None:
        row["last_outcome"] = outcome
        outcomes = row.setdefault("outcomes", {})
        outcomes[outcome] = outcomes.get(outcome, 0) + 1
        if outcome not in {"preempted", "unchanged_or_older", "recorded", "cancelled"}:
            row["last_error"] = outcome

    async def _request(self, actor: "_DepthRecorder", key: InstrumentId, row: dict) -> str:
        before = actor.last_stream.get(key)
        try:
            async with asyncio.timeout(4):
                depth = await self.client.order_book_depth(
                    self.provider,
                    key,
                    10,
                    max_book_age_ns=_MAX_AGE_NS,
                )
        except TimeoutError:
            return "snapshot_timeout"
        except (OSError, ValueError, RuntimeError) as e:
            if str(e).startswith("stale T-Bank order book"):
                return "stale_snapshot"

            if str(e) == "T-Bank order book unavailable: empty book without exchange timestamp":
                return "no_timestamped_book"
            return "snapshot_unavailable"

        if actor.last_stream.get(key) != before or actor.at_limit():
            return "preempted"
        return self._store(key, row, depth)

    def _store(self, key: InstrumentId, row: dict, depth: OrderBookDepth) -> str:
        now = time.time_ns()

        if (
            depth.instrument_id != key
            or not 0 < depth.ts_event <= depth.ts_init <= now
            or now - depth.ts_event > _MAX_AGE_NS
        ):
            return "invalid_or_stale_snapshot"

        if depth.ts_event <= int(row.get("last_event_ns", 0)) or depth.ts_init <= int(
            row["last_ns"],
        ):
            row["unchanged_or_older"] = row.get("unchanged_or_older", 0) + 1
            return "unchanged_or_older"
        self.capture.on_book_depth(depth)
        row["last_event_ns"] = str(depth.ts_event)
        return "recorded"


def _save_observation(directory: Path, digest: str, raw: bytes) -> None:
    if directory.is_symlink() or len(raw) > 64 * 1024:
        raise ValueError("Invalid RFUD capture")
    directory.mkdir(mode=0o700, exist_ok=True)
    target = directory / f"{digest}.issobs"
    with TemporaryDirectory(dir=directory) as tmp:
        candidate = Path(tmp) / "capture"
        candidate.write_bytes(raw)
        try:
            target.hardlink_to(candidate)
        except FileExistsError:
            if read_archive(target, MAX_ARCHIVE) != raw:
                raise ValueError("Conflicting RFUD observation") from None


async def _sample_rfud(directory: Path, key: InstrumentId, progress: dict) -> None:
    # Preserve the last successful observation independently of the most recent attempt.
    symbol = str(key.symbol).removesuffix("-SPBFUT")
    day = datetime.now(tz=MOSCOW).date().isoformat()
    row = progress.setdefault(str(key), {"attempts": 0, "observations": 0})
    row["attempts"] += 1
    row["last_attempt_ns"] = str(time.time_ns())
    try:
        client = MoexHistoryClient(timeout_secs=4)
        digest, raw = await client.futures_observation_archive(symbol, day)
        received, price, swap = MoexHistoryClient.read_futures_observation(raw, digest, symbol, day)
        await asyncio.to_thread(_save_observation, directory, digest, raw)
    except (OSError, RuntimeError, TypeError, ValueError):
        row["last_error"] = "rfud_unavailable"
        return
    row["last_error"] = None
    row["observations"] += 1

    row["latest"] = {
        "trade_date": day,
        "received_ns": str(received),
        "archive_sha256": digest,
        "settle_price": price,
        "swap_rate_rub": swap,
        "provisional": True,
    }


async def _poll_rfud(actor: "_DepthRecorder", stop: threading.Event) -> None:
    keys = [key for key in actor.keys if str(key).endswith("-SPBFUT.MOEX")]
    if not keys:
        return
    progress = actor.progress.setdefault("rfud_observations", {})
    while not stop.is_set() and not actor.at_limit():
        for key in keys:
            if stop.is_set() or actor.at_limit():
                return
            await _sample_rfud(actor.root / "rfud", key, progress)
            await asyncio.sleep(1)
        await asyncio.sleep(300)


class _MissingObservationError(ValueError):
    pass


@dataclass(frozen=True)
class _Observation:
    symbol: str
    day: str
    at: int
    available_at: int
    mark_sha256: str
    price: Decimal
    swap: Decimal
    row: dict

    @classmethod
    def from_mark(cls, symbol: str, at: int, mark: dict, row: dict, now: int) -> Self | None:
        if not isinstance(mark["price"], str) or not Decimal(mark["price"]).is_finite():
            raise ValueError("Expected exact RFUD mark")

        if now < max(mark["available_at"], row["available_at"]):
            return None
        fixing = mark["perpetual"]["fixing"]
        return cls(
            symbol,
            fixing["trade_date"],
            at,
            max(mark["available_at"], row["available_at"]),
            hashlib.sha256(json.dumps(mark, sort_keys=True, allow_nan=False).encode()).hexdigest(),
            Decimal(mark["price"]),
            Decimal(fixing["funding_rub"]),
            row,
        )

    def verify(self, digest: str, raw: bytes) -> int:
        received, price, swap = MoexHistoryClient.read_futures_observation(
            raw,
            digest,
            self.symbol,
            self.day,
        )

        if not self.available_at <= received <= self.at:
            raise ValueError("RFUD observation outside fixing window")

        if price is None or swap is None:
            raise _MissingObservationError("RFUD price or swap unavailable")

        if Decimal(price) != self.price or Decimal(swap) != self.swap:
            raise ValueError("RFUD observation differs from the final fixing")
        return received

    def save(self, directory: Path, digest: str, raw: bytes) -> int:
        received = self.verify(digest, raw)
        _save_observation(directory, digest, raw)
        return received

    def reuse(self, source: Path, directory: Path, digest: str, received: int) -> None:
        if source.is_symlink() or not re.fullmatch("[0-9a-f]{64}", digest):
            raise ValueError("Invalid recorded RFUD observation")
        raw = read_archive(source / f"{digest}.issobs", 64 * 1024)
        if self.verify(digest, raw) != received:
            raise ValueError("RFUD receipt timestamp mismatch")
        _save_observation(directory, digest, raw)

    def frame(self, directory: Path, digest: str) -> dict:
        raw = read_archive(directory / f"{digest}.issobs", MAX_ARCHIVE)
        received = self.verify(digest, raw)
        row = dict(self.row, available_at=received)
        return {"funding": row, "rfud_sha256": digest, "rfud_received_ns": str(received)}


def _live_fixing(
    directory: Path,
    key: InstrumentId,
    start: int,
    now: int,
) -> tuple[str, dict] | _Observation | None:
    symbol = str(key.symbol).removesuffix("-SPBFUT")
    if not re.fullmatch(r"[A-Z0-9_]{1,32}", symbol):
        return None
    path = directory / f"{symbol}.json"
    if not path.exists():
        return None

    if directory.is_symlink():
        raise ValueError("Invalid paper fixing directory")
    data = json.loads(read_archive(path, 64 * 1024))
    if set(data) not in ({"at", "mark", "archive"}, {"at", "mark"}) or type(data["at"]) is not int:
        raise ValueError("Invalid paper fixing")
    at = data["at"]
    if at < start or (now < at and "archive" in data):
        return None
    mark = data["mark"]

    if (
        mark["instrument"] != str(key)
        or type(mark["available_at"]) is not int
        or not 0 < mark["available_at"] <= at
    ):
        raise ValueError("Inconsistent paper fixing")
    row = _payment(mark["perpetual"], at, str(key))
    if row["dividend_kopecks"]:
        raise ValueError("Dividend adjustment requires daily carry")

    if "archive" not in data:
        return _Observation.from_mark(symbol, at, mark, row, now)

    verified = verify_perpetual_archive(
        directory,
        [data["archive"]],
        [{"at": at, "marks": [mark]}],
    )[0]

    return verified["trade_date"], {
        "funding": row,
        "rfud_sha256": verified["archive_sha256"],
        "rfud_received_ns": verified["received_ns"],
    }


def _variation_panels(directory: Path) -> list[dict]:
    path = directory / "clearing.json"
    if not path.exists():
        return []

    if directory.is_symlink():
        raise ValueError("Invalid clearing directory")
    data = json.loads(read_archive(path, 64 * 1024))
    panels = data["panels"] if isinstance(data, dict) and set(data) == {"panels"} else [data]
    if not isinstance(panels, list) or not panels:
        raise ValueError("Invalid clearing schedule")

    previous = 0
    identities = set()

    for index in range(len(panels)):
        panel = panels[index]
        if "forts_clr_repl" in panel:
            panel = confirmed_panel(directory, panel)
            panels[index] = panel
        elif set(panel) != {"session", "terms"} or not isinstance(panel["terms"], list):
            raise ValueError("Invalid clearing envelope")
        session = panel["session"]
        at = session["at"]
        identity = session["id"]

        if type(at) is not int or at <= previous:
            raise ValueError("Invalid clearing order")

        if not isinstance(identity, str) or not identity or identity in identities:
            raise ValueError("Invalid clearing identity")
        identities.add(identity)
        previous = at
    return panels


_FEED_LINKS = 2


class _PaperFeeds:
    # Each file links to exactly one read-only child input. Recording never reads
    # from it, and the worker removes the link when the lease ends.
    def __init__(self, root: Path) -> None:
        self.root = root
        self.active: dict[Path, int] = {}
        self.attached = 0
        self.deliveries = 0
        self.depth_writes = 0
        self.last_quote: int | None = None
        self.last_error: str | None = None
        self.directory: Path | None = None
        self.captures: dict[tuple[InstrumentId, str], tuple[int, str]] = {}
        self.confirmed: dict[tuple[InstrumentId, str], _Observation] = {}
        self.retry: dict[InstrumentId, float] = {}
        self.scheduled: dict[InstrumentId, _Observation] = {}
        self.cleared: dict[str, dict] = {}
        self.posted: dict[tuple[InstrumentId, str], dict] = {}
        self.checked = 0.0
        self.subscribed = False
        self.futures: list[InstrumentId] = []

    def report(self) -> dict:
        """
        Count successful recorder writes independently of child consumption.
        """
        return {
            "attached": self.attached,
            "active": len(self.active),
            "quote_writes": self.deliveries,
            "depth_writes": self.depth_writes,
            "last_quote_write_ns": str(self.last_quote) if self.last_quote else None,
            "last_error": self.last_error,
        }

    def _write(self, path: Path, payload: bytes) -> bool:
        # Never recreate a link removed by a completed or cancelled worker.
        try:
            with path.open("r+b", buffering=0) as stream:
                if os.fstat(stream.fileno()).st_nlink != _FEED_LINKS:
                    return False

                if stream.seek(0, 2) + len(payload) > 128 * 1024**2:
                    self.last_error = "feed_limit"
                    return False

                if stream.write(payload) == len(payload):
                    return True
                self.last_error = "short_write"
        except FileNotFoundError:
            return False
        except OSError:
            self.last_error = "write_failed"
        return False

    def send(self, frame: dict, only: Path | None = None) -> None:
        if not self.active:
            return
        payload = json.dumps(frame).encode() + b"\n"

        for path in self.active.copy():
            if only and path != only:
                continue

            if not self._write(path, payload):
                self.active.pop(path)
            elif "depth" in frame:
                self.depth_writes += 1

                if "quote" in frame:
                    self.deliveries += 1
                    self.last_quote = time.time_ns()
            elif "listings" in frame:
                self.attached += 1

    def _forward_at(self, at: int, frame: dict) -> int:
        delivered = 0

        for path, since in self.active.copy().items():
            if since <= at:
                self.send(frame, path)
                if path in self.active:
                    delivered += 1
        return delivered

    async def funding(self, state: dict) -> None:
        """
        Forward only verified operator fixings to sessions open at the cutoff.
        """
        if self.active and self.directory:
            await asyncio.gather(*(self._check(key, state) for key in self.futures))

            if self.active and self.futures:
                try:
                    panels = await asyncio.to_thread(_variation_panels, self.directory)
                    if panels and self.active:
                        self._clear(panels, state)
                except (OSError, LookupError, ValueError, TypeError, RuntimeError, ArithmeticError):
                    state["last_error"] = "invalid_paper_clearing"
                    self.send({"clearing_error": True})

    def _clear(self, panels: list[dict], state: dict) -> None:
        now = time.time_ns()
        start = min(self.active.values())
        latest = max((row["session"]["at"] for row in self.cleared.values()), default=0)
        pending = []

        # Validate all due identities before forwarding any part of the batch.
        for panel in panels:
            session = panel["session"]
            identity = session["id"]
            at = session["at"]

            if identity in self.cleared:
                if self.cleared[identity] != panel:
                    raise ValueError("Conflicting clearing evidence")
                continue

            cutoff = int(panel.get("confirmation", {}).get("cutoff_ns", at))
            if start > cutoff or at > now:
                continue
            marks = [m["instrument"] for m in session["marks"]]
            if sorted(marks) != sorted(map(str, self.futures)):
                raise ValueError("Mismatched clearing panel")

            if cutoff <= latest or any(
                row["funding"]["at"] > cutoff for row in self.posted.values()
            ):
                raise ValueError("Out-of-order paper settlement")
            pending.append(panel)
            latest = at

        for panel in pending:
            session = panel["session"]
            cutoff = int(panel.get("confirmation", {}).get("cutoff_ns", session["at"]))
            if not self._forward_at(cutoff, {"clearing": panel}):
                continue
            self.cleared[session["id"]] = panel

            state["paper_clearing"] = {
                "forwarded_panels": len(self.cleared),
                "last_session_id": session["id"],
                "last_cutoff_ns": str(cutoff),
                "last_posting_ns": str(session["at"]),
            }

    async def _check(self, key: InstrumentId, state: dict) -> None:
        if not self.active or not self.directory:
            return
        try:
            result = await asyncio.to_thread(
                _live_fixing,
                self.directory,
                key,
                min(self.active.values()),
                time.time_ns(),
            )
            self._check_schedule(key, result)
            if isinstance(result, _Observation):
                await self._observe(self.directory, key, result, state)
            elif result:
                day, frame = result
                self._post(key, day, frame)
        except (OSError, LookupError, ValueError, TypeError, RuntimeError, ArithmeticError):
            state["last_error"] = "invalid_paper_funding"
            self.send({"funding_error": str(key)})

    def _check_schedule(
        self,
        key: InstrumentId,
        result: tuple[str, dict] | _Observation | None,
    ) -> None:
        previous = self.scheduled.get(key)

        if (
            previous
            and previous != result
            and min(self.active.values(), default=previous.at + 1) <= previous.at
        ):
            raise ValueError("Scheduled RFUD fixing changed")

    async def _observe(
        self,
        directory: Path,
        key: InstrumentId,
        request: _Observation,
        state: dict,
    ) -> None:
        pair = key, request.day
        if pair in self.posted:
            if self.confirmed.get(pair) != request:
                raise ValueError("Conflicting daily funding")
            return

        self.scheduled[key] = request
        progress = state.setdefault("paper_funding", {}).setdefault(str(key), {})
        observations = state.get("rfud_observations", {}).get(str(key), {})
        latest = observations.get("latest")
        if latest and latest["trade_date"] == request.day:
            await self._reuse(directory, key, request, latest, progress)

        if time.time_ns() < request.at:
            if pair not in self.captures:
                await self._fetch(directory, key, request, progress)
            return

        if pair not in self.captures:
            progress["status"] = "missing_at_cutoff"
            raise ValueError("Missing RFUD confirmation at cutoff")
        _, digest = self.captures[pair]
        frame = await asyncio.to_thread(request.frame, directory, digest)
        verified = await asyncio.to_thread(_live_fixing, directory, key, request.at, time.time_ns())
        current = state.get("rfud_observations", {}).get(str(key), {}).get("latest")
        if verified != request or current != latest:
            raise ValueError("RFUD evidence changed during settlement")
        self._post(key, request.day, frame)
        self.scheduled.pop(key, None)

        if pair in self.posted:
            self.confirmed[pair] = request
            progress["status"] = "forwarded"
        else:
            progress["status"] = "no_active_reader"

    async def _reuse(
        self,
        directory: Path,
        key: InstrumentId,
        request: _Observation,
        latest: dict,
        progress: dict,
    ) -> None:
        pair = key, request.day
        received = int(latest["received_ns"])
        digest = latest["archive_sha256"]

        if not request.available_at <= received <= min(time.time_ns(), request.at):
            return
        previous = self.captures.get(pair)
        if previous:
            if received < previous[0] or previous == (received, digest):
                return

            if received == previous[0]:
                raise ValueError("Conflicting RFUD receipts")

        # A newer observation supersedes the earlier one even if its values
        # are missing or conflict with the operator's confirmed fixing.
        self.captures.pop(pair, None)
        try:
            await asyncio.to_thread(request.reuse, self.root / "rfud", directory, digest, received)
        except (OSError, RuntimeError, ValueError):
            progress.pop("rfud_sha256", None)
            progress["status"] = "awaiting_matching_rfud"
            return
        self.captures[pair] = received, digest
        progress.update(status="verified", source="recorder", rfud_sha256=digest)

    async def _fetch(
        self,
        directory: Path,
        key: InstrumentId,
        request: _Observation,
        progress: dict,
    ) -> None:
        if time.monotonic() < self.retry.get(key, 0):
            return
        self.retry[key] = time.monotonic() + 10
        progress["attempts"] = progress.get("attempts", 0) + 1
        try:
            client = MoexHistoryClient(timeout_secs=4)
            digest, raw = await client.futures_observation_archive(request.symbol, request.day)
            received = await asyncio.to_thread(request.save, directory, digest, raw)
        except _MissingObservationError:
            progress["status"] = "missing_price_or_swap"
            return
        except (OSError, RuntimeError, ValueError):
            progress["status"] = "awaiting_matching_rfud"
            return
        self.captures[key, request.day] = received, digest
        progress.update(status="verified", source="direct", rfud_sha256=digest)

    def _post(self, key: InstrumentId, day: str, frame: dict) -> None:
        previous = self.posted.get((key, day))
        if previous is not None:
            if previous != frame:
                raise ValueError("Conflicting daily funding")
            return

        if any(row["session"]["at"] > frame["funding"]["at"] for row in self.cleared.values()):
            raise ValueError("Out-of-order paper funding")

        if self._forward_at(frame["funding"]["at"], frame):
            self.posted[key, day] = frame

    @staticmethod
    def _listings(actor: "_DepthRecorder") -> list[dict]:
        listings = []

        for key in actor.keys:
            instrument = actor.cache.instrument(key)
            if instrument is None:
                raise RuntimeError(f"Missing paper instrument {key}")
            listings.append(instrument.to_dict())
        return listings

    def update(self, now: float, actor: "_DepthRecorder") -> None:
        if now - self.checked < 1:
            return
        self.checked = now

        if not self.subscribed:
            self.futures = [key for key in actor.keys if str(key).endswith("-SPBFUT.MOEX")]
            if self.futures:
                actor.subscribe_instrument(self.futures, client_id=TBANK_CLIENT_ID)
            self.subscribed = True

        for path in self.root.glob("paper-*.ndjson"):
            if path in self.active:
                continue
            try:
                if path.is_symlink() or path.stat().st_size != 0:
                    continue
            except OSError:
                continue

            listings = self._listings(actor)
            self.active[path] = time.time_ns()
            self.send({"listings": listings, "book_type": "L2_MBP"}, path)

            for key in actor.keys:
                status = actor.cache.instrument_status(key)
                if status:
                    self.send({"status": status.to_dict()}, path)
        self.send({"beat": time.time_ns()})


class _DepthRecorder(_Capture, DataActor):
    def __new__(cls, *_args: object, **_kwargs: object) -> Self:
        return super().__new__(cls)

    def __init__(self, keys: list[InstrumentId], root: Path, state: dict) -> None:
        super().__init__(keys, root, state)
        self.stream_config: TBankDataClientConfig | None = None
        self.fallback: _Fallback | None = None
        self.last_stream: dict[InstrumentId, float] = {}
        self.feeds = _PaperFeeds(root)

    def on_instrument(self, instrument: object) -> None:
        """
        Record refreshed broker collateral and forward it to attached sessions.
        """
        if self.failed or self.at_limit():
            return

        if isinstance(instrument, FuturesContract) and instrument.id in self.feeds.futures:
            self.failed = True
            record_margin(self.root, self.progress, instrument)
            self.feeds.send({"future": instrument.to_dict()})
            self.failed = False

    def on_instrument_status(self, status: InstrumentStatus) -> None:
        if self.failed or self.at_limit():
            return
        self.failed = True
        key = status.instrument_id
        if key not in self.statuses or not 0 < status.ts_event <= status.ts_init <= time.time_ns():
            return
        row = self.progress["series"][str(key)]
        if status.ts_init <= int(row.get("last_status_ns", 0)):
            return
        row.setdefault("first_status_ns", str(status.ts_init))
        row["last_status_ns"] = str(status.ts_init)
        row["status"] = row.get("status", 0) + 1

        row["latest_status"] = {
            "action": status.action.name,
            "reason": status.reason,
            "is_trading": status.is_trading,
            "trading_event": status.trading_event,
            "ts_event": str(status.ts_event),
            "ts_init": str(status.ts_init),
        }

        self.statuses[key].append(status)
        self.status_count += 1
        self.failed = False

        if self.feeds.active:
            self.feeds.send({"status": status.to_dict()})

    def quiet(self, key: InstrumentId, now: float) -> bool:
        return now - self.last_stream.get(key, now) >= _QUIET_SECONDS

    def on_book_depth(self, depth: OrderBookDepth) -> None:
        self.last_stream[depth.instrument_id] = time.monotonic()
        before = self.count
        super().on_book_depth(depth)
        if self.feeds.active and self.count > before:
            quote = best_quote(depth)
            frame = {"quote": quote.to_dict()} if quote is not None else {}
            frame["depth"] = depth.to_dict()
            self.feeds.send(frame)

    def at_limit(self) -> bool:
        rest = self.fallback.capture.count if self.fallback else 0
        return (
            super().at_limit()
            or self.count + rest >= self.progress["limit"]
            or self.status_count >= _STATUS_LIMIT
        )

    def diagnostics(self) -> None:
        self.progress["paper_feeds"] = self.feeds.report()
        if self.stream_config is not None:
            self.progress["book_streams"] = json.loads(self.stream_config.book_stream_status_json())

    def checkpoint(self, now: float) -> None:
        self.feeds.update(now, self)
        if now - self.saved >= _SAVE_SECONDS:
            self.diagnostics()

        if self.fallback:
            self.fallback.capture.checkpoint(now)
        super().checkpoint(now)

    def publish(self, jobs: Path) -> None:
        super().publish(jobs)
        if self.fallback:
            self.fallback.capture.publish(jobs)
            _finish(self.progress, self.fallback.capture.progress)

    def on_start(self) -> None:
        self.failed = True
        definitions = [self.cache.instrument(key) for key in self.keys]
        if any(item is None for item in definitions):
            return

        for item in definitions:
            if isinstance(item, FuturesContract):
                record_margin(self.root, self.progress, item)
        self.catalog.write_instruments(definitions)
        if self.fallback:
            self.fallback.capture.catalog.write_instruments(definitions)
        self.subscribe_instrument_status(self.keys, client_id=TBANK_CLIENT_ID)
        self.subscribe_book_depth(self.keys, BookType.L2_MBP, depth=10, client_id=TBANK_CLIENT_ID)
        self.subscribe_trades(self.keys, client_id=TBANK_CLIENT_ID)
        self.last_stream = dict.fromkeys(self.keys, time.monotonic())
        self.progress["started_ns"] = str(time.time_ns())
        self.started = True
        self.failed = False

    def on_stop(self) -> None:
        if self.started:
            self.feeds.send({"end": True})
            self.feeds.active.clear()
            if self.feeds.futures:
                self.unsubscribe_instrument(self.feeds.futures, client_id=TBANK_CLIENT_ID)

            self.unsubscribe_instrument_status(self.keys, client_id=TBANK_CLIENT_ID)
            self.unsubscribe_book_depth(self.keys, client_id=TBANK_CLIENT_ID)
            self.unsubscribe_trades(self.keys, client_id=TBANK_CLIENT_ID)


async def _poll_sources(actor: _DepthRecorder, stop: threading.Event) -> None:
    # Slow REST calls must not hold up the settlement clock, and archive
    # validation must not delay snapshots, heartbeats or incoming quotes.
    async with asyncio.TaskGroup() as group:
        if actor.fallback:
            group.create_task(actor.fallback.poll(actor, stop))

        if actor.stream_config is not None:
            group.create_task(_poll_rfud(actor, stop))

        while not stop.is_set() and not actor.at_limit():
            await actor.feeds.funding(actor.progress)
            await asyncio.sleep(1)


async def _observe(node: LiveNode, actor: _DepthRecorder, stop: threading.Event) -> None:
    node.add_actor(actor)
    handle = node.handle()
    task = asyncio.create_task(node.run_async())
    startup = time.monotonic() + 20
    polling = None
    deadline = None
    try:
        while not task.done():
            now = time.monotonic()
            if actor.failed or (not actor.started and now >= startup):
                raise RuntimeError("Recording unavailable")

            if stop.is_set() or actor.at_limit():
                break

            if actor.started:
                if deadline is None:
                    deadline = now + actor.progress["duration_seconds"]
                    actor.progress["status"] = "running"
                    polling = asyncio.create_task(_poll_sources(actor, stop))

                if polling and polling.done():
                    polling.result()

                if now >= deadline:
                    break

                actor.checkpoint(now)
            await asyncio.wait([task], timeout=0.1)
        else:
            raise RuntimeError("Live node exited unexpectedly")
    finally:
        handle.stop()

        if polling:
            polling.cancel()
            await asyncio.gather(polling, return_exceptions=True)
        await task

    if actor.failed:
        raise RuntimeError("Invalid market observation")


def _recorded_ids(state: dict[str, JsonValue]) -> list[str]:
    series = state["series"]
    if not isinstance(series, dict) or not series:
        raise ValueError("Invalid recorded series")
    return list(series)


def _book_coverage(state: dict) -> dict:
    # Only summarize durable selections. Receipt counters also include pending writes.
    missing = [key for key, row in state["series"].items() if not row.get("depth")]
    if missing:
        return {"missing_depth": missing}

    if state.get("depth_data"):
        return {"depth_available": True}

    if "depth_data" in state:
        return {"no_common_depth": True}
    return {}


def _coverage(state: dict) -> dict:
    result = _book_coverage(state)
    result["replay_available"] = bool(state.get("replay_data"))
    if rest := state.get("fallback"):
        result["rest"] = _book_coverage(rest)
        outcomes = {
            key: row["last_outcome"]
            for key, row in rest["series"].items()
            if "last_outcome" in row and not row.get("depth")
        }

        if outcomes:
            result["rest"]["last_outcomes"] = outcomes
    return result


def _last_receipts(state: dict) -> dict:
    # Only published streams are durable. A crashed recorder may have reported
    # more receipts in status.json than survived the last checkpoint.
    result = {key: {} for key in state["series"]}
    for group, prefix in ((state, ""), (state.get("fallback", {}), "rest_")):
        for stream in group.get("streams", []):
            (item,) = stream["series"]
            result[item["instrument_id"]][prefix + item["kind"]] = stream["end_ns"]
    return result


def _receipt_gaps(state: dict) -> dict:
    gaps = {}

    for key, row in state["series"].items():
        previous = state["previous_last_ns"][key]
        rest = state.get("fallback", {}).get("series", {}).get(key, {})

        stamps = {
            "depth": row.get("first_depth_ns"),
            "trades": row.get("first_trade_ns"),
            "status": row.get("first_status_ns"),
            "quotes": row.get("first_quote_ns"),
            "rest_quotes": rest.get("first_quote_ns"),
            "rest_depth": rest.get("first_depth_ns"),
        }

        gaps[key] = {
            kind: str(int(first) - int(previous[kind])) if first and kind in previous else None
            for kind, first in stamps.items()
        }
    return gaps


class _Recording:
    def __init__(
        self,
        jobs: Path,
        reader: SelectionReader,
        token: SecretStr,
        factory: NodeFactory,
        *,
        remote: bool,
    ) -> None:
        self.jobs = jobs
        self.reader = reader
        self.token = token
        self.factory = factory
        self.remote = remote
        self.guard = asyncio.Lock()
        self.worker: threading.Thread | None = None
        self.active: Path | None = None
        self.stop = threading.Event()

    def _owner_root(self) -> Path:
        owner = principal(remote=self.remote)
        if not owner:
            raise ValueError("Catalog write permission required")
        recordings = self.jobs.parent / "recordings"
        directory = recordings / hashlib.sha256(owner.encode()).hexdigest()
        if recordings.is_symlink() or directory.is_symlink():
            raise ValueError("Invalid recordings directory")
        return directory

    def directory(self, record_id: str) -> Path:
        root = self._owner_root() / record_id
        if not re.fullmatch("[0-9a-f]{32}", record_id) or root.is_symlink():
            raise ValueError("Invalid recording directory")
        return root

    def run(self, root: Path, state: dict, snapshot: str) -> None:
        try:
            provider = TBankInstrumentProvider.from_snapshot_json(snapshot)
            actor = _DepthRecorder([provider.id_by_uid(uid) for uid in state["uids"]], root, state)

            actor.feeds.directory = self.jobs.parent / "moex" / "paper"

            actor.fallback = _Fallback(
                actor,
                provider,
                TBankHistoryClient("sandbox", self.token.get_secret_value(), 4),
            )

            node, actor.stream_config = self.factory(provider, self.token, [])
            try:
                asyncio.run(_observe(node, actor, self.stop))
            finally:
                node.dispose()
                actor.diagnostics()
            actor.publish(self.jobs)

            if state.get("streams") or state["fallback"].get("streams"):
                _save(root, state)
                shutil.rmtree(root / "capture", ignore_errors=True)
                shutil.rmtree(root / "rest" / "capture", ignore_errors=True)
        except Exception:  # noqa: BLE001 - Do not expose credentials or vendor exceptions
            state["last_error"] = "recording_" + state["status"] + "_failed"
            state["status"] = "failed"
        finally:
            state["ended_ns"] = str(time.time_ns())
            _save(root, state)

    def read(self, root: Path) -> dict[str, JsonValue]:
        if (root / "status.json").is_symlink() or not (root / "status.json").is_file():
            raise ValueError("Unknown recording")
        state = json.loads((root / "status.json").read_bytes())
        if state["status"] in {"starting", "running"} and (
            root != self.active or not self.worker or not self.worker.is_alive()
        ):
            state["status"] = "interrupted"

        if state["status"] not in {"starting", "running"} and "paper_feeds" in state:
            state["paper_feeds"]["active"] = 0
        state["checkpoint_available"] = state["status"] in {
            "interrupted",
            "failed",
        } and any((folder / "checkpoint.json").is_file() for folder in (root, root / "rest"))

        if "fallback" in state:
            fallback = state["fallback"]
            stamps = [int(row["last_ns"]) for row in fallback["series"].values()]
            fallback["receipt_skew_ns"] = str(max(stamps) - min(stamps)) if all(stamps) else None
        state["coverage"] = _coverage(state)
        latest = [int(row["last_ns"]) for row in state["series"].values()]
        state["receipt_skew_ns"] = str(max(latest) - min(latest)) if all(latest) else None
        trades = [int(row.get("last_trade_ns", 0)) for row in state["series"].values()]
        state["trade_receipt_skew_ns"] = str(max(trades) - min(trades)) if all(trades) else None
        if "previous_record_id" in state:
            state["receipt_gaps_ns"] = _receipt_gaps(state)
        return state

    async def record_list(
        self,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> dict[str, JsonValue]:
        """
        List 25 recordings with depth coverage and latest REST misses, newest first.

        Use record_status for streams and record_resume for a separate segment.

        """
        directory = self._owner_root()
        return await asyncio.to_thread(self._list, directory, offset)

    def _list(self, directory: Path, offset: int) -> dict[str, JsonValue]:
        available = []

        for root in directory.glob("*"):
            if root.is_symlink() or not re.fullmatch("[0-9a-f]{32}", root.name):
                continue
            status = root / "status.json"
            if status.is_file() and not status.is_symlink():
                available.append((status.stat().st_mtime_ns, root))
        available.sort(reverse=True)
        end = offset + _LIST_PAGE
        rows: list[JsonValue] = []

        for updated, root in available[offset:end]:
            try:
                state = self.read(root)
                instruments = _recorded_ids(state)
            except (OSError, ValueError, TypeError, KeyError, AttributeError):
                rows.append({"record_id": root.name, "status": "unreadable"})
                continue

            rows.append(
                {
                    "record_id": root.name,
                    "updated_ns": str(updated),
                    "instrument_ids": [str(key) for key in instruments],
                    **{
                        field: state.get(field)
                        for field in (
                            "status",
                            "started_ns",
                            "ended_ns",
                            "coverage",
                            "checkpoint_available",
                            "recovered",
                            "previous_record_id",
                            "data_source",
                            "last_error",
                        )
                    },
                },
            )
        return {"records": rows, "next_offset": end if end < len(available) else None}

    async def record_start(
        self,
        uids: Selection,
        idempotency_key: Key,
        duration_seconds: _Duration = 3600,
        limit: _Limit = 100000,
    ) -> dict[str, JsonValue]:
        """
        Record L2, two-sided quotes, trades and statuses for 1-8 sandbox UIDs.

        After five seconds without depth, poll REST into a separate revision. Stop when
        combined depth or trades reach limit or after 250,000 status receipts. Poll
        market.record_status for independent streams, depth_data and joint_data when
        both feeds overlap on all instruments. Use with research.run_python. Silence
        does not establish a healthy feed. Recording ends on server restart.

        """
        args = {"uids": uids, "duration_seconds": duration_seconds, "limit": limit}
        async with self.guard:
            return await self._start(idempotency_key, args)

    async def record_resume(
        self,
        record_id: JobId,
        idempotency_key: Key,
        duration_seconds: _Duration | None = None,
    ) -> dict[str, JsonValue]:
        """
        Resume an owned inactive recording as a new, discontinuous segment.

        Recover verified checkpoints first. Reuse the same listings and limit. Duration
        defaults to the original duration. Paper jobs do not resume.

        """
        async with self.guard:
            root = self.directory(record_id)
            prior = self.read(root)
            if prior["status"] in {"starting", "running"}:
                raise ValueError("Recording in progress")

            args = {
                "uids": TypeAdapter(Selection).validate_python(prior["uids"]),
                "duration_seconds": duration_seconds
                if duration_seconds is not None
                else TypeAdapter(_Duration).validate_python(
                    prior["duration_seconds"],
                ),
                "limit": TypeAdapter(_Limit).validate_python(prior["limit"]),
                "previous_record_id": record_id,
            }

            return await self._start(idempotency_key, args, prior)

    async def _start(
        self,
        idempotency_key: str,
        args: dict,
        prior: dict | None = None,
    ) -> dict[str, JsonValue]:
        record_id = hashlib.sha256(idempotency_key.encode()).hexdigest()[:32]
        root = self.directory(record_id)
        if root.exists():
            existing = self.read(root)
            if any(existing.get(k) != args.get(k) for k in (*args, "previous_record_id")):
                raise ValueError("Idempotency key conflict")
            return existing

        if self.worker and self.worker.is_alive():
            raise ValueError("Recording in progress")

        if shutil.disk_usage(self.jobs.parent).free < 2 * 1024**3:
            raise ValueError("Insufficient recording space")

        if prior:
            prior = await self._seal(self.directory(args["previous_record_id"]), prior)

        snapshot, keys = await self.reader(args["uids"])
        if len(set(keys)) != len(args["uids"]):
            raise ValueError("Duplicate recording instrument")

        if prior and list(map(str, keys)) != _recorded_ids(prior):
            raise ValueError("Recording instrument mapping changed")
        state = dict(
            **args,
            record_id=record_id,
            status="starting",
            source="tbank_exchange_stream",
            series={str(key): _empty_series() for key in keys},
        )

        if prior:
            state["continuity_confirmed"] = False
            state["previous_last_ns"] = _last_receipts(prior)
        root.mkdir(mode=0o700, parents=True)
        _save(root, state)
        self.active = root
        self.stop.clear()
        self.worker = threading.Thread(target=self.run, args=(root, state, snapshot), daemon=True)
        self.worker.start()
        return self.read(root)

    async def record_status(
        self,
        record_id: JobId,
        wait_seconds: WaitSeconds = 0,
        margin_at_ns: Nanos | None = None,
    ) -> dict[str, JsonValue]:
        """
        Read broker acknowledgements, raw book frames, errors and capture counts.

        Set wait_seconds up to 20 to wait for publication instead of repeated polling.
        book_streams counts gRPC messages before validation. acknowledgements counts
        verified subscriptions. pause_status explains a pending resubscription.
        rfud_observations are provisional ISS values, never payments. paper_funding
        reports scheduled RFUD verification. paper_clearing reports forwarded panels.
        replay_data includes initial statuses when observed before depth on every leg.
        paper_feeds counts attached workers and successful quote writes. series covers
        exchange streams only. fallback.series reports separate REST depth,
        last_request_ns, last_duration_ns, last_outcome and counts by outcome.
        last_error retains the last failure even after recovery. For resumed recordings,
        receipt_gaps_ns compares the first new receipt with the prior published endpoint
        per stream. Missing endpoints yield null. Check data_source before replay.

        coverage separates missing depth from no common depth receipts. depth_data
        selects overlapping exchange books without derived quotes or statuses.
        fallback.depth_data selects REST only. Only replay_data includes statuses.

        margin_observations reports the latest T-Bank sandbox initial margin per lot.
        For a compact historical lookup supply margin_at_ns (UTC nanoseconds as a
        string). Only observations already captured and still valid are returned.
        Unavailable legs have no usable observation. No portfolio offsets.

        """
        root = self.directory(record_id)

        if margin_at_ns is not None:
            if wait_seconds:
                raise ValueError("Historical margin cannot wait for future observations")
            keys = _recorded_ids(self.read(root))
            return await asyncio.to_thread(margin_at, root, keys, int(margin_at_ns))
        worker = self.worker
        deadline = time.monotonic() + wait_seconds
        while worker and self.active == root and worker.is_alive():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(0.5, remaining))
        return self.read(root)

    async def record_stop(self, record_id: JobId) -> dict[str, JsonValue]:
        """
        Request a stop or recover the last verified checkpoint after interruption.

        A recovered panel excludes uncommitted updates and sets recovered=true.

        """
        async with self.guard:
            root = self.directory(record_id)
            state = self.read(root)
            if root == self.active and self.worker and self.worker.is_alive():
                self.stop.set()
                return self.read(root)
            return await self._seal(root, state)

    async def _seal(self, root: Path, state: dict[str, JsonValue]) -> dict[str, JsonValue]:
        if not state["checkpoint_available"]:
            if state["status"] == "interrupted":
                _save(root, state)
            return state
        try:
            task = asyncio.create_task(asyncio.to_thread(_recover, root, self.jobs))
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                await task
                raise
        except (OSError, ValueError, RuntimeError, KeyError, TypeError):
            raise ValueError("Cannot verify or publish recording checkpoint") from None
        return self.read(root)


def register_recording(
    server: FastMCP,
    jobs: Path,
    reader: SelectionReader,
    token: SecretStr,
    factory: NodeFactory,
) -> None:
    """
    Register one data-only recorder for authorized writers.
    """
    service = _Recording(jobs, reader, token, factory, remote=server.settings.auth is not None)
    server.tool(name="market.record_list", annotations=READ)(service.record_list)
    server.tool(name="market.record_resume", annotations=WRITE)(service.record_resume)
    server.tool(name="market.record_start", annotations=WRITE)(service.record_start)
    server.tool(name="market.record_status", annotations=READ)(service.record_status)
    server.tool(name="market.record_stop", annotations=WRITE)(service.record_stop)

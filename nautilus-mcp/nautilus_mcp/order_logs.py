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
Read operator-pinned MOEX order logs independently of the trading catalog.
"""

import asyncio
import hashlib
import io
import shutil
import threading
import time
from bisect import bisect_left
from collections.abc import Callable
from contextlib import ExitStack
from datetime import date
from decimal import Decimal
from functools import lru_cache
from http import HTTPStatus
from http.client import HTTPException
from http.client import HTTPSConnection
from pathlib import Path
from tempfile import mkdtemp
from typing import Annotated
from typing import Literal
from zipfile import BadZipFile
from zipfile import ZipFile

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field
from pydantic import TypeAdapter

from nautilus_mcp.history import PAGE_SIZE
from nautilus_mcp.history import READ
from nautilus_mcp.history import Depth
from nautilus_mcp.history import Nanos
from nautilus_mcp.history import Offset
from nautilus_mcp.history import Quote
from nautilus_mcp.history import Trade
from nautilus_mcp.history import depth_row
from nautilus_mcp.history import quote_row
from nautilus_mcp.history import trade_row
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderBookDepth
from nautilus_trader.model import Price
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TradeTick
from nautilus_trader.persistence import ParquetDataCatalog


Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
Kind = Literal["depth", "quotes", "trades"]
Instrument = Annotated[
    str,
    Field(
        max_length=76,
        pattern=(
            r"^(?:[A-Za-z0-9_-]{1,64}-(?:TQBR|TQOB|TQCB|CETS|SPBFUT|SPBOPT)"
            r"|[A-Za-z0-9_-]*[0-9]\.[0-9][A-Za-z0-9_-]*-SPBOPT)\.MOEX$"
        ),
    ),
]
MAX_INDEX = 2 * 1024 * 1024
MAX_ARCHIVE = 128 * 1024 * 1024
MAX_CSV = 384 * 1024 * 1024
PULL = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=True)


class Source(BaseModel, frozen=True, extra="forbid", strict=True):
    """
    Bind an operator-approved archive to its historical instrument and replay policy.
    """

    instrument_id: Instrument
    trading_date: date
    archive_sha256: Digest
    price_increment: Annotated[str, Field(pattern=r"^[0-9]{1,12}(\.[0-9]{1,9})?$")]
    interval_secs: Annotated[int, Field(ge=1, le=3600)]
    levels: Annotated[int, Field(ge=1, le=50)]
    assumed_delay_ns: Nanos
    allow_excess_executions: bool = False
    sample: bool = False
    moex_file_id: Annotated[int, Field(gt=0, le=999999999)] | None = None

    corporate_member: Literal["Bonds", "EuroBonds"] | None = Field(
        default=None,
        exclude_if=lambda value: value is None,
    )

    price_increment_basis: Literal["exchange_tick", "storage_precision"] | None = Field(
        default=None,
        exclude_if=lambda value: value is None,
    )

    @property
    def board(self) -> str:
        """
        Return the board bound to the approved instrument.
        """
        return self.instrument_id.removesuffix(".MOEX").rsplit("-", 1)[1]


class Listing(Source):
    """
    Identify the exact archive and sampling policy without exposing a filesystem path.
    """

    log_id: Digest


class Snapshot(BaseModel):
    """
    Record verified snapshot counts and the original source and sampling assumptions.
    """

    source: Listing
    first_init_ns: str
    last_init_ns: str
    trades: int
    quotes: int
    depth: int
    excess_executions: int
    completeness_verified: Literal[False] = False


class Page(BaseModel):
    """
    Pair a bounded result with modeled availability times and archive limitations.
    """

    source: Listing
    kind: Kind
    completeness_verified: Literal[False] = False
    excess_executions: int | None
    first_init_ns: str | None
    last_init_ns: str | None
    count: int
    next_offset: int | None
    rows: list[Quote] | list[Depth] | list[Trade]


def _download(trading_date: date, file_id: int, *, forts: bool) -> bytes:
    suffix = "-a" if forts else ""
    name = f"orderlog{trading_date:%Y%m%d}{suffix}.zip"
    connection = HTTPSConnection("fs.moex.com", timeout=12)
    deadline = time.monotonic() + 45
    try:
        connection.request(
            "GET",
            f"/f/{file_id}/{name}",
            headers={"User-Agent": "NautilusTrader/2.0", "Accept": "*/*"},
        )
        response = connection.getresponse()
        if response.status != HTTPStatus.OK or (response.length or 0) > MAX_ARCHIVE:
            raise ValueError("MOEX order log unavailable")
        data = bytearray()
        while chunk := response.read1(1024 * 1024):
            if time.monotonic() > deadline or len(data) + len(chunk) > MAX_ARCHIVE:
                raise ValueError("MOEX download budget exceeded")
            data.extend(chunk)

        return bytes(data)
    finally:
        connection.close()


def _archive(
    directory: Path,
    trading_date: date,
    digest: str,
    file_id: int | None,
    *,
    forts: bool,
) -> bytes:
    if file_id is None:
        path = directory / f"{digest}.zip"
        if path.is_symlink() or not path.is_file():
            raise ValueError("Missing pinned order log")
        with path.open("rb") as stream:
            data = stream.read(MAX_ARCHIVE + 1)
    else:
        data = _download(trading_date, file_id, forts=forts)

    if len(data) > MAX_ARCHIVE or hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("Order log archive mismatch")

    return data


def _member(data: bytes, trading_date: date, segment: str) -> bytes:
    with ZipFile(io.BytesIO(data)) as archive:
        files = archive.infolist()
        day = trading_date.strftime("%Y%m%d")
        if segment in {"SPBFUT", "SPBOPT"}:
            folder = f"OrderLog{day}_A/"
            prefix = f"{folder}{day}_"
            product = "fut" if segment == "SPBFUT" else "opt"
            name = f"{prefix}{product}_ord.csv"
            allowed = {folder} | {
                f"{prefix}{market}_{kind}.csv"
                for market in ("fut", "opt")
                for kind in ("ord", "deal")
            }
        elif segment in {"OFZ", "Bonds", "EuroBonds"}:
            name = f"OrderLog_{day}_{segment}.txt"
            allowed = {f"OrderLog_{day}_{part}.txt" for part in ("OFZ", "Bonds", "EuroBonds")}
        else:
            name = f"OrderLog{day}.txt"
            allowed = {name}

        names = {item.filename for item in files}

        if (
            len(names) != len(files)
            or name not in names
            or not names <= allowed
            or sum(item.file_size for item in files) > MAX_CSV
        ):
            raise ValueError("Unexpected order log member")
        return archive.read(name)


def _page(
    source: Listing,
    kind: Kind,
    events: list[OrderBookDepth] | list[QuoteTick] | list[TradeTick],
    excess: int | None,
    window: tuple[int, int, int],
) -> Page:
    offset, start, end = window
    left = bisect_left(events, start, key=lambda row: row.ts_init)
    right = bisect_left(events, end, key=lambda row: row.ts_init)
    page = events[left + offset : min(left + offset + PAGE_SIZE, right)]
    rows: list[Quote] | list[Trade] | list[Depth]

    if kind == "quotes":
        rows = [quote_row(row) for row in page if isinstance(row, QuoteTick)]
    elif kind == "trades":
        rows = [trade_row(row) for row in page if isinstance(row, TradeTick)]
    else:
        rows = [depth_row(row) for row in page if isinstance(row, OrderBookDepth)]

    if len(rows) != len(page):
        raise ValueError("Unexpected order log type")

    return Page(
        source=source,
        kind=kind,
        excess_executions=excess,
        first_init_ns=str(events[left].ts_init) if right > left else None,
        last_init_ns=str(events[right - 1].ts_init) if right > left else None,
        count=right - left,
        next_offset=offset + PAGE_SIZE if left + offset + PAGE_SIZE < right else None,
        rows=rows,
    )


def _listings(index: Path) -> dict[str, Listing]:
    with index.open("rb") as stream:
        raw = stream.read(MAX_INDEX + 1)

    if len(raw) > MAX_INDEX:
        raise ValueError("Oversized order log index")
    entries: dict[str, Listing] = {}

    for source in TypeAdapter(list[Source]).validate_json(raw):
        if (source.board == "TQCB") != (source.corporate_member is not None):
            raise ValueError("Specify corporate_member only and always for TQCB")
        tick = Decimal(source.price_increment)
        if tick <= 0 or Price.from_str(source.price_increment).as_decimal() != tick:
            raise ValueError("Invalid price increment")
        key = hashlib.sha256(source.model_dump_json().encode()).hexdigest()
        if key in entries:
            raise ValueError("Duplicate order log")
        entries[key] = Listing(**source.model_dump(), log_id=key)

    return entries


def _member_key(source: Listing) -> tuple[date, str, int | None, str]:
    segment = source.corporate_member or ("OFZ" if source.board == "TQOB" else source.board)
    return source.trading_date, source.archive_sha256, source.moex_file_id, segment


def _replayer(index: Path, batch: list[Listing] | None = None) -> Callable:
    archive = lru_cache(maxsize=1)(_archive)
    groups: dict[tuple[date, str, int | None, str], list[str]] = {}
    for item in batch or []:
        groups.setdefault(_member_key(item), []).append(item.instrument_id)

    @lru_cache(maxsize=1)
    def member(day: date, digest: str, file_id: int | None, segment: str) -> bytes:
        data = archive(index.parent, day, digest, file_id, forts=segment in {"SPBFUT", "SPBOPT"})
        return _member(data, day, segment)

    @lru_cache(maxsize=1)
    def partition(key: tuple[date, str, int | None, str]) -> dict[str, bytes]:
        names = groups[key]
        rows = MoexHistoryClient.select_full_order_logs(
            member(*key),
            [InstrumentId.from_str(name) for name in names],
            key[0].isoformat(),
        )
        return dict(zip(names, rows, strict=True))

    @lru_cache(maxsize=1)
    def selected(source: Listing) -> bytes:
        key = _member_key(source)
        if key in groups:
            return partition(key)[source.instrument_id]
        return MoexHistoryClient.select_full_order_log(
            member(*key),
            InstrumentId.from_str(source.instrument_id),
            source.trading_date.isoformat(),
        )

    @lru_cache(maxsize=1)
    def replay(
        source: Listing,
        *,
        prints_only: bool,
    ) -> tuple[list[TradeTick], list[OrderBookDepth], list[QuoteTick], int | None]:
        args = (
            selected(source),
            InstrumentId.from_str(source.instrument_id),
            source.trading_date.isoformat(),
            Price.from_str(source.price_increment),
        )

        delay = int(source.assumed_delay_ns)

        if prints_only:
            return (
                MoexHistoryClient.full_order_log_trades(*args, assumed_delay_ns=delay),
                [],
                [],
                None,
            )
        return MoexHistoryClient.full_order_log(
            *args,
            interval_secs=source.interval_secs,
            levels=source.levels,
            assumed_delay_ns=delay,
            allow_excess_executions=source.allow_excess_executions,
        )

    return replay


def _store[T: (TradeTick, QuoteTick, OrderBookDepth)](
    rows: list[T],
    write: Callable[[list[T]], str],
    query: Callable[[list[str], int, int], list[T]],
    serialize: Callable[[T], BaseModel],
) -> None:
    if not rows:
        return
    write(rows)
    saved = query([str(rows[0].instrument_id)], rows[0].ts_init, rows[-1].ts_init)
    if len(rows) != len(saved) or any(
        left.instrument_id != right.instrument_id or serialize(left) != serialize(right)
        for left, right in zip(rows, saved, strict=True)
    ):
        raise ValueError("Order log Parquet verification failed")


def build_order_log_catalog(index: Path, parent: Path) -> Path:
    """
    Build a new native Parquet snapshot from pinned market archives.

    Supply a private parent directory. Only use the returned directory after successful
    verification. Keep the provenance file with the snapshot. The operator must supply
    dated instruments separately for backtesting.

    """
    entries = sorted(
        _listings(index).values(),
        key=lambda row: (
            row.trading_date,
            row.archive_sha256,
            row.moex_file_id or 0,
            _member_key(row)[3],
        ),
    )
    sessions = {(row.instrument_id, row.trading_date) for row in entries}
    if not entries or len(sessions) != len(entries):
        raise ValueError("Expected one replay policy per instrument and session")

    replay = _replayer(index, entries)
    previous: dict[str, int] = {}
    with ExitStack() as cleanup:
        directory = Path(mkdtemp(prefix="moex-", dir=parent))
        cleanup.callback(shutil.rmtree, directory)
        catalog = ParquetDataCatalog(str(directory))
        with (directory / "order_logs.jsonl").open("x", encoding="utf-8", newline="\n") as stream:
            for source in entries:
                trades, depths, quotes, excess = replay(source, prints_only=False)
                populated = [rows for rows in (trades, depths, quotes) if rows]
                if not populated:
                    raise ValueError("Empty order log replay")
                first = min(rows[0].ts_init for rows in populated)
                last = max(rows[-1].ts_init for rows in populated)

                if first <= previous.get(source.instrument_id, 0):
                    raise ValueError("Overlapping order log sessions")
                previous[source.instrument_id] = last
                _store(trades, catalog.write_trades, catalog.query_trades, trade_row)
                _store(quotes, catalog.write_quotes, catalog.query_quotes, quote_row)
                _store(
                    depths,
                    catalog.write_order_book_depths,
                    catalog.query_order_book_depths,
                    depth_row,
                )

                record = Snapshot(
                    source=source,
                    first_init_ns=str(first),
                    last_init_ns=str(last),
                    trades=len(trades),
                    quotes=len(quotes),
                    depth=len(depths),
                    excess_executions=excess,
                )

                stream.write(record.model_dump_json() + "\n")
        cleanup.pop_all()
    return directory


def register_order_logs(server: FastMCP, index: Path) -> None:
    """
    Register isolated read-only archives.

    Keep one verified extraction per server.

    """
    entries = _listings(index)
    lock = threading.Lock()
    replay = _replayer(index)

    def read(source: Listing, kind: Kind, offset: int, start: int, end: int) -> Page:
        if not lock.acquire(blocking=False):
            raise ValueError("Order log reader busy")
        try:
            trades, depths, quotes, excess = replay(source, prints_only=kind == "trades")
            events = trades if kind == "trades" else depths if kind == "depth" else quotes
            return _page(source, kind, events, excess, (offset, start, end))
        except (BadZipFile, HTTPException, OSError, RuntimeError, ValueError):
            raise ValueError("Order log verification or replay failed") from None
        finally:
            lock.release()

    @server.tool(name="catalog.order_logs", annotations=READ)
    def order_logs(instrument_id: Instrument | None = None, offset: Offset = 0) -> list[Listing]:
        """
        List pinned MOEX archives and sampling policies without fetching data.

        A storage_precision increment preserves source decimals only. Confirm the
        historical tick before using prices for execution research.

        """
        return [
            entry
            for entry in entries.values()
            if instrument_id is None or entry.instrument_id == instrument_id
        ][offset : offset + PAGE_SIZE]

    @server.tool(name="market.order_log", annotations=PULL)
    async def order_log(
        log_id: Digest,
        kind: Kind,
        offset: Offset = 0,
        start_ns: Nanos | None = None,
        end_ns: Nanos | None = None,
    ) -> Page:
        """
        Pull a pinned MOEX log and page 100 rows by modeled UTC receipt in [start,end).

        Check first and last receipt, count and excess executions. Trades can be read
        independently of book reconstruction. Completeness is unverified. No changes to
        the backtest catalog or account.

        """
        start = int(start_ns or "0")
        end = int(end_ns) if end_ns is not None else 2**64
        if log_id not in entries or start >= end:
            raise ValueError("Unknown order log or invalid window")
        return await asyncio.to_thread(read, entries[log_id], kind, offset, start, end)

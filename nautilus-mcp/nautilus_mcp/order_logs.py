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
from decimal import localcontext
from functools import lru_cache
from http import HTTPStatus
from http.client import HTTPException
from http.client import HTTPSConnection
from itertools import pairwise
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
from nautilus_trader.model import OrderBookDelta
from nautilus_trader.model import OrderBookDepth
from nautilus_trader.model import Price
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TradeTick
from nautilus_trader.persistence import ParquetDataCatalog


Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
Kind = Literal["depth", "quotes", "trades", "deltas"]
Board = Literal["TQBR", "TQOB", "TQCB", "CETS", "SPBFUT", "SPBOPT"]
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
    deltas: int = 0
    excess_executions: int
    completeness_verified: Literal[False] = False


class LogSummary(BaseModel):
    """
    Summarize a receipt window without imputing liquidity between snapshots.
    """

    log_id: Digest
    instrument_id: Instrument
    sample: bool
    completeness_verified: Literal[False] = False
    first_init_ns: str | None
    last_init_ns: str | None
    trades: int
    volume: str
    last_price: str | None
    depth: int
    quotes: int
    one_sided: int
    max_spread: str | None
    max_depth_gap_ns: str | None
    excess_executions: int | None


class Delta(BaseModel):
    """
    One visible L3 change with a session-local sequence and remaining quantity.
    """

    action: str
    side: str
    order_id: str
    price: str
    size: str
    sequence: str
    flags: int
    ts_event: str
    ts_init: str


def _delta_row(delta: OrderBookDelta) -> Delta:
    order = delta.order
    if order.side is None:
        raise ValueError("Missing order side")

    return Delta(
        action=delta.action.name,
        side=order.side.name,
        order_id=str(order.order_id),
        price=str(order.price),
        size=str(order.size),
        sequence=str(delta.sequence),
        flags=delta.flags,
        ts_event=str(delta.ts_event),
        ts_init=str(delta.ts_init),
    )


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
    rows: list[Quote] | list[Depth] | list[Trade] | list[Delta]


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
    events: list[OrderBookDepth] | list[QuoteTick] | list[TradeTick] | list[OrderBookDelta],
    excess: int | None,
    window: tuple[int, int, int],
) -> Page:
    offset, start, end = window
    left = bisect_left(events, start, key=lambda row: row.ts_init)
    right = bisect_left(events, end, key=lambda row: row.ts_init)
    page = events[left + offset : min(left + offset + PAGE_SIZE, right)]
    rows: list[Quote] | list[Trade] | list[Depth] | list[Delta]

    if kind == "deltas":
        rows = [_delta_row(row) for row in page if isinstance(row, OrderBookDelta)]
    elif kind == "quotes":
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


def _partition(csv: bytes, day: date, instruments: dict[str, InstrumentId]) -> dict[str, bytes]:
    rows = MoexHistoryClient.select_full_order_logs(
        csv,
        list(instruments.values()),
        day.isoformat(),
    )
    return dict(zip(instruments, rows, strict=True))


def _decode_log(
    source: Listing,
    raw: bytes,
    instrument: InstrumentId,
    *,
    prints_only: bool,
    l3: bool,
) -> tuple[
    list[TradeTick],
    list[OrderBookDepth],
    list[QuoteTick],
    int | None,
    list[OrderBookDelta],
]:
    args = (
        raw,
        instrument,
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
            [],
        )

    if l3:
        if source.allow_excess_executions:
            raise ValueError("L3 replay requires strict visible quantities")
        trades, depths, quotes, deltas = MoexHistoryClient.full_order_log_l3(
            *args,
            interval_secs=source.interval_secs,
            levels=source.levels,
            assumed_delay_ns=delay,
        )
        return trades, depths, quotes, 0, deltas
    trades, depths, quotes, excess = MoexHistoryClient.full_order_log(
        *args,
        interval_secs=source.interval_secs,
        levels=source.levels,
        assumed_delay_ns=delay,
        allow_excess_executions=source.allow_excess_executions,
    )

    return trades, depths, quotes, excess, []


def _replayer(index: Path, batch: list[Listing]) -> Callable:
    archive = lru_cache(maxsize=1)(_archive)
    groups: dict[tuple[date, str, int | None, str], dict[str, InstrumentId]] = {}
    for item in batch:
        groups.setdefault(_member_key(item), {})[item.instrument_id] = InstrumentId.from_str(
            item.instrument_id,
        )

    @lru_cache(maxsize=1)
    def member(day: date, digest: str, file_id: int | None, segment: str) -> bytes:
        data = archive(index.parent, day, digest, file_id, forts=segment in {"SPBFUT", "SPBOPT"})
        return _member(data, day, segment)

    @lru_cache(maxsize=1)
    def selected(key: tuple[date, str, int | None, str]) -> dict[str, bytes] | None:
        csv = member(*key)
        try:
            return _partition(csv, key[0], groups[key])
        except ValueError:
            # A missing sibling in the index must not hide a valid selection.
            # The requested subset still passes the same strict native decoder.
            return None

    @lru_cache(maxsize=1)
    def subset(key: tuple[date, str, int | None, str], names: tuple[str, ...]) -> dict[str, bytes]:
        return _partition(member(*key), key[0], {name: groups[key][name] for name in names})

    @lru_cache(maxsize=1)
    def replay(
        source: Listing,
        *,
        prints_only: bool,
        l3: bool = False,
        requested: tuple[str, ...] = (),
    ) -> tuple[
        list[TradeTick],
        list[OrderBookDepth],
        list[QuoteTick],
        int | None,
        list[OrderBookDelta],
    ]:
        key = _member_key(source)
        rows = selected(key)
        if rows is None:
            if not requested:
                raise ValueError("Invalid snapshot selection")
            rows = subset(key, requested)

        return _decode_log(
            source,
            rows[source.instrument_id],
            groups[key][source.instrument_id],
            prints_only=prints_only,
            l3=l3,
        )

    return replay


def _store[T: (TradeTick, QuoteTick, OrderBookDepth, OrderBookDelta)](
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


def build_order_log_catalog(index: Path, parent: Path, *, include_l3: bool = False) -> Path:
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

    if include_l3 and len({row.instrument_id for row in entries}) != len(entries):
        raise ValueError("Use one session per instrument for L3 replay")

    replay = _replayer(index, entries)
    previous: dict[str, int] = {}
    with ExitStack() as cleanup:
        directory = Path(mkdtemp(prefix="moex-", dir=parent))
        cleanup.callback(shutil.rmtree, directory)
        catalog = ParquetDataCatalog(str(directory))
        with (directory / "order_logs.jsonl").open("x", encoding="utf-8", newline="\n") as stream:
            for source in entries:
                trades, depths, quotes, excess, deltas = replay(
                    source,
                    prints_only=False,
                    l3=include_l3,
                )
                populated = [rows for rows in (trades, depths, quotes, deltas) if rows]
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

                _store(
                    deltas,
                    catalog.write_order_book_deltas,
                    catalog.query_order_book_deltas,
                    _delta_row,
                )

                record = Snapshot(
                    deltas=len(deltas),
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


def _window[T: (TradeTick, QuoteTick, OrderBookDepth)](
    rows: list[T],
    start: int,
    end: int,
) -> list[T]:
    left = bisect_left(rows, start, key=lambda row: row.ts_init)
    right = bisect_left(rows, end, key=lambda row: row.ts_init)
    return rows[left:right]


def _summarize(
    source: Listing,
    replay: Callable,
    requested: tuple[str, ...],
    start: int,
    end: int,
) -> LogSummary:
    trades, depths, quotes, excess, _ = replay(source, prints_only=False, requested=requested)
    trades = _window(trades, start, end)
    depths = _window(depths, start, end)
    quotes = _window(quotes, start, end)
    populated = [rows for rows in (trades, depths) if rows]
    gap = max((b.ts_init - a.ts_init for a, b in pairwise(depths)), default=None)

    with localcontext() as context:
        context.prec = 64
        volume = sum((row.size.as_decimal() for row in trades), Decimal(0))
        spread = max(
            (row.ask_price.as_decimal() - row.bid_price.as_decimal() for row in quotes),
            default=None,
        )

    return LogSummary(
        log_id=source.log_id,
        instrument_id=source.instrument_id,
        sample=source.sample,
        first_init_ns=str(min(rows[0].ts_init for rows in populated)) if populated else None,
        last_init_ns=str(max(rows[-1].ts_init for rows in populated)) if populated else None,
        trades=len(trades),
        volume=str(volume),
        last_price=str(trades[-1].price) if trades else None,
        depth=len(depths),
        quotes=len(quotes),
        one_sided=len(depths) - len(quotes),
        max_spread=str(spread) if spread is not None else None,
        max_depth_gap_ns=str(gap) if gap is not None else None,
        excess_executions=excess if start == 0 and end == 2**64 else None,
    )


def _scan_sources(
    entries: dict[str, Listing],
    log_ids: list[str],
    start_ns: str | None,
    end_ns: str | None,
) -> tuple[list[Listing], tuple[str, ...], int, int]:
    start = int(start_ns or "0")
    end = int(end_ns) if end_ns is not None else 2**64
    if start >= end or any(key not in entries for key in log_ids):
        raise ValueError("Unknown order log or invalid window")
    sources = [entries[key] for key in log_ids]
    names = tuple(source.instrument_id for source in sources)
    if len(set(names)) != len(names) or len({_member_key(row) for row in sources}) != 1:
        raise ValueError("Expected distinct instruments in a single archive member")

    return sources, names, start, end


def register_order_logs(server: FastMCP, index: Path) -> None:
    """
    Register isolated read-only archives.

    Keep one verified extraction per server.

    """
    entries = _listings(index)
    lock = threading.Lock()
    replay = _replayer(index, list(entries.values()))

    def guarded[T](operation: Callable[[], T]) -> T:
        if not lock.acquire(blocking=False):
            raise ValueError("Order log reader busy")
        try:
            return operation()
        except (BadZipFile, HTTPException, OSError, RuntimeError, ValueError):
            raise ValueError("Order log verification or replay failed") from None
        finally:
            lock.release()

    @server.tool(name="catalog.order_logs", annotations=READ)
    def order_logs(
        instrument_id: Instrument | None = None,
        offset: Offset = 0,
        board: Board | None = None,
        trading_date: date | None = None,
        archive_sha256: Digest | None = None,
    ) -> list[Listing]:
        """
        List pinned MOEX archives and sampling policies without fetching data.

        A storage_precision increment preserves source decimals only. Confirm the
        historical tick before using prices for execution research.

        """
        return [
            entry
            for entry in entries.values()
            if (instrument_id is None or entry.instrument_id == instrument_id)
            and (board is None or entry.board == board)
            and (trading_date is None or entry.trading_date == trading_date)
            and (archive_sha256 is None or entry.archive_sha256 == archive_sha256)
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

        Strict deltas carry remaining displayed sizes and local sequences. Read through
        F_LAST (128) before matching, even across page boundaries. Check first and last
        receipt, count and excess executions. Trades can be read independently of book
        reconstruction. Completeness is unverified. No changes to the backtest catalog
        or account.

        """
        start = int(start_ns or "0")
        end = int(end_ns) if end_ns is not None else 2**64
        if log_id not in entries or start >= end:
            raise ValueError("Unknown order log or invalid window")
        source = entries[log_id]

        def read() -> Page:
            trades, depths, quotes, excess, deltas = replay(
                source,
                l3=kind == "deltas",
                prints_only=kind == "trades",
                requested=(source.instrument_id,),
            )
            events = {"trades": trades, "depth": depths, "quotes": quotes, "deltas": deltas}[kind]
            return _page(source, kind, events, excess, (offset, start, end))

        return await asyncio.to_thread(guarded, read)

    @server.tool(name="market.order_log_scan", annotations=PULL)
    async def order_log_scan(
        log_ids: Annotated[list[Digest], Field(min_length=1, max_length=PAGE_SIZE)],
        start_ns: Nanos | None = None,
        end_ns: Nanos | None = None,
    ) -> list[LogSummary]:
        """
        Scan up to 100 distinct instruments in one archive member in request order.

        Use catalog.order_logs IDs. Filter by modeled UTC receipt in [start,end).
        Quantities and spreads retain source units. Gaps measure time between observed
        snapshots. Excess executions are reported only for whole files.

        """
        sources, names, start, end = _scan_sources(entries, log_ids, start_ns, end_ns)

        def scan() -> list[LogSummary]:
            return [_summarize(source, replay, names, start, end) for source in sources]

        return await asyncio.to_thread(guarded, scan)

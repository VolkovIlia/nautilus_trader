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
Expose bounded, read-only native Parquet market data queries.
"""

import hashlib
import json
import re
from collections.abc import Callable
from itertools import pairwise
from pathlib import Path
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field

from nautilus_trader.model import BookOrder
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import NautilusDataType
from nautilus_trader.model import OptionGreeks
from nautilus_trader.model import OrderBookDepth
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TradeTick
from nautilus_trader.persistence import ParquetDataCatalog


Interval = Literal["1-MINUTE", "1-HOUR"]
Nanos = Annotated[str, Field(pattern=r"^[0-9]{1,19}$")]
READ = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False)
DAY_NS = 86400 * 10**9


class Candle(BaseModel):
    """
    Preserve native precision and both timestamps on JSON transports.
    """

    ts_event: str
    ts_init: str
    open: str
    high: str
    low: str
    close: str
    volume: str


class Export(BaseModel):
    """
    Return a UTF-8 JSON Lines artifact and digest including the final newline.
    """

    jsonl: str
    sha256: str
    count: int


class Dataset(BaseModel):
    """
    Preserve observation order and flag intervals longer than the bar period.
    """

    series: str
    cutoff_ns: str
    rows: list[Candle]
    gaps: int
    max_step_ns: str | None
    max_lag_ns: str


def _series(identifiers: set[str], instrument_id: str, interval: Interval) -> str:
    if instrument_id not in identifiers or not re.fullmatch(r"[a-zA-Z0-9_-]+\.MOEX", instrument_id):
        raise ValueError("Unknown MOEX instrument")
    return f"{instrument_id}-{interval}-LAST-EXTERNAL"


def register_history(server: FastMCP, directory: Path, identifiers: set[str]) -> None:
    """
    Limit requests to known native MOEX IDs and a server-owned catalog.
    """
    if not directory.is_dir():
        raise ValueError("Missing Parquet directory")

    _register_events(server, EventReader(directory, identifiers))

    @server.tool(name="catalog.coverage", annotations=READ)
    def coverage(instrument_id: str, interval: Interval) -> list[tuple[str, str]]:
        """
        Return file intervals as UTC nanoseconds.

        Intervals may contain gaps.

        """
        identifier = _series(identifiers, instrument_id, interval)
        try:
            catalog = ParquetDataCatalog(str(directory))
            intervals = catalog.get_intervals(NautilusDataType.Bar, identifier)
        except (OSError, RuntimeError, ValueError):
            raise ValueError("Catalog metadata unavailable") from None
        return [(str(start), str(end)) for start, end in intervals]

    @server.tool(name="market.bars", annotations=READ)
    def bars(
        instrument_id: str,
        interval: Interval,
        start_ns: Nanos,
        end_ns: Nanos,
    ) -> list[Candle]:
        """
        Read one day or less by UTC ts_init in [start,end).

        Return decimal strings.

        """
        identifier = _series(identifiers, instrument_id, interval)
        start, end = int(start_ns), int(end_ns)
        if not 0 < end - start <= DAY_NS or end > 2**63 - 1:
            raise ValueError("Invalid history window")
        try:
            catalog = ParquetDataCatalog(str(directory))
            records = catalog.query_bars([identifier], start, end - 1)
        except (OSError, RuntimeError, ValueError):
            raise ValueError("Catalog query failed") from None

        if any(
            str(row.bar_type) != identifier or not start <= row.ts_init < end for row in records
        ):
            raise ValueError("Unexpected catalog result")

        records = sorted(records, key=lambda row: (row.ts_init, row.ts_event))
        if len({row.ts_event for row in records}) != len(records):
            raise ValueError("Conflicting or duplicate bar times")
        return [
            Candle(
                ts_event=str(row.ts_event),
                ts_init=str(row.ts_init),
                open=str(row.open),
                high=str(row.high),
                low=str(row.low),
                close=str(row.close),
                volume=str(row.volume),
            )
            for row in records
        ]

    _register_extracts(server, identifiers, bars)


def _register_extracts(
    server: FastMCP,
    identifiers: set[str],
    bars: Callable[[str, Interval, str, str], list[Candle]],
) -> None:
    @server.tool(name="catalog.export", annotations=READ)
    def export_bars(
        instrument_id: str,
        interval: Interval,
        start_ns: Nanos,
        end_ns: Nanos,
    ) -> Export:
        """
        Export canonical JSON Lines with a series header and exact OHLCV rows.
        """
        rows = bars(instrument_id, interval, start_ns, end_ns)

        header = {
            "schema": "nautilus-moex-bars/v1",
            "series": _series(identifiers, instrument_id, interval),
            "start_ns": str(int(start_ns)),
            "end_ns": str(int(end_ns)),
        }

        records = [header, *(row.model_dump() for row in rows)]
        payload = "".join(
            json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n" for record in records
        )

        return Export(
            jsonl=payload,
            sha256=hashlib.sha256(payload.encode()).hexdigest(),
            count=len(rows),
        )

    @server.tool(name="research.data", annotations=READ)
    def research_data(
        instrument_id: str,
        interval: Interval,
        start_ns: Nanos,
        end_ns: Nanos,
        as_of_ns: Nanos,
    ) -> Dataset:
        """
        Select bars observable before a UTC cutoff and measure event-time gaps.
        """
        cutoff = min(int(as_of_ns), int(end_ns))
        rows = bars(instrument_id, interval, start_ns, str(cutoff))
        if not rows:
            raise ValueError("No observations before cutoff")

        if any(int(row.ts_event) > int(row.ts_init) for row in rows):
            raise ValueError("Bar observed before its event")

        steps = [int(b.ts_event) - int(a.ts_event) for a, b in pairwise(rows)]
        if any(step <= 0 for step in steps):
            raise ValueError("Non-monotone event times")
        period = (60 if interval == "1-MINUTE" else 3600) * 10**9

        return Dataset(
            series=_series(identifiers, instrument_id, interval),
            cutoff_ns=str(cutoff),
            rows=rows,
            gaps=sum(step > period for step in steps),
            max_step_ns=str(max(steps)) if steps else None,
            max_lag_ns=str(max(int(r.ts_init) - int(r.ts_event) for r in rows)),
        )


class Observation(BaseModel):
    """
    Preserve native event and initialization timestamps as UTC nanosecond strings.
    """

    ts_event: str
    ts_init: str


class Quote(Observation):
    """
    Report bid and ask prices and sizes in instrument units.
    """

    bid_price: str
    ask_price: str
    bid_size: str
    ask_size: str


class Trade(Observation):
    """
    Report individual prints without merging concurrent trades.
    """

    trade_id: str
    price: str
    size: str
    aggressor_side: str


class Level(BaseModel):
    """
    Preserve price, size, order identity and level count.
    """

    price: str
    size: str
    order_id: str
    count: int


class Depth(Observation):
    """
    Return full depth snapshots with native flags and sequence.
    """

    bids: list[Level]
    asks: list[Level]
    flags: int
    sequence: str


class Status(Observation):
    """
    Keep unknown trading permissions distinct from negative permissions.
    """

    action: str
    reason: str | None
    trading_event: str | None
    is_trading: bool | None
    is_quoting: bool | None
    is_short_sell_restricted: bool | None


class Greeks(Observation):
    """
    Preserve native sensitivity convention and optional measures.
    """

    convention: str
    delta: float
    gamma: float
    theta: float
    vega: float
    rho: float
    mark_iv: float | None
    bid_iv: float | None
    ask_iv: float | None
    underlying_price: float | None
    open_interest: float | None


def _levels(orders: list[BookOrder], counts: list[int]) -> list[Level]:
    return [
        Level(
            price=str(order.price),
            size=str(order.size),
            order_id=str(order.order_id),
            count=count,
        )
        for order, count in zip(orders, counts, strict=True)
        if order.side is not None
    ]


def _timestamps(
    record: QuoteTick | TradeTick | OrderBookDepth | InstrumentStatus | OptionGreeks,
) -> dict[str, str]:
    return {"ts_event": str(record.ts_event), "ts_init": str(record.ts_init)}


Offset = Annotated[int, Field(ge=0)]
MAX_WINDOW_NS = 60 * 10**9
PAGE_SIZE = 100


class EventReader:
    """
    Read bounded pages using only native typed queries.
    """

    def __init__(self, directory: Path, identifiers: set[str]) -> None:
        """
        Bind immutable server-side access constraints.
        """
        self.directory = directory
        self.identifiers = identifiers

    def page[T: (QuoteTick, TradeTick, OrderBookDepth, InstrumentStatus, OptionGreeks)](
        self,
        query: Callable[..., list[T]],
        instrument_id: str,
        start_ns: str,
        end_ns: str,
        offset: int,
    ) -> list[T]:
        """
        Check storage boundaries and return up to 100 observations.
        """
        if instrument_id not in self.identifiers or not re.fullmatch(
            r"[a-zA-Z0-9_-]+\.MOEX",
            instrument_id,
        ):
            raise ValueError("Unknown MOEX instrument")
        start, end = int(start_ns), int(end_ns)
        if not 0 < end - start <= MAX_WINDOW_NS or end > 2**63 - 1:
            raise ValueError("Expected a time range of at most 60 seconds")
        try:
            catalog = ParquetDataCatalog(str(self.directory))
            records = query(catalog, [instrument_id], start, end - 1)
        except (ValueError, RuntimeError, OSError):
            raise ValueError("Event query failed") from None

        if any(
            str(row.instrument_id) != instrument_id or not start <= row.ts_init < end
            for row in records
        ):
            raise ValueError("Unexpected event query result")
        return records[offset : offset + PAGE_SIZE]


def _register_events(server: FastMCP, reader: EventReader) -> None:
    @server.tool(name="market.quotes", annotations=READ)
    def quotes(
        instrument_id: str,
        start_ns: Nanos,
        end_ns: Nanos,
        offset: Offset = 0,
    ) -> list[Quote]:
        """
        Read 100 archived quotes by ts_init in [start,end), UTC ns, up to 60 seconds.
        """
        return [
            Quote(
                **_timestamps(row),
                bid_price=str(row.bid_price),
                ask_price=str(row.ask_price),
                bid_size=str(row.bid_size),
                ask_size=str(row.ask_size),
            )
            for row in reader.page(
                ParquetDataCatalog.query_quotes,
                instrument_id,
                start_ns,
                end_ns,
                offset,
            )
        ]

    @server.tool(name="market.trades", annotations=READ)
    def trades(
        instrument_id: str,
        start_ns: Nanos,
        end_ns: Nanos,
        offset: Offset = 0,
    ) -> list[Trade]:
        """
        Read 100 archived trades by ts_init in [start,end), UTC ns, up to 60 seconds.
        """
        return [
            Trade(
                **_timestamps(row),
                trade_id=str(row.trade_id),
                price=str(row.price),
                size=str(row.size),
                aggressor_side=row.aggressor_side.name,
            )
            for row in reader.page(
                ParquetDataCatalog.query_trades,
                instrument_id,
                start_ns,
                end_ns,
                offset,
            )
        ]

    @server.tool(name="market.depth", annotations=READ)
    def depth(
        instrument_id: str,
        start_ns: Nanos,
        end_ns: Nanos,
        offset: Offset = 0,
    ) -> list[Depth]:
        """
        Read 100 archived books by ts_init in [start,end), UTC ns, up to 60 seconds.
        """
        return [
            Depth(
                **_timestamps(row),
                bids=_levels(row.bids, row.bid_counts),
                asks=_levels(row.asks, row.ask_counts),
                flags=row.flags,
                sequence=str(row.sequence),
            )
            for row in reader.page(
                ParquetDataCatalog.query_order_book_depths,
                instrument_id,
                start_ns,
                end_ns,
                offset,
            )
        ]

    @server.tool(name="market.status", annotations=READ)
    def status(
        instrument_id: str,
        start_ns: Nanos,
        end_ns: Nanos,
        offset: Offset = 0,
    ) -> list[Status]:
        """
        Read 100 archived statuses by ts_init in [start,end), UTC ns, up to 60 seconds.
        """
        return [
            Status(
                **_timestamps(row),
                action=row.action.name,
                reason=row.reason,
                trading_event=row.trading_event,
                is_trading=row.is_trading,
                is_quoting=row.is_quoting,
                is_short_sell_restricted=row.is_short_sell_restricted,
            )
            for row in reader.page(
                ParquetDataCatalog.query_instrument_statuses,
                instrument_id,
                start_ns,
                end_ns,
                offset,
            )
        ]

    @server.tool(name="derivatives.greeks", annotations=READ)
    def greeks(
        instrument_id: str,
        start_ns: Nanos,
        end_ns: Nanos,
        offset: Offset = 0,
    ) -> list[Greeks]:
        """
        Read 100 archived Greeks by ts_init in [start,end), UTC ns, up to 60 seconds.
        """
        return [
            Greeks(
                **_timestamps(row),
                convention=row.convention.name,
                delta=row.delta,
                gamma=row.gamma,
                theta=row.theta,
                vega=row.vega,
                rho=row.rho,
                mark_iv=row.mark_iv,
                bid_iv=row.bid_iv,
                ask_iv=row.ask_iv,
                underlying_price=row.underlying_price,
                open_interest=row.open_interest,
            )
            for row in reader.page(
                ParquetDataCatalog.query_option_greeks,
                instrument_id,
                start_ns,
                end_ns,
                offset,
            )
        ]

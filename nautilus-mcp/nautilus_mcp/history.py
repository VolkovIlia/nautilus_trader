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
from typing import get_args

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field

from nautilus_trader.model import Bar
from nautilus_trader.model import BarSpecification
from nautilus_trader.model import BarType
from nautilus_trader.model import BookOrder
from nautilus_trader.model import FundingRateUpdate
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import NautilusDataType
from nautilus_trader.model import OptionGreeks
from nautilus_trader.model import OrderBookDepth
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TradeTick
from nautilus_trader.persistence import ParquetDataCatalog


Interval = Literal[
    "1-MINUTE",
    "2-MINUTE",
    "3-MINUTE",
    "5-MINUTE",
    "10-MINUTE",
    "15-MINUTE",
    "30-MINUTE",
    "1-HOUR",
    "2-HOUR",
    "4-HOUR",
]
PERIOD_NS: dict[Interval, int] = {
    key: BarSpecification.from_str(f"{key}-LAST").get_interval_ns() for key in get_args(Interval)
}
ISS_INTERVALS = {"1-MINUTE", "10-MINUTE", "1-HOUR"}
TimeBasis = Literal["receipt", "close"]
Nanos = Annotated[str, Field(pattern=r"^[0-9]{1,19}$")]
READ = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False)
DAY_NS = 86400 * 10**9
# Fractional SPBOPT strikes include a decimal point inside the exchange code.
_MOEX_ID = re.compile(
    r"(?:[a-zA-Z0-9_-]+|[a-zA-Z0-9_-]*[0-9]\.[0-9][a-zA-Z0-9_-]*-SPBOPT)\.MOEX",
)


Kind = Literal["bars", "quotes", "trades", "depth", "status", "greeks", "funding"]

DATA_TYPES = {
    "bars": NautilusDataType.Bar,
    "quotes": NautilusDataType.QuoteTick,
    "trades": NautilusDataType.TradeTick,
    "depth": NautilusDataType.OrderBookDepth,
    "status": NautilusDataType.InstrumentStatus,
    "greeks": NautilusDataType.OptionGreeks,
    "funding": NautilusDataType.FundingRateUpdate,
}


class Coverage(BaseModel):
    """
    Summarize file intervals without implying continuous trading or complete data.
    """

    first_ns: str | None
    last_ns: str | None
    interval_count: int


class Series(BaseModel):
    """
    Identify one available market data series without exposing storage paths.
    """

    instrument_id: str
    kind: Kind
    interval: Interval | None
    coverage: Coverage | None = Field(default=None, exclude_if=lambda value: value is None)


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

    @classmethod
    def from_bar(cls, row: Bar) -> "Candle":
        """
        Preserve decimal precision for archived and on-demand observations.
        """
        return cls(
            ts_event=str(row.ts_event),
            ts_init=str(row.ts_init),
            open=str(row.open),
            high=str(row.high),
            low=str(row.low),
            close=str(row.close),
            volume=str(row.volume),
        )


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


def _check_instrument(identifiers: set[str], instrument_id: str) -> None:
    if instrument_id not in identifiers or not _MOEX_ID.fullmatch(instrument_id):
        raise ValueError("Unknown MOEX instrument")


def _series(identifiers: set[str], instrument_id: str, interval: Interval) -> str:
    _check_instrument(identifiers, instrument_id)
    return f"{instrument_id}-{interval}-LAST-EXTERNAL"


def _coverage(catalog: ParquetDataCatalog, kind: Kind, identifier: str) -> Coverage:
    try:
        ranges = catalog.get_intervals(DATA_TYPES[kind], identifier)
    except (OSError, RuntimeError, ValueError):
        raise ValueError("Catalog metadata unavailable") from None

    if not ranges:
        return Coverage(first_ns=None, last_ns=None, interval_count=0)

    return Coverage(
        first_ns=str(min(start for start, _ in ranges)),
        last_ns=str(max(end for _, end in ranges)),
        interval_count=len(ranges),
    )


def _series_root(
    server: FastMCP,
    directory: Path,
    jobs: Path | None,
    catalog_revision: str | None,
) -> Path:
    selected = directory

    if catalog_revision:
        from nautilus_mcp.jobs import research_principal  # noqa: PLC0415

        research_principal(remote=server.settings.auth is not None)

        if jobs is None:
            raise ValueError("No research revisions")
        selected = jobs.parent / "catalog-revisions" / catalog_revision
        if selected.is_symlink() or not selected.is_dir():
            raise ValueError("Unknown catalog revision")
    return selected


def _register_series(
    server: FastMCP,
    directory: Path,
    identifiers: set[str],
    jobs: Path | None,
) -> None:
    @server.tool(name="catalog.series", annotations=READ)
    def series(
        kind: Kind = "bars",
        offset: Annotated[int, Field(ge=0)] = 0,
        *,
        include_coverage: bool = False,
        catalog_revision: Annotated[str, Field(pattern="^[a-f0-9]{64}$")] | None = None,
    ) -> list[Series]:
        """
        List up to 100 archived market series in identifier order.

        Include file interval counts and inclusive UTC nanosecond bounds on request.
        Null bounds mean no dated intervals. Use catalog.coverage for individual ranges.

        """
        selected = _series_root(server, directory, jobs, catalog_revision)
        try:
            catalog = ParquetDataCatalog(str(selected))
            names = catalog.list_instruments(DATA_TYPES[kind])
        except (OSError, RuntimeError, ValueError):
            raise ValueError("Catalog metadata unavailable") from None
        result = []

        for identifier in sorted(names):
            name = identifier
            interval: Interval | None = None

            if kind == "bars":
                interval = next(
                    (key for key in PERIOD_NS if name.endswith(f"-{key}-LAST-EXTERNAL")),
                    None,
                )

                if interval is None:
                    continue
                name = name.removesuffix(f"-{interval}-LAST-EXTERNAL")

            if name in identifiers and _MOEX_ID.fullmatch(name):
                if offset:
                    offset -= 1
                    continue
                result.append(
                    Series(
                        instrument_id=name,
                        kind=kind,
                        interval=interval,
                        coverage=_coverage(catalog, kind, identifier) if include_coverage else None,
                    ),
                )

                if len(result) == PAGE_SIZE:
                    break
        return result


def register_history(
    server: FastMCP,
    directory: Path,
    identifiers: set[str],
    *,
    jobs: Path | None = None,
) -> None:
    """
    Limit requests to known native MOEX IDs and a server-owned catalog.
    """
    if not directory.is_dir():
        raise ValueError("Missing Parquet directory")

    _register_events(server, EventReader(directory, identifiers))

    _register_series(server, directory, identifiers, jobs)

    @server.tool(name="catalog.coverage", annotations=READ)
    def coverage(
        instrument_id: str,
        interval: Interval | None = None,
        kind: Kind = "bars",
    ) -> list[tuple[str, str]]:
        """
        Return file intervals as UTC nanoseconds.

        Supply an interval only for bars. File ranges may contain gaps.

        """
        if (kind == "bars") != (interval is not None):
            raise ValueError("Supply an interval only for bars")
        _check_instrument(identifiers, instrument_id)
        identifier = _series(identifiers, instrument_id, interval) if interval else instrument_id
        data_type = DATA_TYPES[kind]
        try:
            catalog = ParquetDataCatalog(str(directory))
            intervals = catalog.get_intervals(data_type, identifier)
        except (OSError, RuntimeError, ValueError):
            raise ValueError("Catalog metadata unavailable") from None
        return [(str(start), str(end)) for start, end in intervals]

    @server.tool(name="market.bars", annotations=READ)
    def bars(  # noqa: PLR0913 - Preserve the flat MCP tool schema.
        instrument_id: str,
        interval: Interval,
        start_ns: Nanos,
        end_ns: Nanos,
        *,
        time_basis: TimeBasis = "receipt",
        as_of_ns: Nanos | None = None,
    ) -> list[Candle]:
        """
        Read one day by receipt [start,end) or close (start,end] in UTC ns.

        Close mode requires as_of_ns. Only include receipts strictly before that cutoff.

        """
        identifier = _series(identifiers, instrument_id, interval)
        start, end = int(start_ns), int(end_ns)
        cutoff = _receipt_cutoff(start, end, time_basis, as_of_ns)
        return _read_bars(directory, identifier, (start, end), time_basis, cutoff)

    _register_extracts(server, identifiers, directory)


def _read_bars(
    directory: Path,
    identifier: str,
    window: tuple[int, int],
    time_basis: TimeBasis,
    cutoff: int,
) -> list[Candle]:
    start, end = window
    if cutoff <= start:
        return []
    try:
        catalog = ParquetDataCatalog(str(directory))
        if time_basis == "close":
            records = catalog.query_bars_by_event(
                BarType.from_str(identifier),
                start + 1,
                end,
                received_through=cutoff - 1,
            )
        else:
            records = catalog.query_bars([identifier], start, cutoff - 1)
    except (OSError, RuntimeError, ValueError):
        raise ValueError("Catalog query failed") from None

    if any(
        str(row.bar_type) != identifier
        or not start <= row.ts_init < cutoff
        or (time_basis == "close" and not start < row.ts_event <= end)
        for row in records
    ):
        raise ValueError("Unexpected catalog result")

    records = sorted(records, key=lambda row: (row.ts_init, row.ts_event))
    if len({row.ts_event for row in records}) != len(records):
        raise ValueError("Conflicting or duplicate bar times")
    return [Candle.from_bar(row) for row in records]


def _receipt_cutoff(start: int, end: int, basis: TimeBasis, as_of_ns: str | None) -> int:
    if not 0 < end - start <= DAY_NS or end > 2**63 - 1:
        raise ValueError("Invalid history window")

    if basis == "close" and as_of_ns is None:
        raise ValueError("Close windows require an explicit receipt cutoff")
    cutoff = int(as_of_ns) if as_of_ns is not None else end
    if not 0 < cutoff <= 2**63 - 1:
        raise ValueError("Invalid receipt cutoff")
    return cutoff if basis == "close" else min(end, cutoff)


def _register_extracts(
    server: FastMCP,
    identifiers: set[str],
    directory: Path,
) -> None:
    @server.tool(name="catalog.export", annotations=READ)
    def export_bars(  # noqa: PLR0913 - Preserve the flat MCP tool schema.
        instrument_id: str,
        interval: Interval,
        start_ns: Nanos,
        end_ns: Nanos,
        *,
        time_basis: TimeBasis = "receipt",
        as_of_ns: Nanos | None = None,
    ) -> Export:
        """
        Export by receipt [start,end) or close (start,end].

        Close mode requires an exclusive receipt cutoff in as_of_ns.

        """
        identifier = _series(identifiers, instrument_id, interval)
        window = (int(start_ns), int(end_ns))
        cutoff = _receipt_cutoff(*window, time_basis, as_of_ns)
        rows = _read_bars(directory, identifier, window, time_basis, cutoff)

        header = {
            "schema": "nautilus-moex-bars/v1",
            "series": identifier,
            "start_ns": str(int(start_ns)),
            "end_ns": str(int(end_ns)),
        }

        if as_of_ns is not None:
            header.update(
                schema="nautilus-moex-bars/v2",
                time_basis=time_basis,
                as_of_ns=str(int(as_of_ns)),
            )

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
    def research_data(  # noqa: PLR0913 - Preserve the flat MCP tool schema.
        instrument_id: str,
        interval: Interval,
        start_ns: Nanos,
        end_ns: Nanos,
        as_of_ns: Nanos,
        *,
        time_basis: TimeBasis = "receipt",
    ) -> Dataset:
        """
        Measure gaps by receipt [start,end) or close (start,end].

        Only receipts strictly before as_of_ns are observable.

        """
        identifier = _series(identifiers, instrument_id, interval)
        window = (int(start_ns), int(end_ns))
        cutoff = _receipt_cutoff(*window, time_basis, as_of_ns)
        rows = _read_bars(directory, identifier, window, time_basis, cutoff)
        if not rows:
            raise ValueError("No observations before cutoff")

        if any(int(row.ts_event) > int(row.ts_init) for row in rows):
            raise ValueError("Bar observed before its event")

        steps = [int(b.ts_event) - int(a.ts_event) for a, b in pairwise(rows)]
        period = PERIOD_NS[interval]
        if any(step < period for step in steps):
            raise ValueError("Overlapping or unordered candle intervals")

        return Dataset(
            series=identifier,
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


class Funding(Observation):
    """
    Preserve the original funding rate, interval and optional next event.
    """

    rate: str
    interval: int | None
    next_funding_ns: str | None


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
    record: QuoteTick
    | TradeTick
    | OrderBookDepth
    | InstrumentStatus
    | OptionGreeks
    | FundingRateUpdate,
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

    def page[
        T: (
            QuoteTick,
            TradeTick,
            OrderBookDepth,
            InstrumentStatus,
            OptionGreeks,
            FundingRateUpdate,
        ),
    ](
        self,
        query: Callable[..., list[T]],
        instrument_id: str,
        window: tuple[str, str],
        offset: int,
        *,
        max_window_ns: int = MAX_WINDOW_NS,
    ) -> list[T]:
        """
        Check storage boundaries and return up to 100 observations.
        """
        _check_instrument(self.identifiers, instrument_id)
        start, end = map(int, window)
        if not 0 < end - start <= max_window_ns or end > 2**63 - 1:
            raise ValueError(f"Expected a time range of at most {max_window_ns // 10**9} seconds")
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


def quote_row(row: QuoteTick) -> Quote:
    """
    Preserve native QuoteTick fields for archive and Parquet queries.
    """
    return Quote(
        **_timestamps(row),
        bid_price=str(row.bid_price),
        ask_price=str(row.ask_price),
        bid_size=str(row.bid_size),
        ask_size=str(row.ask_size),
    )


def trade_row(row: TradeTick) -> Trade:
    """
    Preserve native TradeTick fields for archive and Parquet queries.
    """
    return Trade(
        **_timestamps(row),
        trade_id=str(row.trade_id),
        price=str(row.price),
        size=str(row.size),
        aggressor_side=row.aggressor_side.name,
    )


def depth_row(row: OrderBookDepth) -> Depth:
    """
    Preserve native OrderBookDepth fields for archive and Parquet queries.
    """
    return Depth(
        **_timestamps(row),
        bids=_levels(row.bids, row.bid_counts),
        asks=_levels(row.asks, row.ask_counts),
        flags=row.flags,
        sequence=str(row.sequence),
    )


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
            quote_row(row)
            for row in reader.page(
                ParquetDataCatalog.query_quotes,
                instrument_id,
                (start_ns, end_ns),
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
            trade_row(row)
            for row in reader.page(
                ParquetDataCatalog.query_trades,
                instrument_id,
                (start_ns, end_ns),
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
            depth_row(row)
            for row in reader.page(
                ParquetDataCatalog.query_order_book_depths,
                instrument_id,
                (start_ns, end_ns),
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
                (start_ns, end_ns),
                offset,
            )
        ]

    @server.tool(name="derivatives.funding", annotations=READ)
    def funding(
        instrument_id: str,
        start_ns: Nanos,
        end_ns: Nanos,
        offset: Offset = 0,
    ) -> list[Funding]:
        """
        Read 100 archived funding updates by UTC ts_init in [start,end), up to 31 days.
        """
        return [
            Funding(
                **_timestamps(row),
                rate=str(row.rate),
                interval=row.interval,
                next_funding_ns=str(row.next_funding_ns)
                if row.next_funding_ns is not None
                else None,
            )
            for row in reader.page(
                ParquetDataCatalog.query_funding_rate_updates,
                instrument_id,
                (start_ns, end_ns),
                offset,
                max_window_ns=31 * DAY_NS,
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
                (start_ns, end_ns),
                offset,
            )
        ]
